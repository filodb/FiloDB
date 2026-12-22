package filodb.core.store

import java.nio.ByteBuffer
import java.util.concurrent.atomic.AtomicLong

import com.googlecode.javaewah.EWAHCompressedBitmap
import com.typesafe.scalalogging.StrictLogging

import filodb.core.Types._
import filodb.core.metadata.{Column, DataSchema}
import filodb.core.metrics.FilodbMetrics
import filodb.core.query.{QueryContext, QueryLimitException, RawDataRangeVector}
import filodb.memory.BinaryRegion.NativePointer
import filodb.memory.MemFactory
import filodb.memory.data.ElementIterator
import filodb.memory.format._
import filodb.memory.format.MemoryReader._

/**
  * A ChunkSet is the set of chunks for all columns, one per column, serialized from a set of rows.
  * Chunk is the unit of encoded data that is stored in memory or in a column store.
  *
  * @param info      records common metadata about a ChunkSet
  * @param partition 64-bit native address of the BinaryRecord partition key
  * @param skips
  * @param chunks    each item in the Seq is a ByteBuffer for the encoded chunks.  First item = data column 0,
  *                  second item = data column 1, and so forth
  * @param listener a callback for when that chunkset is successfully flushed
  */
case class ChunkSet(info: ChunkSetInfo,
                    partition: PartitionKey,
                    skips: Seq[ChunkRowSkipIndex],
                    chunks: Seq[ByteBuffer],
                    listener: ChunkSetInfo => Unit = info => {}) {
  def invokeFlushListener(): Unit = listener(info)
}

object ChunkSet {
  /**
   * Create a ChunkSet out of a set of rows easily.  Mostly for testing.
   * @param rows a RowReader for the data columns only - partition columns at end might be OK
   */
  def apply(schema: DataSchema, part: PartitionKey, ingestionTime: Long,
            rows: Seq[RowReader], factory: MemFactory): ChunkSet = {
    require(rows.nonEmpty)
    val startTime = schema.timestamp(rows.head)
    val info = ChunkSetInfo(factory, schema, chunkID(startTime, ingestionTime), ingestionTime,
                            rows.length, schema.timestamp(rows.last))
    val filoSchema = Column.toFiloSchema(schema.columns)
    val chunkMap = RowToVectorBuilder.buildFromRows(rows.iterator, filoSchema, factory)
    val chunks = schema.columns.map(c => chunkMap(c.name))
    ChunkSet(info, part, Nil, chunks)
  }
}

/**
  * Records metadata about a chunk set, including its time range.  Is always offheap.
  */
final case class ChunkSetInfo(infoAddr: NativePointer) extends AnyVal {
  // chunk id (usually a timeuuid)
  def id: ChunkID = ChunkSetInfo.getChunkID(nativePtrReader, infoAddr)
  // ingestion time as milliseconds from 1970
  def ingestionTime: Long = ChunkSetInfo.getIngestionTime(nativePtrReader, infoAddr)
  // number of rows encoded by this chunkset
  def numRows: Int = ChunkSetInfo.getNumRows(nativePtrReader, infoAddr)
  // the starting timestamp of this chunkset
  def startTime: Long = ChunkSetInfo.getStartTime(nativePtrReader, infoAddr)
  // The ending timestamp of this chunkset
  def endTime: Long = ChunkSetInfo.getEndTime(nativePtrReader, infoAddr)

  /**
   * Returns the vector pointer for a particular column
   */
  def vectorPtr(colNo: Int): BinaryVector.BinaryVectorPtr = ChunkSetInfo.getVectorPtr(infoAddr, colNo)

  /**
   * Finds intersection key ranges between two ChunkSetInfos.
   * Scenario A:    [       ]
   *                    [ other  ]
   * Scenario B:    [              ]
   *                    [ other ]
   * Scenario C:        [        ]
   *                 [  other ]
   * Scenario D:        [        ]
   *                 [  other      ]
   */
  def intersection(other: ChunkSetInfo): Option[(Long, Long)] =
    try {
      intersection(other.startTime, other.endTime)
    } catch {
      case e: Exception =>
        ChunkSetInfo.log.warn(s"Got error comparing $this and $other...", e)
        None
    }

  /**
   * Finds the intersection between this ChunkSetInfo and a time range (startTime, endTime).
   */
  def intersection(time1: Long, time2: Long): Option[(Long, Long)] = {
    if (time1 > time2) {
      None
    } else if (time1 <= endTime && time2 >= startTime) {
      Some((if (startTime < time1) time1 else startTime,
            if (time2 > endTime) endTime else time2))
    } else {
      None
    }
  }

  // Allocation-free alternative for the common case of just testing overlap.
  // Avoids the Option + Tuple2 allocations that intersection() incurs on every chunk in the hot path.
  def intersects(time1: Long, time2: Long): Boolean =
    time1 <= time2 && time1 <= endTime && time2 >= startTime

  def debugString: String =
    if (infoAddr == 0) "ChunkSetInfo(NULL)"
    else s"ChunkSetInfo(id=$id numRows=$numRows startTime=$startTime endTime=$endTime)"
}

case class ChunkRowSkipIndex(id: ChunkID, overrides: EWAHCompressedBitmap)

object ChunkRowSkipIndex {
  def apply(id: ChunkID, overrides: Array[Int]): ChunkRowSkipIndex =
    ChunkRowSkipIndex(id, EWAHCompressedBitmap.bitmapOf(overrides.sorted: _*))
}

object ChunkSetInfo extends StrictLogging {
  type ChunkSkips = Seq[ChunkRowSkipIndex]
  type SkipMap    = EWAHCompressedBitmap
  type ChunkInfosAndSkips = Seq[(ChunkSetInfo, SkipMap)]
  type InfosSkipsIt = Iterator[(ChunkSetInfo, SkipMap)]

  val emptySkips = new SkipMap()
  val log = logger
  val nullInfo = ChunkSetInfo(UnsafeUtils.ZeroPointer.asInstanceOf[NativePointer])

  /**
   * ChunkSetInfo metadata schema:
   * +0  long   chunkID
   * +8  int    # rows in chunkset
   * +12 long   ingestion time (milliseconds from 1970)
   * +20 long   end timestamp
   * +28 long[] pointers to each vector
   *
   * Note that block metadata has a 4-byte partition ID appended to the front also.
   *
   * Note 2: The chunkID is defined from the start timestamp, and so the start time doesn't need
   * to be explicitly stored in a separate field.
   */
  val OffsetChunkID       = 0
  val OffsetNumRows       = 8
  val OffsetIngestionTime = 12
  val OffsetEndTime       = 20
  val OffsetVectors       = 28

  def chunkSetInfoSize(numDataColumns: Int): Int = OffsetVectors + 8 * numDataColumns

  def blockMetaInfoSize(numDataColumns: Int): Int = chunkSetInfoSize(numDataColumns) + 4

  def getChunkID(infoAcc: MemoryReader, infoAddr: Long): ChunkID = infoAcc.getLong(infoAddr + OffsetChunkID)

  def setChunkID(infoPointer: NativePointer, newId: ChunkID): Unit =
    UnsafeUtils.setLong(infoPointer + OffsetChunkID, newId)

  def getIngestionTime(infoAcc: MemoryReader, infoAddr: Long): Long =
    infoAcc.getLong(infoAddr + OffsetIngestionTime)

  def setIngestionTime(infoPointer: NativePointer, time: Long): Unit =
    UnsafeUtils.setLong(infoPointer + OffsetIngestionTime, time)

  def getNumRows(infoAcc: MemoryReader, infoAddr: Long): Int = infoAcc.getInt(infoAddr + OffsetNumRows)

  def setNumRows(infoPointer: NativePointer, num: Int): Unit = UnsafeUtils.setInt(infoPointer + OffsetNumRows, num)

  def resetNumRows(infoPointer: NativePointer): Unit = setNumRows(infoPointer, 0);

  // Single writer (shard ingestion thread); release store publishes the row after its column values.
  def incrNumRows(infoPointer: NativePointer): Unit = {
    val addr = infoPointer + OffsetNumRows
    UnsafeUtils.unsafe.putOrderedInt(UnsafeUtils.ZeroPointer, addr, UnsafeUtils.getInt(addr) + 1)
  }

  def getStartTime(infoAcc: MemoryReader, infoAddr: Long): Long =
    startTimeFromChunkID(getChunkID(infoAcc, infoAddr))

  def getEndTime(infoAcc: MemoryReader, infoAddr: Long): Long = infoAcc.getLong(infoAddr + OffsetEndTime)

  def setEndTime(infoPointer: NativePointer, time: Long): Unit =
    UnsafeUtils.setLong(infoPointer + OffsetEndTime, time)

  def getVectorPtr(infoPointer: NativePointer, colNo: Int): BinaryVector.BinaryVectorPtr = {
    require(infoPointer != 0, s"ERROR: getVectorPtr on infoPointer==0")
    UnsafeUtils.getLong(infoPointer + OffsetVectors + 8 * colNo)
  }

  def setVectorPtr(infoPointer: NativePointer, colNo: Int, vector: BinaryVector.BinaryVectorPtr): Unit =
    UnsafeUtils.setLong(infoPointer + OffsetVectors + 8 * colNo, vector)

  def getNumRows(info: ByteBuffer): Int = getNumRows(fromByteBuffer(info), 0)

  def getChunkID(info: ByteBuffer): ChunkID = getChunkID(fromByteBuffer(info), 0)

  def getIngestionTime(info: ByteBuffer): Long = getIngestionTime(fromByteBuffer(info), 0)

  def getStartTime(info: ByteBuffer): Long = startTimeFromChunkID(getChunkID(info))

  def getEndTime(info: ByteBuffer): Long = getEndTime(fromByteBuffer(info), 0)

  def getNumRows(info: Array[Byte]): Int = getNumRows(fromArray(info), 0)

  def getChunkID(info: Array[Byte]): ChunkID = getChunkID(fromArray(info), 0)

  def getIngestionTime(info: Array[Byte]): Long = getIngestionTime(fromArray(info), 0)

  def getStartTime(info: Array[Byte]): Long = startTimeFromChunkID(getChunkID(info))

  def getEndTime(info: Array[Byte]): Long = getEndTime(fromArray(info), 0)

  /**
   * Copies the non-vector-pointer portion of ChunkSetInfo
   */
  def copy(orig: ChunkSetInfo, newAddr: NativePointer): Unit =
    UnsafeUtils.copy(orig.infoAddr, newAddr, OffsetVectors)

  def copy(bytes: Array[Byte], newAddr: NativePointer): Unit =
    UnsafeUtils.unsafe.copyMemory(bytes, UnsafeUtils.arayOffset, UnsafeUtils.ZeroPointer, newAddr, bytes.size)

  /**
   * Actually compares the contents of the ChunkSetInfo non-vector metadata to see if they are equal
   */
  def equals(info1: ChunkSetInfo, info2: ChunkSetInfo): Boolean =
    UnsafeUtils.equate(UnsafeUtils.ZeroPointer, info1.infoAddr, UnsafeUtils.ZeroPointer, info2.infoAddr, OffsetVectors)

  /**
   * Initializes a new ChunkSetInfo with some initial fields
   */
  def initialize(factory: MemFactory, schema: DataSchema, id: ChunkID, ingestionTime: Long): ChunkSetInfo = {
    val infoAddr = factory.allocateOffheap(schema.chunkSetInfoSize)
    setChunkID(infoAddr, id)
    setIngestionTime(infoAddr, ingestionTime)
    resetNumRows(infoAddr)
    setEndTime(infoAddr, Long.MaxValue)
    ChunkSetInfo(infoAddr)
  }

  def apply(factory: MemFactory, schema: DataSchema,
            id: ChunkID, ingestionTime: Long, numRows: Int, endTime: Long): ChunkSetInfo = {
    val newInfo = initialize(factory, schema, id, ingestionTime)
    UnsafeUtils.setInt(newInfo.infoAddr + OffsetNumRows, numRows)
    setEndTime(newInfo.infoAddr, endTime)
    newInfo
  }

  /**
   * Copies the offheap info to a byte array for serialization to a persistent store as a byte array
   */
  def toBytes(info: ChunkSetInfo): Array[Byte] = {
    val bytes = new Array[Byte](OffsetVectors)
    UnsafeUtils.unsafe.copyMemory(UnsafeUtils.ZeroPointer, info.infoAddr, bytes, UnsafeUtils.arayOffset, bytes.size)
    bytes
  }
}

/**
 * When constructed, the iterator holds a shared lock over the backing collection, to protect
 * the contents of the native pointers. The close method must be called when the native pointers
 * don't need to be accessed anymore, and then the lock is released.
 */
// Why can't Scala have unboxed iterators??
trait ChunkInfoIterator { base: ChunkInfoIterator =>
  def close(): Unit
  def hasNext: Boolean
  def nextInfoReader: ChunkSetInfoReader = ChunkSetInfoOffHeap(nextInfo)
  def nextInfo: ChunkSetInfo

  /**
   * Explicit locking to guard access to native memory. See ElementIterator.
   */
  def lock(): Unit
  def unlock(): Unit

  /**
   * Returns a new ChunkInfoIterator which filters items from this iterator
   */
  def filter(func: ChunkSetInfoToBooleanFunction): ChunkInfoIterator = {
    new FilteredChunkInfoIterator(this, func)
  }

  /**
   * Returns a regular Scala Iterator, transforming each ChunkSetInfo into an item of type B
   * Note that regular Iterators are boxed, so this works best if B is an object.
   */
  def map[B](func: ChunkSetInfo => B): Iterator[B] = new Iterator[B] {
    def hasNext: Boolean = base.hasNext
    def next(): B = {
      try {
        func(base.nextInfo)
      } catch {
        case e: Throwable => close(); throw e;
      }
    }
  }

  /**
   * Creates a standard Scala Buffer, materializing all infos.
   * Note that this will box and create objects around ChunkSetInfo, so
   * please only use this for testing or convenience.  VERY MEMORY EXPENSIVE.
   */
  def toBuffer: Seq[ChunkSetInfo] = {
    try {
      val buf = new collection.mutable.ArrayBuffer[ChunkSetInfo]
      while (hasNext) { buf += nextInfo }
      buf.toSeq
    } catch {
      case e: Throwable => close(); throw e;
    }
  }
}

object ChunkInfoIterator {
  val empty = new ChunkInfoIterator {
    def close(): Unit = {}
    def hasNext: Boolean = false
    def nextInfo: ChunkSetInfo = ChunkSetInfo(0)
    def lock(): Unit = {}
    def unlock(): Unit = {}
  }
}

class ElementChunkInfoIterator(elIt: ElementIterator) extends ChunkInfoIterator {
  def close(): Unit = elIt.close()
  final def hasNext: Boolean = elIt.hasNext
  final def nextInfo: ChunkSetInfo = ChunkSetInfo(elIt.next)
  final def lock(): Unit = elIt.lock()
  final def unlock(): Unit = elIt.unlock()
}

object CountingChunkInfoIterator {
  val dataBytesScannedCtr = FilodbMetrics.bytesCounter("data-scanned-by-queries")
}

/**
 * Counts data bytes and rows scanned as chunks are iterated.
 *
 * The per-query dataBytesScannedCtr is updated for every chunk since it enforces maxBytesScanned.
 * The instance-level Kamon counter and the samples-scanned consumer are not needed per chunk, and updating
 * them per chunk showed up as a CPU hotspot. Their counts are accumulated locally and flushed when the
 * iterator is exhausted or closed.
 *
 * @param samplesScannedRowCountConsumer accepts a total row count; tracks the samples scanned
 *                                       (see {@link filodb.core.query.SamplesScannedConfig} for details).
 */
class CountingChunkInfoIterator(base: ChunkInfoIterator,
                                columnIDs: Array[Int],
                                dataBytesScannedCtr: AtomicLong,
                                samplesScannedRowCountConsumer: Long => Unit,
                                maxBytesScanned: Long,
                                queryId: String) extends ChunkInfoIterator {
  private var pendingBytes = 0L
  private var pendingRows = 0L

  private def flushPending(): Unit = {
    if (pendingRows > 0) {
      val rows = pendingRows
      pendingRows = 0
      samplesScannedRowCountConsumer(rows)
    }
    if (pendingBytes > 0) {
      val bytes = pendingBytes
      pendingBytes = 0
      // kamon counter to track per instance. It is not broken down by shard/dataset. Doing that needs more memory
      CountingChunkInfoIterator.dataBytesScannedCtr.increment(bytes)
    }
  }

  override def close(): Unit = {
    flushPending()
    base.close()
  }
  override def hasNext: Boolean = {
    val more = base.hasNext
    if (!more) flushPending()
    more
  }
  override def nextInfoReader: ChunkSetInfoReader = {
    val reader = base.nextInfoReader
    var bytesRead = 0
    var bucketsFactor = 1

    // Avoiding `foreach` and `for` to prevent Range allocations.
    var iCol = 0
    while (iCol < columnIDs.size) {
      val colId = columnIDs(iCol)
      bytesRead += BinaryVector.totalBytes(reader.vectorAccessor(colId), reader.vectorAddress(colId))
      if (BinaryVector.majorVectorType(reader.vectorAccessor(colId), reader.vectorAddress(colId))
                    == WireFormat.VECTORTYPE_HISTOGRAM) {
        // since histogram has several buckets, include a factor when counting samples
        bucketsFactor = 20 // TODO fixed to avoid performance issues in opening hist vector here. Make it better later.
      }
      iCol += 1
    }

    // Query stats counter to meter usage by ws/ns. This will eventually be sent as part of query result.
    // Updated per chunk since it enforces the bytes scanned limit.
    val totalBytesScanned = dataBytesScannedCtr.addAndGet(bytesRead)
    pendingBytes += bytesRead
    pendingRows += reader.numRows
    if (totalBytesScanned > maxBytesScanned) {
      flushPending()
      val exMessage = s"Actual raw data bytes scan of ${totalBytesScanned} bytes exceeds limit of " +
        s"${maxBytesScanned} bytes queried per shard. " +
        s"Try one or more of these: " +
        s"(a) narrow your query filters to reduce to fewer time series matches " +
        s"(b) reduce query time range"
      throw QueryLimitException(exMessage, queryId)
    }
    // NOTE: samples-scanned are counted from within QueryUtils.
    reader
  }
  override def nextInfo: ChunkSetInfo = {
    base.nextInfo
  }
  override def lock(): Unit = base.lock()
  override def unlock(): Unit = base.unlock()
}

/**
 * This trait exists to avoid the allocation incurred by when FilteredChunkInfoIterator
 * uses `ChunkSetInfo => Boolean` as an argument to `filter` in the constructor.
 * The apply method on this argument causes an allocation on the ChunkSetInfo value class, and is
 * incurred for every chunkSetInfo loaded by query. Doing it this way avoids that allocation entirely.
 */
trait ChunkSetInfoToBooleanFunction {
  def apply(info: ChunkSetInfo): Boolean
}

class FilteredChunkInfoIterator(base: ChunkInfoIterator,
                                // use this trait instead of `ChunkSetInfo => Boolean` to avoid allocation
                                filter: ChunkSetInfoToBooleanFunction,
                                // Move vars here for better performance -- no init field
                                var nextnext: ChunkSetInfo = ChunkSetInfo(0),
                                var gotNext: Boolean = false) extends ChunkInfoIterator {
  def close(): Unit = {
    base.close()
  }

  final def hasNext: Boolean = {
    try {
      while (base.hasNext && !gotNext) {
        nextnext = base.nextInfo
        if (filter.apply(nextnext)) gotNext = true
      }
      gotNext
    } catch {
      case e: Throwable => close(); throw e;
    }
  }

  final def nextInfo: ChunkSetInfo = {
    gotNext = false   // reset so we can look for the next item where filter == true
    require(nextnext.infoAddr != 0, s"nextInfo called before hasNext!!")
    nextnext
  }

  final def lock(): Unit = base.lock()
  final def unlock(): Unit = base.unlock()
}

final case class CorruptVectorException(ptr: NativePointer,
                                        chunkStartTime: Long,
                                        partKeyString: String,
                                        shard: Int,
                                        innerErr: Throwable) extends
Exception(f"CorruptVector at 0x$ptr%016x startTime=$chunkStartTime shard=$shard partition=$partKeyString", innerErr)

/**
 * A sliding window based iterator over the chunks needed to be read from for each window.
 * Assumes the ChunkInfos are in increasing time order.
 * The sliding window goes from (start-window, start] -> (end-window, end] in step increments.
 * Excludes start, includes end.
 * Also parses the readers for each new info for query efficiency.

 * @param rv a RawDataRangeVector to iterate over
 * @param start the starting window end timestamp, must have same units as the ChunkSetInfo start/end times
 * @param step the increment the window goes forward by
 * @param end the ending window end timestamp.  If it does not line up on multiple of start + n * step, then
 *            the windows will slide until the window end is beyond end.
 * @param window the # of millis/time units that define the length of each window
 */
class WindowedChunkIterator(rv: RawDataRangeVector, start: Long, step: Long, end: Long, window: Long,
                            queryContext: QueryContext,
                            // internal vars, put it here for better performance
                            var curWindowEnd: Long = -1L,
                            var curWindowStart: Long = -1L,
                            private var readIndex: Int = 0,
                            isInclusiveRange: Boolean = true)
extends Iterator[ChunkSetInfoReader] {
  require(step > 0, s"Adjusted step $step not > 0")
  private val infos = rv.chunkInfos(start - window, end)

  // Infos of the current window, held in a concretely typed array deque: windowInfos(winHead until winTail).
  // A generic Buffer[A] reads elements through ScalaRunTime.array_apply, which was a top CPU hotspot,
  // and removing from its front is O(n). Here reads are direct and front removal is O(1).
  private var windowInfos = new Array[ChunkSetInfoReader](8)
  private var winHead = 0
  private var winTail = 0

  private def appendWindowInfo(info: ChunkSetInfoReader): Unit = {
    if (winTail == windowInfos.length) {
      val size = winTail - winHead
      // compact in place if at least half the array is free at the front, otherwise grow
      val dest = if (winHead >= windowInfos.length / 2) windowInfos
                 else new Array[ChunkSetInfoReader](windowInfos.length * 2)
      System.arraycopy(windowInfos, winHead, dest, 0, size)
      // scalastyle:off null
      // clear vacated slots so evicted readers can be garbage collected
      if (dest eq windowInfos) java.util.Arrays.fill(windowInfos.asInstanceOf[Array[AnyRef]], size, winTail, null)
      // scalastyle:on null
      windowInfos = dest
      winHead = 0
      winTail = size
    }
    windowInfos(winTail) = info
    winTail += 1
  }

  final def close(): Unit = infos.close()

  /**
   * Returns true if there are more windows to process
   */
  final def hasMoreWindows: Boolean = (curWindowEnd < 0) || (curWindowEnd + step <= end)

  /**
   * Advances to the next window.
   */
  final def nextWindow(): Unit = {
    // don't do require(hasMoreWindows, "...") since lambda makes an allocation in the hot path
    if (!hasMoreWindows) throw new IllegalArgumentException(
      s"curWindow=[$curWindowStart, $curWindowEnd] step=$step end=$end")
    // advance window pointers and reset read index
    if (curWindowEnd == -1L) {
      curWindowEnd = start
      val windowDuration = if (isInclusiveRange) window else window - 1
      curWindowStart = start - Math.max(windowDuration, 0)  // window cannot be below 0, ie start should never be > end
    } else {
      curWindowEnd += step
      curWindowStart += step
    }
    readIndex = 0

    // drop initial chunksets of window that are no longer part of the window
    while (winHead < winTail && windowInfos(winHead).endTime < curWindowStart) {
      windowInfos(winHead) = null // scalastyle:ignore
      winHead += 1
    }
    if (winHead == winTail) { winHead = 0; winTail = 0 }

    var lastEndTime = if (winHead == winTail) -1L else windowInfos(winTail - 1).endTime

    // if new window end is beyond end of most recent chunkset, add more chunksets (if there are more)
    while (curWindowEnd > lastEndTime && infos.hasNext) {
      val next = infos.nextInfoReader

      // Add if next chunkset is within window and not empty.  Otherwise keep going
      if (curWindowStart <= next.endTime && next.numRows > 0) {
        appendWindowInfo(next)
        next.tsVectorAddr = next.vectorAddress(DataSchema.timestampColID)
        try {
          next.tsVectorAccessor = next.vectorAccessor(DataSchema.timestampColID)
          next.tsReader = vectors.LongBinaryVector(next.tsVectorAccessor, next.tsVectorAddr)

          next.valueVectorAccessor = next.vectorAccessor(rv.valueColID)
          next.valueVectorAddr = next.vectorAddress(rv.valueColID)
          next.valueReader = rv.partition.chunkReader(rv.valueColID, next.valueVectorAccessor, next.valueVectorAddr)
        } catch {
          case m: MatchError =>
            throw CorruptVectorException(next.tsVectorAddr, next.startTime, rv.partition.stringPartition,
              rv.partition.shard, m)
        }
        lastEndTime = Math.max(next.endTime, lastEndTime)
      }
    }
  }

  /**
   * hasNext of ChunkInfoIterator.  Returns true if for current window there is another relevant chunk.
   */
  final def hasNext: Boolean = winHead + readIndex < winTail

  /**
   * Returns the next ChunkSetInfo for the current window
   */
  final def next(): ChunkSetInfoReader = {
    val next = windowInfos(winHead + readIndex)
    readIndex += 1
    next
  }

  final def lock(): Unit = infos.lock()
  final def unlock(): Unit = infos.unlock()

  // Visible for testing: current capacity of the window infos array
  private[filodb] def windowInfosCapacity: Int = windowInfos.length
}

/**
 * A RowReader that returns info about each ChunkSetInfo set via setInfo with a schema like this:
 * 0:  ID (Long)
 * 1:  NumRows (Int)
 * 2:  startTime (Long)
 * 3:  endTime (Long)
 * 4:  numBytes(Int) of chunk
 * 5:  readerclass of chunk
 */
class ChunkInfoRowReader(column: Column) extends RowReader {
  import Column.ColumnType._
  var info: ChunkSetInfo = _

  def setInfo(newInfo: ChunkSetInfo): Unit = { info = newInfo }

  def notNull(columnNo: Int): Boolean = columnNo < 6
  def getBoolean(columnNo: Int): Boolean = ???
  def getInt(columnNo: Int): Int = columnNo match {
    case 1 => info.numRows
    case 4 => BinaryVector.totalBytes(nativePtrReader, info.vectorPtr(column.id))
  }
  def getLong(columnNo: Int): Long = columnNo match {
    case 0 => info.id
    case 2 => info.startTime
    case 3 => info.endTime
  }

  def getDouble(columnNo: Int): Double = ???
  def getFloat(columnNo: Int): Float = ???
  def getString(columnNo: Int): String = column.columnType match {
    case IntColumn    => vectors.IntBinaryVector(nativePtrReader,
                                    info.vectorPtr(column.id)).getClass.getName
    case LongColumn   => vectors.LongBinaryVector(nativePtrReader,
                                    info.vectorPtr(column.id)).getClass.getName
    case TimestampColumn => vectors.LongBinaryVector(nativePtrReader,
                                    info.vectorPtr(column.id)).getClass.getName
    case DoubleColumn => vectors.DoubleVector(nativePtrReader, info.vectorPtr(column.id)).getClass.getName
    case StringColumn => vectors.UTF8Vector(nativePtrReader, info.vectorPtr(column.id)).getClass.getName
    case o: Any       => "nananana, heyheyhey, goodbye"
  }

  override def filoUTF8String(columnNo: Int): ZeroCopyUTF8String = ZeroCopyUTF8String(getString(columnNo))

  def getAny(columnNo: Int): Any = ???

  def getBlobBase(columnNo: Int): Any = ???
  def getBlobOffset(columnNo: Int): Long = ???
  def getBlobNumBytes(columnNo: Int): Int = ???
}
