package filodb.core.memstore

import java.nio.ByteBuffer
import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue, ConcurrentSkipListMap}

import scala.concurrent.Future
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

import com.typesafe.config.{Config, ConfigFactory}
import monix.eval.Task
import monix.execution.ExecutionModel.BatchedExecution
import monix.execution.Scheduler
import monix.reactive.Observable
import org.scalatest.BeforeAndAfter
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}

import filodb.core._
import filodb.core.metadata.Schemas
import filodb.core.query.{ColumnFilter, Filter, QueryLimitException, QuerySession}
import filodb.core.store._
import filodb.memory.BinaryRegionLarge
import filodb.memory.format.ZeroCopyUTF8String

/**
 * A NullColumnStore that keeps flushed chunks and reads them back by chunk ID range, the same way
 * TimeSeriesChunksTable does: chunkid >= chunkID(start - maxChunkTime) AND chunkid < chunkID(end).
 * Records every chunk range it is asked to read.
 */
class RangeReadableColumnStore(implicit sched: Scheduler) extends NullColumnStore {
  private val chunks = new ConcurrentHashMap[ByteBuffer, ConcurrentSkipListMap[java.lang.Long, RawChunkSet]]()
  val readRanges = new ConcurrentLinkedQueue[ChunkScanMethod]()

  override def write(ref: DatasetRef, chunksets: Observable[ChunkSet], diskTimeToLive: Long): Future[Response] =
    chunksets.foreachL { cs =>
      val partKey = BinaryRegionLarge.asNewByteArray(cs.partition)
      val vectors = cs.chunks.map { buf =>
        val src = buf.duplicate()
        val copy = ByteBuffer.allocate(src.remaining())
        copy.put(src).flip()
        copy
      }.toArray
      chunks.computeIfAbsent(ByteBuffer.wrap(partKey), _ => new ConcurrentSkipListMap())
            .put(cs.info.id, RawChunkSet(ChunkSetInfo.toBytes(cs.info), vectors))
      cs.listener(cs.info)
    }.runToFuture.map(_ => Success)

  override def readRawPartitions(ref: DatasetRef, maxChunkTime: Long, partMethod: PartitionScanMethod,
                                 chunkMethod: ChunkScanMethod = AllChunkScan): Observable[RawPartData] = {
    readRanges.add(chunkMethod)
    val partKeys = partMethod match {
      case SinglePartitionScan(p, _) => Seq(p)
      case MultiPartitionScan(ps, _) => ps
      case other                     => throw new UnsupportedOperationException(s"$other")
    }
    val (lo, hi) = chunkMethod match {
      case AllChunkScan => (Long.MinValue, Long.MaxValue)
      case m            => (chunkID(m.startTime - maxChunkTime, 0), chunkID(m.endTime, 0))
    }
    Observable.fromIterable(partKeys.flatMap { pk =>
      Option(chunks.get(ByteBuffer.wrap(pk)))
        .map(m => RawPartData(pk, m.subMap(lo, true, hi, false).values.asScala.toSeq))
        .filter(_.chunkSetsTimeOrdered.nonEmpty)
    })
  }

  def clear(): Unit = { chunks.clear(); readRanges.clear() }

}

/**
 * ODP must not leave gaps in a partition's in-memory chunks. Once a partition has chunks in memory, ODP only
 * fills [queryStart, earliestTime) and assumes memory holds everything after that, so a gap after or between
 * in-memory chunks is never paged in and later queries silently miss that data.
 */
class OnDemandPagingGapFreeSpec extends AnyFunSpec with Matchers with BeforeAndAfter with ScalaFutures {
  implicit val s: Scheduler = Scheduler.Implicits.global
  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(10, Seconds), interval = Span(50, Millis))

  import MachineMetricsData._
  import ZeroCopyUTF8String._

  private val config = ConfigFactory.load("application_test.conf").getConfig("filodb")
  private val colStore = new RangeReadableColumnStore
  private def newMemStore(conf: Config) =
    new TimeSeriesMemStore(conf, colStore, new NullColumnStore, new InMemoryMetaStore())
  private val memStore = newMemStore(config)

  private val shardMemSize = 20 * 1024 * 1024
  private val storeConf = StoreConfig(ConfigFactory.parseString(s"shard-mem-size = $shardMemSize")
                                        .withFallback(TestData.sourceConf.getConfig("store")))

  private val T0 = 1700000000000L         // realistic epoch so (start - maxChunkTime) stays a valid chunk time
  private val sampleStep = 1.minute.toMillis
  private val numSamples = 180            // Set1 ingests for 3 hours, one sample per minute, then stops
  private val seriesEnd = T0 + (numSamples - 1) * sampleStep
  private val set2Start = T0 + numSamples * sampleStep   // Set2 starts after Set1 stops and keeps ingesting
  private def seriesFilter(name: String) = Seq(ColumnFilter("series", Filter.Equals(name.utf8)))
  private val set1 = seriesFilter("Set1 0")
  private val set2 = seriesFilter("Set2 0")

  after {
    memStore.reset()
    memStore.metastore.clearAllData()
    colStore.clear()
  }

  /** Ingests Set1 for 3h, then Set2 for 40m so flushes persist Set1's chunks and mark it stopped. */
  private def ingestAndStopSet1(memStore: TimeSeriesMemStore = memStore): TimeSeriesShard = {
    memStore.setup(dataset1.ref, Schemas(schema1), 0, storeConf, 1, TestData.downsampleConf)
    val shard = memStore.getShardE(dataset1.ref, 0)
    val set1Data = Observable.fromIterable(groupedRecords(dataset1,
      linearMultiSeries(startTs = T0, numSeries = 1, timeStep = sampleStep.toInt, seriesPrefix = "Set1 "),
      n = numSamples, groupSize = 10, ingestionTimeStep = 10.minutes.toMillis, ingestionTimeStart = T0))
      .executeWithModel(BatchedExecution(5))
    memStore.startIngestion(dataset1.ref, 0, set1Data, s).futureValue
    // Make Set1's index start time visible before its end time is written (otherwise the end-time update
    // falls back to now - retention as the start time)
    memStore.refreshIndexForTesting(dataset1.ref)
    val set2Data = Observable.fromIterable(groupedRecords(dataset1,
      linearMultiSeries(startTs = set2Start, numSeries = 1, timeStep = sampleStep.toInt, seriesPrefix = "Set2 "),
      n = 40, groupSize = 10, ingestionTimeStep = 10.minutes.toMillis, ingestionTimeStart = set2Start,
      offset = shard.latestOffset.toInt + 1))
      .executeWithModel(BatchedExecution(5))
    memStore.startIngestion(dataset1.ref, 0, set2Data, s).futureValue
    memStore.refreshIndexForTesting(dataset1.ref)

    shard.partitions.get(0).ingesting shouldEqual false
    shard.partKeyIndex.startTimeFromPartId(0) shouldEqual T0
    shard.partKeyIndex.endTimeFromPartId(0) shouldEqual seriesEnd
    shard
  }

  /** Runs a query and returns the number of rows it sees in [start, end]. */
  private def queryRows(start: Long, end: Long, filter: Seq[ColumnFilter] = set1,
                        memStore: TimeSeriesMemStore = memStore): Int = {
    val split = memStore.getScanSplits(dataset1.ref, 1).head
    val session = QuerySession.makeForTestingOnly()
    try {
      val parts = memStore.scanPartitions(dataset1.ref, Seq(0, 1), FilteredPartitionScan(split, filter),
        TimeRangeChunkScan(start, end), session).toListL.runToFuture.futureValue
      parts.map { p =>
        val rows = p.timeRangeRows(start, end, Array(0))
        try rows.size finally rows.close()
      }.sum
    } finally session.close()
  }

  private def samplesBetween(start: Long, end: Long): Int = ((end - start) / sampleStep + 1).toInt

  /** Asserts the only chunk store read went from `start` up to now, i.e. past `queriedAt`. */
  private def assertPagedUntilNow(start: Long, queriedAt: Long): Unit = {
    val List(TimeRangeChunkScan(readStart, readEnd)) = colStore.readRanges.asScala.toList
    readStart shouldEqual start
    readEnd should be > queriedAt
  }

  // First query ends mid-chunk (chunks start every 10m here), so it is unaffected by where chunk boundaries fall
  private val (firstStart, firstEnd) = (T0, T0 + 25.minutes.toMillis)
  private val (laterStart, laterEnd) = (T0 + 120.minutes.toMillis, T0 + 150.minutes.toMillis)

  it("should page a stopped series up to now when it is not in memory (e.g. evicted or after restart)") {
    val shard = ingestAndStopSet1()
    shard.evictPartitions(1) shouldEqual true
    Option(shard.partitions.get(0)) shouldEqual None
    colStore.readRanges.clear()

    // Historical query ending well before the series stopped
    val queriedAt = System.currentTimeMillis()
    queryRows(firstStart, firstEnd) shouldEqual samplesBetween(firstStart, firstEnd)
    assertPagedUntilNow(firstStart, queriedAt)
    shard.evictableOdpPartIds.size shouldEqual 1
    shard.partitions.get(0).timestampOfLatestSample shouldEqual seriesEnd

    // A later range of the same stopped series is served from memory and must not have a hole
    queryRows(laterStart, laterEnd) shouldEqual samplesBetween(laterStart, laterEnd)
    colStore.readRanges.size shouldEqual 1
  }

  it("should page a stopped series up to now when its partition is in memory without chunks") {
    val shard = ingestAndStopSet1()
    val part = shard.partitions.get(0)
    part.removeChunksAt(Long.MaxValue)      // e.g. all its blocks were reclaimed
    part.numChunks shouldEqual 0
    colStore.readRanges.clear()

    val queriedAt = System.currentTimeMillis()
    queryRows(firstStart, firstEnd) shouldEqual samplesBetween(firstStart, firstEnd)
    assertPagedUntilNow(firstStart, queriedAt)

    queryRows(laterStart, laterEnd) shouldEqual samplesBetween(laterStart, laterEnd)
    colStore.readRanges.size shouldEqual 1
  }

  it("should keep the query range when the query ends after now") {
    val shard = ingestAndStopSet1()
    shard.evictPartitions(1) shouldEqual true
    colStore.readRanges.clear()

    val queryEnd = System.currentTimeMillis() + 1.hour.toMillis
    queryRows(T0, queryEnd) shouldEqual numSamples
    colStore.readRanges.asScala.toList shouldEqual List(TimeRangeChunkScan(T0, queryEnd))
  }

  it("should page a series recovered as ingesting up to now when it has no chunks in memory") {
    val shard = ingestAndStopSet1()
    // Set2 (partId 1) is ingesting. With its chunks dropped it looks like a series recovered from the index at
    // restart that has not ingested since: in memory, ingesting, no chunks, index endTime Long.MaxValue.
    // Ingestion would only append newer chunks, so everything on disk must be paged in now.
    val part = shard.partitions.get(1)
    part.ingesting shouldEqual true
    shard.partKeyIndex.endTimeFromPartId(1) shouldEqual Long.MaxValue
    part.removeChunksAt(Long.MaxValue)
    colStore.readRanges.clear()

    val queriedAt = System.currentTimeMillis()
    queryRows(set2Start, set2Start + 5.minutes.toMillis, set2) shouldEqual 6
    assertPagedUntilNow(set2Start, queriedAt)

    queryRows(set2Start + 20.minutes.toMillis, set2Start + 25.minutes.toMillis, set2) shouldEqual 6
    colStore.readRanges.size shouldEqual 1
  }

  it("should not page chunks older than one skipped for lack of memory") {
    val shard = ingestAndStopSet1()
    val part = shard.partitions.get(0)
    part.removeChunksAt(Long.MaxValue)
    val raw = colStore.readRawPartitions(dataset1.ref, 0, SinglePartitionScan(part.partKeyBytes, 0), AllChunkScan)
                      .toListL.runToFuture.futureValue.head
    colStore.readRanges.clear()

    // A chunk in the middle that can't fit in the shard's block memory
    val chunkSets = raw.chunkSetsTimeOrdered
    val tooBig = chunkSets.size / 2
    val padded = chunkSets.updated(tooBig, chunkSets(tooBig).copy(vectors = Array(ByteBuffer.allocate(shardMemSize))))
    val result = shard.partitionMaker.populateRawChunks(raw.copy(chunkSetsTimeOrdered = padded)).runToFuture
                      .futureValue
    result.isPartialResult shouldEqual true
    // Only the chunks newer than the skipped one are in memory, so memory has no gap
    part.numChunks shouldEqual chunkSets.size - tooBig - 1
    part.earliestTime shouldEqual ChunkSetInfo.getStartTime(chunkSets(tooBig + 1).infoBytes)

    // The next query pages in everything before the earliest chunk in memory
    queryRows(T0, seriesEnd) shouldEqual numSamples
    colStore.readRanges.size shouldEqual 1
  }

  it("should fail an ODP query cleanly when block memory runs out while headroom eviction waits for the lock") {
    val shard = ingestAndStopSet1()
    shard.evictPartitions(1) shouldEqual true
    // Use up every free block, as a burst of ODP queries would
    val blockManager = shard.partitionMaker.blockManager
    blockManager.requestBlocks(blockManager.numFreeBlocks * blockManager.blockSizeInBytes, odp = true)
    blockManager.numFreeBlocks shouldEqual 0

    val split = memStore.getScanSplits(dataset1.ref, 1).head
    val query = QuerySession.makeForTestingOnly()
    memStore.acquireSharedLock(dataset1.ref, 0, query)
    // With under 1% free, the headroom task forces eviction, but first waits for the lock this query holds
    val headroom = Task.eval(shard.evictForHeadroom(runPendingWorkWhileWaiting = true))
                       .executeOn(shard.ingestSched).runToFuture
    try {
      val error = memStore.scanPartitions(dataset1.ref, Seq(0, 1), FilteredPartitionScan(split, set1),
        TimeRangeChunkScan(firstStart, firstEnd), query).toListL.runToFuture.failed.futureValue
      error shouldBe a[QueryLimitException]
      shard.partitions.get(0).numChunks shouldEqual 0 // nothing half paged in
    } finally query.close()
    headroom.futureValue shouldEqual true // evicts once the query has released the lock

    // The shard keeps serving queries
    queryRows(set2Start, set2Start + 5.minutes.toMillis, set2) shouldEqual 6
  }

  it("should keep the old paging when odp-gap-free-paging-enabled is false") {
    val flagOff = ConfigFactory.parseString("memstore.odp-gap-free-paging-enabled = false").withFallback(config)
    val flagOffStore = newMemStore(flagOff)
    try {
      val shard = ingestAndStopSet1(flagOffStore)
      shard.evictPartitions(1) shouldEqual true
      colStore.readRanges.clear()

      queryRows(firstStart, firstEnd, memStore = flagOffStore) shouldEqual samplesBetween(firstStart, firstEnd)
      colStore.readRanges.asScala.toList shouldEqual List(TimeRangeChunkScan(firstStart, firstEnd))
      val method = TimeRangeChunkScan(firstStart, firstEnd)
      shard.asInstanceOf[OnDemandPagingShard].pageUntilNow(method, System.currentTimeMillis()) shouldEqual method
    } finally flagOffStore.shutdown()
  }
}
