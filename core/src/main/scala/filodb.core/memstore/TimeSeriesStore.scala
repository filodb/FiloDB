package filodb.core.memstore

import java.lang.management.{BufferPoolMXBean, ManagementFactory}
import java.util.concurrent.TimeUnit

import scala.concurrent.Future
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

import monix.eval.Task
import monix.execution.{CancelableFuture, Scheduler}
import monix.reactive.Observable
import net.ceedubs.ficus.Ficus._

import filodb.core.{DatasetRef, ErrorResponse, GlobalScheduler, Response}
import filodb.core.binaryrecord2.RecordContainer
import filodb.core.downsample.DownsampleConfig
import filodb.core.metadata.{Column, DataSchema, Schemas}
import filodb.core.metadata.Column.ColumnType._
import filodb.core.metrics.FilodbMetrics
import filodb.core.query.{ColumnFilter, QuerySession}
import filodb.core.store._
import filodb.memory.MemFactory
import filodb.memory.format.{vectors => bv, _}

final case class ShardAlreadySetup(dataset: DatasetRef, shard: Int) extends
    Exception(s"Dataset $dataset shard $shard already setup")

sealed trait DataOrCommand
// Typically one RecordContainer is a single Kafka message, a container with multiple BinaryRecords
final case class SomeData(records: RecordContainer, offset: Long) extends DataOrCommand

/**
 * @param dirtyPartsToFlush partIds whose part keys need to be persisted at the end of the flush
 */
final case class FlushGroup(shard: Int, groupNum: Int, flushWatermark: Long,
                            dirtyPartsToFlush: debox.Buffer[Int]) {
  /**
   * Part key records snapshotted when end of ingestion is detected during this flush, so they can be
   * persisted even if the partition is evicted before part keys are written. Allocated only for flushes
   * that detect ended series. Written while the flush consumes chunks, and read only after the chunk write
   * completes, so no synchronization is needed.
   */
  private var ended: Option[EndedPartKeys] = None

  private[memstore] def addEndedPartKey(partId: Int, record: PartKeyRecord): Unit = {
    if (ended.isEmpty) ended = Some(new EndedPartKeys)
    ended.get.partIds += partId
    ended.get.records += record
  }

  private[memstore] def endedPartKeys: Option[EndedPartKeys] = ended
}

private[memstore] final class EndedPartKeys {
  val partIds = debox.Buffer.empty[Int]
  val records = debox.Buffer.empty[PartKeyRecord]
}

final case class FlushError(err: ErrorResponse) extends Exception(s"Flush error $err")


/**
 * A TimeSeriesStore is the interface for the uber data structure that represents the
 * in-memory representation of time series database on one node.
 * A TimeSeriesStore contains shards of data for one or more datasets, with optimized ingestion pipeline for
 * each shard.
 */
trait TimeSeriesStore extends ChunkSource {

  val jvmPoolCount = FilodbMetrics.gauge("filodb_jvm_memory_buffer_pool_count")
  val jvmPoolUsed = FilodbMetrics.bytesGauge("filodb_jvm_memory_buffer_pool_used")
  val jvmPoolCapacity = FilodbMetrics.bytesGauge("filodb_jvm_memory_buffer_pool_capacity")

  // this is added since Kamon does not report stats on direct and mapped memory pools which lucene uses
  Observable.interval(FiniteDuration.apply(1, TimeUnit.MINUTES))
    .foreach { _ =>
      val pools = ManagementFactory.getPlatformMXBeans(classOf[BufferPoolMXBean])
      for (pool <- pools.asScala) {
        jvmPoolCount.update(pool.getCount.toDouble, Map("poolName" -> pool.getName))
        jvmPoolUsed.update(pool.getMemoryUsed.toDouble, Map("poolName" -> pool.getName))
        jvmPoolCapacity.update(pool.getTotalCapacity.toDouble, Map("poolName" -> pool.getName))
      }
    }(GlobalScheduler.globalImplicitScheduler)

  /**
    * Persistent column store. Ingested data will eventually be poured into this sink for persistence, and
    * read from this store on demand as needed for recovery purposes.
    */
  def store: ColumnStore
  def metastore: MetaStore

  /**
   * Sets up one shard of a dataset for ingestion and the schema to be used when ingesting.
   * Once set up, the schema may not be changed.  The schema should be the same for all shards.
   * This method only succeeds if the dataset and shard has not already been setup.
   * @param schemas the Schemas that the shards can ingest. Might vary depending on dataset.
   * @param storeConf the store configuration for that dataset.  Each dataset may have a different mem config.
   *                  See sourceconfig.store section in conf/timeseries-dev-source.conf
   * @param downsampleConfig configuration for downsampling operation. By default it is disabled.
   */
  def setup(ref: DatasetRef, schemas: Schemas, shard: Int,
            storeConf: StoreConfig, numShards: Int,
            downsampleConfig: DownsampleConfig = DownsampleConfig.disabled): Unit

  /**
   * Ingests new rows, making them immediately available for reads
   * NOTE: this method is not intended to be the main ingestion method, just used for testing.
   *       Instead the more reactive ingestStream method should be used.
   *
   * @param dataset the dataset to ingest into
   * @param shard shard number to ingest into
   * @param data a RecordContainer with BinaryRecords conforming to the schema used in setup(), and offset
   */
  def ingest(dataset: DatasetRef, shard: Int, data: SomeData): Unit

  /**
   * Sets up a shard of a dataset to continuously ingest new sets of records from a stream.
   * The records are immediately available for reads from that shard of the memstore.
   * Errors during ingestion are handled by the errHandler.
   *
   * Flushes to the ChunkSink are initiated at the discretion of the method implementation.
   * The preferred strategy is to rely on the ingestion time obtained from the SomeData
   * RecordContainers, but flushing can also be performed at regular intervals or based on
   * resource limits.
   *
   * NOTE: does not check that existing streams are not already writing to this store.  That needs to be
   * handled by an upper layer.  Multiple stream ingestion is not guaranteed to be thread safe, a single
   * stream is safe for now.
   * NOTE2: ingest happens on the shard's single ingestion thread, except for flushes which are scheduled on the
   * passed in flushSched
   *
   * @param dataset the dataset to ingest into
   * @param shard shard number to ingest into
   * @param stream the stream of SomeData() with records conforming to dataset ingestion schema
   * @param flushSched the Scheduler to use to schedule flush tasks
   * @return a CancelableFuture for cancelling the stream subscription, which should be done on teardown
   *        the Future completes the stream ends.  It is up to the caller to ensure this.
   */
  def startIngestion(dataset: DatasetRef,
                     shard: Int,
                     stream: Observable[SomeData],
                     flushSched: Scheduler,
                     cancelTask: Task[Unit] = Task {}): CancelableFuture[Unit]

  def recoverIndex(dataset: DatasetRef, shard: Int): Future[Long]

  /**
   * Sets up streaming recovery of a shard from ingest records.  This is a separate API for several reasons:
   * 1. No flushing occurs during recovery.  We are recovering the write buffers before they get flushed.
   * 2. Ingested records that have an offset below the group watermark in checkpoints are skipped. They should have
   *    been flushed already.
   * 3. This returns an Observable of offsets that are read in, at roughly every "reportingInterval" offsets.  This
   *    is used for reporting recovery progress and to know when to end the recovery stream.
   *
   * This allows a MemStore to implement a more efficient recovery stream.  Some assumptions are made:
   * - The stream should restart from the min(checkpoints)
   * - The caller is responsible for subscribing the resulting stream, ending it, and handling errors
   *
   * @param dataset the dataset to ingest/recover into
   * @param shard shard number to ingest/recover into
   * @param stream the stream of SomeData() with records conforming to dataset ingestion schema.
   *               It should restart from the min(checkpoints)
   * @param checkpoints the write checkpoints for each subgroup, a Map(subgroup# -> checkpoint).  Records for that
   *                    subgroup with an offset below the checkpoint will be skipped, since they have been persisted.
   * @param reportingInterval the interval at which the latest offsets ingested will be sent back
   * @return an Observable of the latest ingested offsets.  Caller is responsible for subscribing and ending the stream
   */
  def createDataRecoveryObservable(dataset: DatasetRef,
                                   shard: Int,
                                   stream: Observable[SomeData],
                                   startOffset: Long,
                                   endOffset: Long,
                                   checkpoints: Map[Int, Long],
                                   reportingInterval: Long)
                                  (implicit timeout: FiniteDuration = 60.seconds): Observable[Long]

  /**
   * Returns the names of tags or columns that are indexed at the partition level, across
   * all shards on this node
   * @return an index name and shard number
   */
  def indexNames(dataset: DatasetRef, limit: Int): Seq[(String, Int)]

  /**
   * Returns values for a given index name (and # of series for each) for a dataset and shard,
   * in order of decreasing frequency/# of series per item.
   * @param topK the number of top items to return
   */
  def labelValues(dataset: DatasetRef, shard: Int, labelName: String, topK: Int = 100): Seq[TermInfo]

  /**
   * Returns values for a given index name (and # of series for each) for a dataset and shard,
   * in order of decreasing frequency/# of series per item.
   * @param limit the number of top items to return
   */
  def labelNames(dataset: DatasetRef, shard: Int, filters: Seq[ColumnFilter],
                 end: Long, start: Long): Seq[String]

  /**
    * Returns the values of a given label-names for the matching Column Filters
    * that are indexed at the partition level, on the given
    * shard on this node.
    * @return an Iterator for the index values
    */
  def labelValuesWithFilters(dataset: DatasetRef, shard: Int,
                             filters: Seq[ColumnFilter],
                             labelNames: Seq[String], end: Long,
                             start: Long, querySession: QuerySession,
                             limit: Int): Iterator[Map[ZeroCopyUTF8String, ZeroCopyUTF8String]]

  /**
   * Returns the values of a given label-name for the matching Column Filters
   * that are indexed at the partition level, on the given
   * shard on this node.
   * @return an Iterator for the index values
   */
  def singleLabelValueWithFilters(dataset: DatasetRef, shard: Int, filters: Seq[ColumnFilter],
                                  label: String, end: Long,
                                  start: Long, querySession: QuerySession, limit: Int): Iterator[ZeroCopyUTF8String]

  /**
    * Returns the indexed TimeSeriesPartitions matching the column filters,
    * on the given shard on this node.
    * @return an Iterator for the TimeSeriesPartition
    */
  def partKeysWithFilters(dataset: DatasetRef, shard: Int, filters: Seq[ColumnFilter],
                          fetchFirstLastSampleTimes: Boolean, end: Long, start: Long,
                          limit: Int,
                          querySession: QuerySession): Iterator[Map[ZeroCopyUTF8String, ZeroCopyUTF8String]]

  /**
   * Returns the number of partitions being maintained in the memtable for a given shard
   * @return -1 if dataset not found, otherwise number of active partitions
   */
  def numPartitions(dataset: DatasetRef, shard: Int): Int

  /**
   * Number of total rows ingested for that shard
   */
  def numRowsIngested(dataset: DatasetRef, shard: Int): Long

  def numRowsIngested(dataset: DatasetRef): Long =
    activeShards(dataset).map(s => numRowsIngested(dataset, s)).sum

  /**
   * Returns the latest offset of a given shard
   */
  def latestOffset(dataset: DatasetRef, shard: Int): Long

  /**
   * The active shards for a given dataset
   */
  def activeShards(dataset: DatasetRef): Seq[Int]

  /**
   * Commits the index immediately so that queries can pick up the latest changes.  Used for testing.
   */
  def refreshIndexForTesting(dataset: DatasetRef): Unit

  /**
   * Analyzes a corrupt pointer/vector for reclaim and ownership history, and logs details
   */
  def analyzeAndLogCorruptPtr(ref: DatasetRef, cve: CorruptVectorException): Unit

  /**
   * WARNING: truncates all the data in the memstore for the given dataset, and also the data
   *          in any underlying ChunkSink too.
   * @return Success, or some ErrorResponse
   */
  def truncate(dataset: DatasetRef, numShards: Int): Future[Response]

  /**
   * Resets the state of the MemStore. Usually used for testing.
   */
  def reset(): Unit

  /**
   * Shuts down the MemStore and releases all previously allocated memory
   */
  def shutdown(): Unit
}

object TimeSeriesStore {
  /**
   * Figures out the AppendableVectors for each column, depending on type and whether it is a static/
   * constant column for each partition.
   */
  def getAppendables(memFactory: MemFactory,
                     schema: DataSchema,
                     config: StoreConfig): Array[BinaryAppendableVector[_]] = {
    val maxElements = config.maxChunksSize
    schema.columns.zipWithIndex.map { case (col, index) =>
      col.columnType match {
        // Time series data doesn't really need the NA/null functionality, so use more optimal vectors
        // to save memory and CPU
        case IntColumn       => bv.IntBinaryVector.appendingVectorNoNA(memFactory, maxElements)
        case LongColumn      => bv.LongBinaryVector.appendingVectorNoNA(memFactory, maxElements)
        case DoubleColumn    => bv.DoubleVector.appendingVectorNoNA(memFactory, maxElements,
                                  detectDrops = col.params.as[Option[Boolean]]("detectDrops").getOrElse(false))
        case TimestampColumn => bv.LongBinaryVector.timestampVector(memFactory, maxElements)
        case StringColumn    => bv.UTF8Vector.appendingVector(memFactory, maxElements, config.maxBlobBufferSize)
        case HistogramColumn => val counter = col.params.as[Option[Boolean]]("counter").getOrElse(false)
                                val exponential = col.params.as[Option[Boolean]]("exp").getOrElse(false)
                                if (counter)
                                  bv.HistogramVector.appendingSect(memFactory, config.maxBlobBufferSize)
                                else if (exponential)
                                  bv.HistogramVector.appendingExp(memFactory, config.maxBlobBufferSize)
                                else
                                  bv.HistogramVector.appending(memFactory, config.maxBlobBufferSize)
        case other: Column.ColumnType => ???
      }
    }.toArray
  }
}
