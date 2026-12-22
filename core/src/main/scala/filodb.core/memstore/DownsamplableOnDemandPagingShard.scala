package filodb.core.memstore

import scala.concurrent.{Await, ExecutionContext, Future}

import com.typesafe.config.Config
import monix.reactive.Observable

import filodb.core.{DataDropped, DatasetRef, Response, Success}
import filodb.core.binaryrecord2.RecordBuilder
import filodb.core.downsample.{DownsampleConfig, DownsampleFilter}
import filodb.core.memstore.ratelimit.QuotaSource
import filodb.core.metadata.Schemas
import filodb.core.store.{ColumnStore, MetaStore, PartKeyRecord, StoreConfig}
import filodb.memory.NativeMemoryManager

class DownsamplableOnDemandPagingShard (
  ref: DatasetRef,
  schemas: Schemas,
  storeConfig: StoreConfig,
  numShards: Int,
  quotaSource: QuotaSource,
  shardNum: Int,
  bufferMemoryManager: NativeMemoryManager,
  rawStore: ColumnStore,
  downsampleStore: ColumnStore,
  metastore: MetaStore,
  evictionPolicy: PartitionEvictionPolicy,
  downsampleConfig : DownsampleConfig,
  filodbConfig: Config
) (implicit ec: ExecutionContext) extends OnDemandPagingShard(
    ref: DatasetRef,
    schemas: Schemas,
    storeConfig: StoreConfig,
    numShards: Int,
    quotaSource: QuotaSource,
    shardNum: Int,
    bufferMemoryManager: NativeMemoryManager,
    rawStore: ColumnStore,
    metastore: MetaStore,
    evictionPolicy: PartitionEvictionPolicy,
    filodbConfig: Config
) {

  val downsampleTTLSeconds = downsampleConfig.ttls.last.toSeconds //ttlByResolution(highestDSResolution),
  val dsDatasetRef = downsampleConfig.downsampleDatasetRefs(ref.dataset).last

  // Same allow/block filters used by the chunk and index downsampler jobs, so that the downsample index
  // written here only contains series that the chunk downsampler will actually produce data for.
  val downsampleFilter: DownsampleFilter =
    if (filodbConfig.hasPath("downsampler")) DownsampleFilter.fromConfig(filodbConfig.getConfig("downsampler"))
    else DownsampleFilter.NoOp

  private[memstore] def isEligibleForDownsample(p: TimeSeriesPartition): Boolean = {
    // reads only the labels referenced by the filters, not the full label set
    downsampleFilter.isEligible(p.schema.partKeySchema, p.partKeyBase, p.partKeyOffset)
  }

  import FiloSchedulers._

  override def writeDirtyPartKeys(flushGroup: FlushGroup): Future[Response] = {
    val rawResponse : Future[Response] = super.writeDirtyPartKeys(flushGroup)
    var numEligible = 0
    var numBlocked = 0
    val partKeyRecords: Iterator[filodb.core.store.PartKeyRecord] =
      InMemPartitionIterator2(flushGroup.dirtyPartsToFlush)
        .filter { p =>
          val eligible = isEligibleForDownsample(p)
          if (eligible) numEligible += 1 else numBlocked += 1
          eligible
        }
        .map(toPartKeyRecord)
        .flatMap(toDownsamplePartKeyRecord)
    assertThreadName(IOSchedName)
    val updateHour = System.currentTimeMillis() / 1000 / 60 / 60
    val downsampleResponse : Future[Response] = downsampleStore.writePartKeys(
      dsDatasetRef, shardNum, Observable.fromIteratorUnsafe(partKeyRecords), downsampleTTLSeconds, updateHour, false
    ).map { resp =>
      // counters are complete here since writePartKeys has fully consumed the iterator
      if (flushGroup.dirtyPartsToFlush.length > 0) {
        logger.info(s"Finished flush of partKeys to downsample numPartKeys=$numEligible " +
          s"numBlocked=$numBlocked resp=$resp for dataset=$ref shard=$shardNum")
        shardStats.numDirtyDownsamplePartKeysFlushed.increment(numEligible)
        shardStats.numDirtyDownsamplePartKeysBlocked.increment(numBlocked)
      }
      resp
    }.recover { case e =>
      logger.error(s"Internal Error when persisting part keys in dataset=$ref shard=$shardNum - " +
        "should have not reached this state", e)
      DataDropped
    }
    combineResponses(rawResponse, downsampleResponse)
  }

  private def toDownsamplePartKeyRecord(rawPartKeyRecord: PartKeyRecord): Option[PartKeyRecord] = {
    RecordBuilder.buildDownsamplePartKey(rawPartKeyRecord.partKey, schemas).map { k =>
      PartKeyRecord(k, rawPartKeyRecord.startTime, rawPartKeyRecord.endTime, rawPartKeyRecord.shard)
    }
  }

  // Returns the first non-Success response, else Success
  private def combineResponses(responses: Future[Response]*): Future[Response] = {
    Future.sequence(responses).map { results =>
      results.find(_ != Success).getOrElse(Success)
    }
  }
}
