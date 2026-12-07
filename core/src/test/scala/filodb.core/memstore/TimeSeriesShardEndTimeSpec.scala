package filodb.core.memstore

import scala.concurrent.{Future, Promise}
import scala.concurrent.duration._

import com.typesafe.config.ConfigFactory
import monix.eval.Task
import monix.reactive.Observable
import org.scalatest.BeforeAndAfter
import org.scalatest.concurrent.{Eventually, ScalaFutures}
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}

import filodb.core._
import filodb.core.metadata.Schemas
import filodb.core.store._

/**
 * Tests for reliable detection and persistence of time series endTime, especially for
 * intermittently reporting series (for example delta metrics).
 */
class TimeSeriesShardEndTimeSpec extends AnyFunSpec with Matchers with BeforeAndAfter
                                 with ScalaFutures with Eventually {
  implicit val s: monix.execution.Scheduler = monix.execution.Scheduler.Implicits.global
  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(10, Seconds), interval = Span(50, Millis))

  import MachineMetricsData._

  /**
   * Column store that remembers the latest persisted PartKeyRecord per series, and that can
   * hold back completion of chunk writes so tests can control what happens between
   * endTime detection (done while chunks are consumed) and part key persistence.
   */
  class RecordingColumnStore extends NullColumnStore {
    @volatile var chunkWriteGate: Future[Unit] = Future.successful(())
    val latestPartKeys = new java.util.concurrent.ConcurrentHashMap[String, PartKeyRecord]()

    override def write(ref: DatasetRef, chunksets: Observable[ChunkSet], diskTimeToLive: Long): Future[Response] = {
      val gate = chunkWriteGate
      chunksets.foreach { cs => cs.listener(cs.info) }.flatMap(_ => gate).map(_ => Success)
    }

    override def writePartKeys(ref: DatasetRef, shard: Int,
                               partKeys: Observable[PartKeyRecord], diskTTLSeconds: Long,
                               updateHour: Long, writeToPkUTTable: Boolean = true): Future[Response] = {
      partKeys.foreach { pk =>
        latestPartKeys.put(dataset1.partKeySchema.stringify(pk.partKey), pk)
      }.map(_ => Success)
    }
  }

  val config = ConfigFactory.load("application_test.conf").getConfig("filodb")
  val colStore = new RecordingColumnStore
  val memStore = new TimeSeriesMemStore(config, colStore, colStore, new InMemoryMetaStore())

  val flushInterval = 1.hour.toMillis
  val storeConf = TestData.storeConf.copy(groupsPerShard = 1, flushInterval = 1.hour, maxChunkTime = 2.hours,
                                          diskTTLSeconds = 3.days.toSeconds.toInt)

  after {
    colStore.chunkWriteGate = Future.successful(())
    colStore.latestPartKeys.clear()
    memStore.reset()
    memStore.metastore.clearAllData()
  }

  private def setupShard(): TimeSeriesShard = {
    memStore.setup(dataset1.ref, Schemas(schema1), 0, storeConf, 1, TestData.downsampleConf)
    memStore.getShardE(dataset1.ref, 0)
  }

  private var offset = 0

  /** Builds a one-sample container for series `seriesName`, with the given sample and ingestion time. */
  private def sample(seriesName: String, sampleTs: Long, ingestionTime: Long): SomeData = {
    offset += 1
    records(dataset1, Stream(Seq(sampleTs, 1.0, 2.0, 3.0, 4L, seriesName)), offset, ingestionTime)
  }

  /** Mimics TimeSeriesShard.startIngestion: create flush tasks, ingest, then run the flush tasks. */
  private def ingestAndStartFlush(shard: TimeSeriesShard, data: SomeData): Future[Seq[Response]] = {
    val tasks = shard.createFlushTasks(data.records)
    shard.ingest(data)
    Task.sequence(tasks).runToFuture
  }

  private def ingestAndFlush(shard: TimeSeriesShard, data: SomeData): Seq[Response] =
    ingestAndStartFlush(shard, data).futureValue

  private def persistedEndTime(seriesName: String): Long = {
    import scala.jdk.CollectionConverters._
    colStore.latestPartKeys.asScala.collectFirst {
      case (k, v) if k.contains(seriesName) => v.endTime
    }.getOrElse(fail(s"part key for $seriesName was never persisted"))
  }

  // Series 0 is the intermittent series under test (partId 0); Series 1 keeps the shard
  // ingesting so flushes keep happening.
  val lastSampleTs = 100000L
  val t0 = 1000L

  /**
   * Ingests one sample for Series 0, then keeps Series 1 going for two flush intervals so that
   * Series 0 ends. Returns the shard with endTime detected for Series 0.
   */
  private def ingestUntilIntermittentSeriesEnds(shard: TimeSeriesShard): Unit = {
    ingestAndFlush(shard, sample("Series 0", lastSampleTs, t0))
    ingestAndFlush(shard, sample("Series 1", lastSampleTs + 1000, t0 + 1))
    // first flush: Series 0 chunk gets flushed, series still considered ingesting
    ingestAndFlush(shard, sample("Series 1", lastSampleTs + flushInterval, t0 + flushInterval))
    shard.partitions.get(0).ingesting shouldEqual true
    // second flush: no chunks for Series 0, so its end is detected
    ingestAndFlush(shard, sample("Series 1", lastSampleTs + 2 * flushInterval, t0 + 2 * flushInterval))
    shard.partitions.get(0).ingesting shouldEqual false
    shard.refreshPartKeyIndexBlocking()
    shard.partKeyIndex.endTimeFromPartId(0) shouldEqual lastSampleTs
    persistedEndTime("Series 0") shouldEqual lastSampleTs
  }

  it("should not reactivate an ended series when its new sample is dropped as out of order") {
    val shard = setupShard()
    ingestUntilIntermittentSeriesEnds(shard)
    val activeBefore = shard.activelyIngesting.synchronized(shard.activelyIngesting.size)

    // late / re-sent sample, older than what has already been ingested and flushed. It is dropped.
    ingestAndFlush(shard, sample("Series 0", lastSampleTs - 1000, t0 + 2 * flushInterval + 1))

    shard.partitions.get(0).ingesting shouldEqual false
    shard.activelyIngesting.synchronized(shard.activelyIngesting(0)) shouldEqual false
    shard.activelyIngesting.synchronized(shard.activelyIngesting.size) shouldEqual activeBefore
    shard.refreshPartKeyIndexBlocking()
    shard.partKeyIndex.endTimeFromPartId(0) shouldEqual lastSampleTs
  }

  it("should still reactivate an ended series when a newer sample arrives") {
    val shard = setupShard()
    ingestUntilIntermittentSeriesEnds(shard)

    ingestAndFlush(shard, sample("Series 0", lastSampleTs + 3 * flushInterval, t0 + 2 * flushInterval + 1))

    shard.partitions.get(0).ingesting shouldEqual true
    shard.refreshPartKeyIndexBlocking()
    shard.partKeyIndex.endTimeFromPartId(0) shouldEqual Long.MaxValue
  }

  it("should persist endTime even if the ended partition is evicted before part keys are written") {
    val shard = setupShard()
    ingestAndFlush(shard, sample("Series 0", lastSampleTs, t0))
    ingestAndFlush(shard, sample("Series 1", lastSampleTs + 1000, t0 + 1))
    ingestAndFlush(shard, sample("Series 1", lastSampleTs + flushInterval, t0 + flushInterval))
    // Series 0 part key was persisted as actively ingesting
    persistedEndTime("Series 0") shouldEqual Long.MaxValue

    // Next flush detects the end of Series 0. Hold back chunk write completion so that part key
    // persistence (which waits for chunk writes) happens after the eviction below.
    val gate = Promise[Unit]()
    colStore.chunkWriteGate = gate.future
    val flushFut = ingestAndStartFlush(shard,
      sample("Series 1", lastSampleTs + 2 * flushInterval, t0 + 2 * flushInterval))
    eventually { shard.partitions.get(0).ingesting shouldEqual false }

    // memory pressure: the just-ended partition is evicted
    shard.evictPartitions(1) shouldEqual true
    shard.partitions.get(0) shouldEqual null

    gate.success(())
    flushFut.futureValue

    persistedEndTime("Series 0") shouldEqual lastSampleTs
    shard.refreshPartKeyIndexBlocking()
    shard.partKeyIndex.endTimeFromPartId(0) shouldEqual lastSampleTs
  }
}
