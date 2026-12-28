package filodb.core.memstore

import scala.concurrent.{Future, Promise}
import scala.concurrent.duration._

import com.typesafe.config.ConfigFactory
import monix.eval.Task
import monix.reactive.Observable
import org.scalatest.concurrent.{Eventually, ScalaFutures}
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}

import filodb.core._
import filodb.core.binaryrecord2.RecordBuilder
import filodb.core.metadata.Schemas
import filodb.core.store._
import filodb.memory.MemFactory
import filodb.memory.format.ZeroCopyUTF8String._

/**
 * Tests for reliable detection and persistence of time series endTime, especially for
 * intermittently reporting series (for example delta metrics).
 *
 * Each scenario runs against both shard types: OnDemandPagingShard, and DownsamplableOnDemandPagingShard
 * which additionally writes part keys to the downsample keyspace.
 */
class TimeSeriesShardEndTimeSpec extends AnyFunSpec with Matchers with ScalaFutures with Eventually {
  implicit val s: monix.execution.Scheduler = monix.execution.Scheduler.Implicits.global
  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(10, Seconds), interval = Span(50, Millis))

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
        latestPartKeys.put(Schemas.global.part.binSchema.stringify(pk.partKey), pk)
      }.map(_ => Success)
    }

    def persistedEndTime(seriesName: String): Long = {
      import scala.jdk.CollectionConverters._
      latestPartKeys.asScala.collectFirst {
        case (k, v) if k.contains(seriesName) => v.endTime
      }.getOrElse(fail(s"part key for $seriesName was never persisted"))
    }
  }

  val ref = DatasetRef("prometheus")
  val flushInterval = 1.hour.toMillis
  val storeConf = TestData.storeConf.copy(groupsPerShard = 1, flushInterval = 1.hour, maxChunkTime = 2.hours,
                                          diskTTLSeconds = 3.days.toSeconds.toInt)

  // Series 0 is the intermittent series under test (partId 0); Series 1 keeps the shard
  // ingesting so flushes keep happening.
  val lastSampleTs = 100000L
  val t0 = 1000L

  class Fixture(writeDownsampleIndex: Boolean, extraDownsamplerConfig: String = "") {
    val config = ConfigFactory.parseString(
        s"filodb.downsampler.write-downsample-index-by-raw-ingesting-store = $writeDownsampleIndex")
      .withFallback(ConfigFactory.parseString(extraDownsamplerConfig).atPath("filodb.downsampler"))
      .withFallback(ConfigFactory.load("application_test.conf")).resolve().getConfig("filodb")
    val rawStore = new RecordingColumnStore
    val dsStore = new RecordingColumnStore
    val memStore = new TimeSeriesMemStore(config, rawStore, dsStore, new InMemoryMetaStore())
    memStore.setup(ref, Schemas.global, 0, storeConf, 1, TestData.downsampleConf)
    val shard = memStore.getShardE(ref, 0)
    if (writeDownsampleIndex) shard shouldBe a[DownsamplableOnDemandPagingShard]

    private var offset = 0

    /** Builds a one-sample gauge container for series `seriesName`, with the given sample and ingestion time. */
    def sample(seriesName: String, sampleTs: Long, ingestionTime: Long): SomeData = {
      offset += 1
      val builder = new RecordBuilder(MemFactory.onHeapFactory) {
        override def currentTimeMillis: Long = ingestionTime
      }
      builder.startNewRecord(Schemas.gauge)
      builder.addSlowly(sampleTs)
      builder.addSlowly(1.0)
      builder.addSlowly("intermittent_delta".utf8)
      builder.addSlowly(Map("_ws_".utf8 -> "ws".utf8, "_ns_".utf8 -> "ns".utf8, "series".utf8 -> seriesName.utf8))
      builder.endRecord()
      SomeData(builder.allContainers.head, offset)
    }

    /** Mimics TimeSeriesShard.startIngestion: create flush tasks, ingest, then run the flush tasks. */
    def ingestAndStartFlush(data: SomeData): Future[Seq[Response]] = {
      val tasks = shard.createFlushTasks(data.records)
      shard.ingest(data)
      Task.sequence(tasks).runToFuture
    }

    def ingestAndFlush(data: SomeData): Seq[Response] = ingestAndStartFlush(data).futureValue

    /** Checks the endTime persisted for Series 0 in the raw keyspace, and in the downsample keyspace if enabled */
    def persistedEndTimeShouldEqual(expected: Long): Unit = {
      rawStore.persistedEndTime("Series 0") shouldEqual expected
      if (writeDownsampleIndex) dsStore.persistedEndTime("Series 0") shouldEqual expected
    }

    /**
     * Ingests one sample for Series 0, then keeps Series 1 going for two flush intervals so that
     * Series 0 ends.
     */
    def ingestUntilIntermittentSeriesEnds(): Unit = {
      ingestAndFlush(sample("Series 0", lastSampleTs, t0))
      ingestAndFlush(sample("Series 1", lastSampleTs + 1000, t0 + 1))
      // first flush: Series 0 chunk gets flushed, series still considered ingesting
      ingestAndFlush(sample("Series 1", lastSampleTs + flushInterval, t0 + flushInterval))
      shard.partitions.get(0).ingesting shouldEqual true
      persistedEndTimeShouldEqual(Long.MaxValue)
      // second flush: no chunks for Series 0, so its end is detected
      ingestAndFlush(sample("Series 1", lastSampleTs + 2 * flushInterval, t0 + 2 * flushInterval))
      shard.partitions.get(0).ingesting shouldEqual false
      shard.refreshPartKeyIndexBlocking()
      shard.partKeyIndex.endTimeFromPartId(0) shouldEqual lastSampleTs
      persistedEndTimeShouldEqual(lastSampleTs)
    }
  }

  private def withFixture(writeDownsampleIndex: Boolean)(test: Fixture => Unit): Unit = {
    val f = new Fixture(writeDownsampleIndex)
    try test(f) finally f.memStore.shutdown()
  }

  for { writeDownsampleIndex <- Seq(false, true) } {
    val mode = if (writeDownsampleIndex) "with downsample index writes" else "without downsample index writes"

    describe(s"endTime detection $mode") {
      it("should detect and persist end of ingestion of an intermittent series") {
        withFixture(writeDownsampleIndex) { f =>
          f.ingestUntilIntermittentSeriesEnds()
        }
      }

      it("should not reactivate an ended series when its new sample is dropped as out of order") {
        withFixture(writeDownsampleIndex) { f =>
          import f.shard
          f.ingestUntilIntermittentSeriesEnds()
          val activeBefore = shard.activelyIngesting.synchronized(shard.activelyIngesting.size)

          // late / re-sent sample, older than what has already been ingested and flushed. It is dropped.
          f.ingestAndFlush(f.sample("Series 0", lastSampleTs - 1000, t0 + 2 * flushInterval + 1))

          shard.partitions.get(0).ingesting shouldEqual false
          shard.activelyIngesting.synchronized(shard.activelyIngesting(0)) shouldEqual false
          shard.activelyIngesting.synchronized(shard.activelyIngesting.size) shouldEqual activeBefore
          shard.refreshPartKeyIndexBlocking()
          shard.partKeyIndex.endTimeFromPartId(0) shouldEqual lastSampleTs
        }
      }

      it("should still reactivate an ended series when a newer sample arrives") {
        withFixture(writeDownsampleIndex) { f =>
          import f.shard
          f.ingestUntilIntermittentSeriesEnds()

          f.ingestAndFlush(f.sample("Series 0", lastSampleTs + 3 * flushInterval, t0 + 2 * flushInterval + 1))

          shard.partitions.get(0).ingesting shouldEqual true
          shard.refreshPartKeyIndexBlocking()
          shard.partKeyIndex.endTimeFromPartId(0) shouldEqual Long.MaxValue
        }
      }

      it("should persist endTime even if the ended partition is evicted before part keys are written") {
        withFixture(writeDownsampleIndex) { f =>
          import f.shard
          f.ingestAndFlush(f.sample("Series 0", lastSampleTs, t0))
          f.ingestAndFlush(f.sample("Series 1", lastSampleTs + 1000, t0 + 1))
          f.ingestAndFlush(f.sample("Series 1", lastSampleTs + flushInterval, t0 + flushInterval))
          // Series 0 part key was persisted as actively ingesting
          f.persistedEndTimeShouldEqual(Long.MaxValue)

          // Next flush detects the end of Series 0. Hold back chunk write completion so that part key
          // persistence (which waits for chunk writes) happens after the eviction below.
          val gate = Promise[Unit]()
          f.rawStore.chunkWriteGate = gate.future
          val flushFut = f.ingestAndStartFlush(
            f.sample("Series 1", lastSampleTs + 2 * flushInterval, t0 + 2 * flushInterval))
          eventually { shard.partitions.get(0).ingesting shouldEqual false }

          // memory pressure: the just-ended partition is evicted
          shard.evictPartitions(1) shouldEqual true
          Option(shard.partitions.get(0)) shouldEqual None

          gate.success(())
          flushFut.futureValue

          f.persistedEndTimeShouldEqual(lastSampleTs)
          shard.refreshPartKeyIndexBlocking()
          shard.partKeyIndex.endTimeFromPartId(0) shouldEqual lastSampleTs
        }
      }
    }
  }

  describe("endTime detection with downsample filters") {
    it("should not write a blocked series to the downsample keyspace, even when it ends") {
      val f = new Fixture(writeDownsampleIndex = true,
                          """block-filter-groups = [ ["series=\"Series 0\""] ]""")
      try {
        import f.shard
        f.ingestAndFlush(f.sample("Series 0", lastSampleTs, t0))
        f.ingestAndFlush(f.sample("Series 1", lastSampleTs + 1000, t0 + 1))
        f.ingestAndFlush(f.sample("Series 1", lastSampleTs + flushInterval, t0 + flushInterval))
        f.ingestAndFlush(f.sample("Series 1", lastSampleTs + 2 * flushInterval, t0 + 2 * flushInterval))
        shard.partitions.get(0).ingesting shouldEqual false

        f.rawStore.persistedEndTime("Series 0") shouldEqual lastSampleTs
        f.dsStore.persistedEndTime("Series 1") shouldEqual Long.MaxValue
        import scala.jdk.CollectionConverters._
        f.dsStore.latestPartKeys.keys.asScala.exists(_.contains("Series 0")) shouldEqual false
      } finally f.memStore.shutdown()
    }
  }
}
