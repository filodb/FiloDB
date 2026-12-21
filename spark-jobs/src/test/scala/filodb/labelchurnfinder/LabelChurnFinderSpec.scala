package filodb.labelchurnfinder

import com.typesafe.config.ConfigFactory
import filodb.core.binaryrecord2.RecordBuilder
import filodb.core.downsample.OffHeapMemory
import filodb.core.metadata.{Dataset, Schemas}
import filodb.core.store.{PartKeyRecord, StoreConfig}
import filodb.downsampler.chunk.DownsamplerSettings
import filodb.memory.format.UnsafeUtils
import filodb.memory.format.ZeroCopyUTF8String._
import monix.reactive.Observable
import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.mockito.MockitoSugar
import org.scalatest.{BeforeAndAfterAll}
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}

import java.io.File
import java.time.Instant
import LabelChurnFinder._
import org.mockito.ArgumentMatchers.any

class LabelChurnFinderSpec extends AnyFunSpec with Matchers with BeforeAndAfterAll with ScalaFutures with MockitoSugar {
  implicit val defaultPatience: PatienceConfig = PatienceConfig(timeout = Span(30, Seconds), interval = Span(250, Millis))

  val baseConf = ConfigFactory.parseFile(new File("conf/timeseries-filodb-server.conf")).resolve()
  var sparkSession: SparkSession = _

  val now = 1752700000000L
  val jobConfig = ConfigFactory.parseString(
    s"""
       |filodb.labelchurnfinder.pk-filters.0._ws_ = bulk_ws
       |filodb.labelchurnfinder.since-time = "${Instant.ofEpochMilli(now).toString}"
       |filodb.labelchurnfinder.raw-dataset-name = prometheus
       |""".stripMargin)

  val rawDataStoreConfig = StoreConfig(ConfigFactory.parseString( """
                                                                    |flush-interval = 1h
                                                                    |shard-mem-size = 1MB
                """.stripMargin))

  val offheapMem = new OffHeapMemory(Seq(Schemas.gauge, Schemas.promCounter, Schemas.promHistogram,
    Schemas.deltaCounter, Schemas.deltaHistogram, Schemas.untyped,
    Schemas.otelDeltaHistogram, Schemas.otelCumulativeHistogram,
    Schemas.otelExpDeltaHistogram),
    Map.empty, 100, rawDataStoreConfig)

  val rawDataset = Dataset("prometheus", Schemas.promCounter)

  val bulkSeriesTags = Map("_ws_".utf8 -> "bulk_ws".utf8, "_ns_".utf8 -> "bulk_ns".utf8)

  val settings = new DownsamplerSettings(jobConfig.withFallback(baseConf))
  val numShards = settings.numShards
  val colStore = new LabelChurnFinder(settings).colStore

  val numPods = 30
  val numInstances = 10
  val numNs = 2
  val numContainers = 20000

  override def beforeAll(): Unit = {
    colStore.initialize(rawDataset.ref, numShards, settings.rawDatasetIngestionConfig.resources).futureValue
    colStore.truncate(rawDataset.ref, numShards).futureValue
  }

  override def afterAll(): Unit = {
    offheapMem.free()
    if (sparkSession != null) {
      sparkSession.stop()
    }
  }

  it("should simulate bulk part key records being written into raw for processing") {
    val partBuilder = new RecordBuilder(offheapMem.nativeMemoryManager)
    val schemas = Seq(Schemas.promHistogram, Schemas.gauge, Schemas.promCounter, Schemas.deltaCounter,
      Schemas.deltaHistogram, Schemas.untyped, Schemas.otelDeltaHistogram,
      Schemas.otelCumulativeHistogram, Schemas.otelExpDeltaHistogram)
    case class PkToWrite(pkr: PartKeyRecord, updateHour: Long)
    val pks = for { i <- 0 to numContainers } yield {
      val schema = schemas(i % schemas.size)
      val partKey = partBuilder.partKeyFromObjects(schema, s"bulkmetric", Map(
        "_ws_".utf8 -> "bulk_ws".utf8,
        "_ns_".utf8 -> s"bulk_ns${i % numNs}".utf8,
        "pod".utf8 -> s"pod${i % numPods}".utf8,
        "instance".utf8 -> s"instance${i % numInstances}".utf8,
        "container".utf8 -> s"container$i".utf8))
      val bytes = schema.partKeySchema.asByteArray(UnsafeUtils.ZeroPointer, partKey)
      val startTime = i + now
      val endTime = if (i % 2 == 0) Long.MaxValue else  i + 500 + now
      PkToWrite(PartKeyRecord(bytes, startTime, endTime, i % numShards), 0)
    }

    val rawDataset = Dataset("prometheus", Schemas.promHistogram)
    pks.groupBy(k => (k.pkr.shard, k.updateHour)).foreach { case ((shard, updHour), shardPks) =>
      colStore.writePartKeys(rawDataset.ref, shard, Observable.fromIterable(shardPks).map(_.pkr),
        259200, updHour).futureValue
    }
  }

  private def localSparkConf(): SparkConf = {
    val sparkConf = new SparkConf(loadDefaults = true)
    sparkConf.setMaster("local[2]")
    // Pin driver/executor to loopback so tests pass regardless of WiFi/VPN state.
    // Without this, InetAddress.getLocalHost resolves to the WiFi IP on macOS,
    // causing Spark internal RPC to bind on a non-loopback address that may not be reachable.
    sparkConf.set("spark.driver.host", "127.0.0.1")
    sparkConf.set("spark.driver.bindAddress", "127.0.0.1")
    sparkConf
  }

  it ("should run LCF job for one namespace and workspace") {
    val sparkConf = localSparkConf()
    val filterConfig = ConfigFactory.parseString(
      s"""
         |filodb.labelchurnfinder.pk-filters.0._ns_ = bulk_ns0
         |filodb.labelchurnfinder.pk-filters.0._ws_ = "b.*_ws"
         |""".stripMargin)
    val settings2 = new DownsamplerSettings(filterConfig.withFallback(jobConfig.withFallback(baseConf)))
    val lcf = new LabelChurnFinder(settings2)
    sparkConf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    sparkSession = SparkSession.builder()
      .appName("LabelChurnFinder")
      .config(sparkConf)
      .getOrCreate()

    val labelStats = lcf.computeLabelStats(lcf.explodeLabels(lcf.scanPartKeys(sparkSession)))
    val result = lcf.countsFromSketches(labelStats).collect()
    result.length shouldEqual 6
    val cards = result.map { row => (row.getAs[String](WsCol),
                                     row.getAs[String](LabelCol),
                                     row.getAs[Long](LabelCard1h),
                                     row.getAs[Long](LabelCard7d)) }.toSet
    cards shouldEqual Set(
      ("bulk_ws", "_ns_", 1, 1),
      ("bulk_ws", "_ws_", 1, 1),
      ("bulk_ws", "instance", numInstances/2, numInstances/2),
      ("bulk_ws", "container", 10207, 10207),
      ("bulk_ws", "_metric_", 1, 1),
      ("bulk_ws", "pod", numPods/2, numPods/2),
    )
  }

  it ("should run LCF job for multiple namespaces and workspaces") {
    val sparkConf = localSparkConf()
    val filterConfig = ConfigFactory.parseString(
      s"""
         |filodb.labelchurnfinder.pk-filters.0._ns_ = "bulk_ns.*"
         |filodb.labelchurnfinder.pk-filters.0._ws_ = "b.*_ws"
         |""".stripMargin)
    val settings2 = new DownsamplerSettings(filterConfig.withFallback(jobConfig.withFallback(baseConf)))
    val lcf = new LabelChurnFinder(settings2)
    sparkConf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    sparkSession = SparkSession.builder()
      .appName("LabelChurnFinder")
      .config(sparkConf)
      .getOrCreate()
    val labelStats = lcf.computeLabelStats(lcf.explodeLabels(lcf.scanPartKeys(sparkSession)))
    val result = lcf.countsFromSketches(labelStats).collect()
    result.length shouldEqual 6
    val cards = result.map { row => (row.getAs[String](WsCol),
                                     row.getAs[String](LabelCol),
                                     row.getAs[Long](LabelCard1h),
                                     row.getAs[Long](LabelCard7d)) }.toSet
    cards shouldEqual Set(
      ("bulk_ws", "_ns_", 1, 1),
      ("bulk_ws", "_ws_", 1, 1),
      ("bulk_ws", "instance", numInstances/2, numInstances/2),
      ("bulk_ws", "container", 10207, 10207),
      ("bulk_ws", "_metric_", 1, 1),
      ("bulk_ws", "pod", numPods/2, numPods/2),
    )
  }

  it ("should scan one PartKeyRow per time series with all labels and start and end times") {
    val filterConfig = ConfigFactory.parseString(
      s"""
         |filodb.labelchurnfinder.pk-filters.0._ns_ = "bulk_ns.*"
         |filodb.labelchurnfinder.pk-filters.0._ws_ = "b.*_ws"
         |""".stripMargin)
    val settings2 = new DownsamplerSettings(filterConfig.withFallback(jobConfig.withFallback(baseConf)))
    val lcf = new LabelChurnFinder(settings2)
    sparkSession = SparkSession.builder()
      .appName("LabelChurnFinder")
      .config(localSparkConf().set("spark.serializer", "org.apache.spark.serializer.KryoSerializer"))
      .getOrCreate()

    val rows = lcf.scanPartKeys(sparkSession).collect()
    rows.length shouldEqual numContainers + 1
    val byContainer = rows.map(r => r.labels("container") -> r).toMap

    // series with an even index are still ingesting, so their end time is Long.MaxValue
    val active = byContainer("container4")
    active.ws shouldEqual "bulk_ws"
    active.ns shouldEqual "bulk_ns0"
    active.metric shouldEqual "bulkmetric"
    active.labels shouldEqual Map("_ws_" -> "bulk_ws", "_ns_" -> "bulk_ns0", "_metric_" -> "bulkmetric",
      "pod" -> "pod4", "instance" -> "instance4", "container" -> "container4")
    active.startTime shouldEqual now + 4
    active.endTime shouldEqual Long.MaxValue

    // series with an odd index have stopped ingesting
    val ended = byContainer("container5")
    ended.ns shouldEqual "bulk_ns1"
    ended.startTime shouldEqual now + 5
    ended.endTime shouldEqual now + 5 + 500
  }

  it ("should run LCF job for different time range") {
    val sparkConf = localSparkConf()
    val filterConfig = ConfigFactory.parseString(
      s"""
         |filodb.labelchurnfinder.pk-filters.0._ns_ = "bulk_ns.*"
         |filodb.labelchurnfinder.pk-filters.0._ws_ = "b.*_ws"
         |filodb.labelchurnfinder.since-time = "${Instant.ofEpochMilli(now + 5000).toString}"
         |""".stripMargin)
    val settings2 = new DownsamplerSettings(filterConfig.withFallback(jobConfig.withFallback(baseConf)))
    val lcf = new LabelChurnFinder(settings2)
    sparkConf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    sparkSession = SparkSession.builder()
      .appName("LabelChurnFinder")
      .config(sparkConf)
      .getOrCreate()
    val labelStats = lcf.computeLabelStats(lcf.explodeLabels(lcf.scanPartKeys(sparkSession)))
    val result = lcf.countsFromSketches(labelStats).collect()
    result.length shouldEqual 6
    val cards = result.map { row => (row.getAs[String](WsCol),
                                     row.getAs[String](LabelCol),
                                     row.getAs[Long](LabelCard1h),
                                     row.getAs[Long](LabelCard7d)) }.toSet
    cards shouldEqual Set(
      ("bulk_ws", "_ns_", 1, 1),
      ("bulk_ws", "_ws_", 1, 1),
      ("bulk_ws", "instance", numInstances/2, numInstances/2),
      ("bulk_ws", "container", 10207, 10207),
      ("bulk_ws", "_metric_", 1, 1),
      ("bulk_ws", "pod", numPods/2, numPods/2)
    )
  }

  it ("should call publishLabelStats when actionOnLabelStats is invoked") {
    val sparkConf = localSparkConf()
    sparkConf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    sparkSession = SparkSession.builder()
      .appName("LabelChurnFinder")
      .config(sparkConf)
      .getOrCreate()

    val mockProducer = mock[LabelStatsKafkaProducer]
    val lcf = new LabelChurnFinder(settings)

    // Create valid HLL sketch bytes for the test
    import org.apache.datasketches.hll.{HllSketch, TgtHllType}
    val sketch1h = new HllSketch(12, TgtHllType.HLL_4)
    sketch1h.update("value1")
    val sketch3d = new HllSketch(12, TgtHllType.HLL_4)
    sketch3d.update("value1")
    sketch3d.update("value2")
    val sketch7d = new HllSketch(12, TgtHllType.HLL_4)
    sketch7d.update("value1")
    sketch7d.update("value2")
    sketch7d.update("value3")

    // Create a test DataFrame with valid HLL sketches
    val spark = sparkSession
    import spark.implicits._
    val testDf = Seq(
      ("ws1", "All", "pod", 100L, 200L, 300L,
        sketch1h.toCompactByteArray, sketch3d.toCompactByteArray, sketch7d.toCompactByteArray)
    ).toDF(WsCol, NsGroupCol, LabelCol, Ats1hWithLabelCol, Ats3dWithLabelCol, Ats7dWithLabelCol,
      LabelSketch1hCol, LabelSketch3dCol, LabelSketch7dCol)

    // Call actionOnLabelStats
    lcf.actionOnLabelStats(testDf, Some(mockProducer))

    // Verify publishLabelStats was called once
    verify(mockProducer, times(1)).publishLabelStats(any[DataFrame])
  }

}
