package filodb.timeseries

import java.net.URLEncoder
import java.nio.charset.StandardCharsets

import scala.collection.mutable
import scala.concurrent.Future
import scala.concurrent.duration._
import scala.util.Random

import com.typesafe.config.Config
import com.typesafe.scalalogging.StrictLogging
import monix.reactive.Observable

import filodb.coordinator.ShardMapper
import filodb.core.GlobalConfig
import filodb.core.metadata.{Dataset, Schema, Schemas}
import filodb.core.metadata.Schemas.gauge
import filodb.gateway.GatewayServer
import filodb.gateway.conversion.{DeltaCounterRecord, InputRecord, MetricTagInputRecord, PrometheusCounterRecord,
                                  PrometheusGaugeRecord}
import filodb.memory.format.{vectors => bv, ZeroCopyUTF8String => ZCUTF8}

/**
  * Utilities to produce time series data into local Kafka for development testing.
  * Please see GatewayServer for the app to run, or README for docs.
  */
object TestTimeseriesProducer extends StrictLogging {
  val dataset = Dataset("prometheus", Schemas.promCounter)

  val oneBitMask = 0x1
  val twoBitMask = 0x3
  val rand = Random
  // start from a random day in the last 5 years

  import scala.concurrent.ExecutionContext.Implicits.global

  /**
    * Produce metrics
    * @param conf the sourceConfig
    * @param numSamples number of samples to produce
    * @param numTimeSeries number of time series partitions to produce
    * @param startMinutesAgo the samples will carry a timestamp starting from these many minutes ago
    * @return
    */
  def produceMetrics(sourceConfig: Config, numMetrics: Int, numSamples: Int,
                     numTimeSeries: Int, startMinutesAgo: Long, publishIntervalSec: Int): Future[Unit] = {
    val startTime = System.currentTimeMillis() - startMinutesAgo.minutes.toMillis
    val numShards = sourceConfig.getInt("num-shards")
    val shardMapper = new ShardMapper(numShards)
    val spread = if (numShards >= 2) { (Math.log10(numShards / 2) / Math.log10(2.0)).toInt } else { 0 }
    val topicName = sourceConfig.getString("sourceconfig.filo-topic-name")

    val (producingFut, containerStream) = metricsToContainerStream(startTime, numShards, numTimeSeries,
                           numMetrics, numSamples, dataset, shardMapper, spread, publishIntervalSec)
    GatewayServer.setupKafkaProducer(sourceConfig, containerStream)

    logger.info(s"Started producing $numSamples messages into topic $topicName with timestamps " +
      s"from about ${(System.currentTimeMillis() - startTime) / 1000 / 60} minutes ago")

    producingFut
  }

  //scalastyle:off method.length parameter.number
  def logQueryHelp(dataset: String, numMetrics: Int, numSamples: Int, numTimeSeries: Int, startTimeMs: Long,
                   genHist: Boolean, genDeltaHist: Boolean, genGauge: Boolean,
                   genPromCounter: Boolean,
                   genOtelCumulativeHistData: Boolean,
                   genOtelDeltaHistData: Boolean, genOtelExpDeltaHistData: Boolean,
                   publishIntervalSec: Int, nameSpace: String, workSpace: String): Unit = {
    val startQuery = startTimeMs / 1000
    val endQuery = startQuery + (numSamples / numMetrics / numTimeSeries) * publishIntervalSec
    logger.info(s"Finished producing $numSamples records for ${(endQuery-startQuery).toDouble/60} minutes")

    val metricName = if (genGauge) "heap_usage0"
                      else if (genHist || genOtelCumulativeHistData) "http_request_latency"
                      else if (genDeltaHist || genOtelDeltaHistData || genOtelExpDeltaHistData)
                        "http_request_latency_delta"
                      else if (genPromCounter) "heap_usage_counter"
                      else "heap_usage_delta0"

    val promQL = s"""$metricName{_ns_="$nameSpace",_ws_="$workSpace"}"""

    val cliQuery =
      s"""./filo-cli '-Dakka.remote.netty.tcp.hostname=127.0.0.1' --host 127.0.0.1 --dataset $dataset """ +
        s"""--promql '$promQL' --start $startQuery --end $endQuery --limit 15"""
    logger.info(s"CLI Query : \n$cliQuery")

    val encodedPromQL = URLEncoder.encode(promQL, StandardCharsets.UTF_8.toString)
    val httpQuery = s"http://localhost:8080/promql/$dataset/api/v1/query_range?" +
        s"query=$encodedPromQL&start=$startQuery&end=$endQuery&step=15"
    logger.info(s"HTTP Query : \n$httpQuery")
  }

  //scalastyle:off parameter.number
  def metricsToContainerStream(startTimeMs: Long,
                               numShards: Int,
                               numTimeSeries: Int,
                               numMetricNames: Int,
                               numSamples: Int,
                               dataset: Dataset,
                               shardMapper: ShardMapper,
                               spread: Int,
                               publishIntervalSec: Int,
                               expHist: Boolean = false,
                               numBuckets: Int = 20,
                               histSchema: Option[Schema] = None,
                               counterResetIntervalSamples: Int = 0)
                               : (Future[Unit], Observable[(Int, Seq[Array[Byte]])]) = {
    val (shardQueues, containerStream) = GatewayServer.shardingPipeline(GlobalConfig.systemConfig, numShards, dataset)

    // expHist is a shortcut for histSchema = Some(otelExpDeltaHistogram)
    val histSchemaToGenerate = histSchema.orElse(if (expHist) Some(Schemas.otelExpDeltaHistogram) else None)
    val producingFut = Future {
      val data = histSchemaToGenerate match {
        case Some(schema) => genHistogramData(startTimeMs, numTimeSeries, schema, numBuckets = numBuckets,
                                              counterResetIntervalSamples = counterResetIntervalSamples)
        case None         => timeSeriesData(startTimeMs, numTimeSeries, numMetricNames, publishIntervalSec, gauge)
      }
      data.take(numSamples)
        .foreach { rec =>
          val shard = shardMapper.ingestionShard(rec.shardKeyHash, rec.partitionKeyHash, spread)
          while (!shardQueues(shard).offer(rec)) {  Thread sleep 50 }
        }
    }
    (producingFut, containerStream)
  }

  /**
    * Generate Prometheus-schema time series data.
    *
    * @param startTime    Start time stamp
    * @param numTimeSeries number of instances or time series
    * @return stream of a 2-tuple (kafkaParitionId , sampleData)
    */
  def timeSeriesData(startTime: Long,
                     numTimeSeries: Int,
                     numMetricNames: Int,
                     publishIntervalSec: Int,
                     schema: Schema,
                     namespace: String = "App-0",
                     workspace: String = "demo",
                     metricNameOverride: Option[String] = None): LazyList[InputRecord] = {
    // TODO For now, generating a (sinusoidal + gaussian) time series. Other generators more
    // closer to real world data can be added later.
    val metricName = metricNameOverride.getOrElse("heap_usage")
    LazyList.from(0).flatMap { n =>
      val instance = n % numTimeSeries
      val dc = instance & oneBitMask
      val partition = (instance >> 1) & twoBitMask
      val app = 0 // (instance >> 3) & twoBitMask // commented to get high-cardinality in one app
      val host = (instance >> 4) & twoBitMask
      val timestamp = startTime + (n.toLong / numTimeSeries) * publishIntervalSec * 1000
      val value = 15 + Math.sin(n + 1) + rand.nextGaussian()

      val tags = Map("dc"         -> s"DC$dc",
                     "_ws_" -> workspace,
                     "_ns_" -> namespace,
                     "partition"  -> s"partition-$partition",
                     "partitionAl"-> s"partition-$partition",
                     "longTag"    -> "AlonglonglonglonglonglonglonglonglonglonglonglonglonglongTag",
                     "host"       -> s"H$host",
                     "hostAlias"  -> s"H$host",
                     "instance"   -> s"Instance-$instance")

      (0 until numMetricNames).map { i =>
        if (schema == Schemas.deltaCounter)
          DeltaCounterRecord(tags, metricName + "_delta" + i, timestamp, value)
        else
          PrometheusGaugeRecord(tags, metricName + i, timestamp, value)
      }
    }
  }

  def timeSeriesCounterData(startTime: Long,
                     numTimeSeries: Int,
                     numMetricNames: Int,
                     publishIntervalSec: Int,
                     namespace: String = "App-0",
                     workspace: String = "demo",
                     metricNameOverride: Option[String] = None): LazyList[InputRecord] = {
    // TODO For now, generating a (sinusoidal + gaussian) time series. Other generators more
    // closer to real world data can be added later.
    val metricName = metricNameOverride.getOrElse("heap_usage_counter")
    val valMap: mutable.HashMap[Map[String, String], Double] = mutable.HashMap.empty[Map[String, String], Double]
    LazyList.from(0).flatMap { n =>
      val instance = n % numTimeSeries
      val dc = instance & oneBitMask
      val partition = (instance >> 1) & twoBitMask
      val app = 0 // (instance >> 3) & twoBitMask // commented to get high-cardinality in one app
      val host = (instance >> 4) & twoBitMask
      val timestamp = startTime + (n.toLong / numTimeSeries) * publishIntervalSec * 1000

      val tags = Map("dc" -> s"DC$dc",
        "_ws_" -> workspace,
        "_ns_" -> namespace,
        "partition" -> s"partition-$partition",
        "partitionAl" -> s"partition-$partition",
        "longTag" -> "AlonglonglonglonglonglonglonglonglonglonglonglonglonglongTag",
        "host" -> s"H$host",
        "hostAlias" -> s"H$host",
        "instance" -> s"Instance-$instance")
      var value: Double = valMap.getOrElse(tags, 0)
      value += (15 + Math.sin(n + 1) + rand.nextGaussian())
      valMap(tags) = value
      (0 until numMetricNames).map { i =>
        PrometheusCounterRecord(tags, metricName + i, timestamp, value)
      }
    }
  }

  import ZCUTF8._

  val dcUTF8 = "dc".utf8
  val wsUTF8 = "_ws_".utf8
  val nsUTF8 = "_ns_".utf8
  val partUTF8 = "partition".utf8
  val hostUTF8 = "host".utf8
  val instUTF8 = "instance".utf8

  /**
   * Generate a stream of random Histogram data, with the metric name "http_request_latency"
   * Schema:  (timestamp:ts, sum:long, count:long, h:hist) for data, plus (metric:string, tags:map)
   * The dataset must match the above schema
   * Note: the set of "instance" tags is unique for each invocation of genHistogramData.  This helps increase
   * the cardinality of time series for testing purposes.
   *
   * Cumulative schemas (prom-histogram, otel-cumulative-histogram) are generated by genCumulativeHistogramData,
   * see there for the parameters only it uses.
   */
  def genHistogramData(startTime: Long, numTimeSeries: Int = 16, histSchema: Schema,
                       numBuckets : Int = 20, metricNameOverride: Option[String] = None,
                       namespace: String = "App-0", workspace: String = "demo",
                       counterResetIntervalSamples: Int = 0,
                       seed: Long = 42L): LazyList[InputRecord] = {

    if (Schemas.promHistogram == histSchema || Schemas.otelCumulativeHistogram == histSchema) {
      genCumulativeHistogramData(startTime, numTimeSeries, histSchema, numBuckets, metricNameOverride,
                                 namespace, workspace, counterResetIntervalSamples, seed)
    } else {
      genDeltaHistogramData(startTime, numTimeSeries, histSchema, numBuckets, metricNameOverride,
                            namespace, workspace)
    }
  }

  // Delta schemas: all series share the buckets of the current timestamp, which are reset for every timestamp
  private def genDeltaHistogramData(startTime: Long, numTimeSeries: Int, histSchema: Schema,
                                    numBuckets : Int, metricNameOverride: Option[String],
                                    namespace: String, workspace: String): LazyList[InputRecord] = {
    val metric = metricNameOverride.getOrElse("http_request_latency") + "_delta"
    val histBucketScheme = if (Schemas.otelExpDeltaHistogram == histSchema)
                                bv.Base2ExpHistogramBuckets(3, -numBuckets/2, numBuckets)
                           else customBucketScheme(numBuckets)
    var buckets = new Array[Long](histBucketScheme.numBuckets)

    def updateBuckets(bucketNo: Int): Unit = {
      for { b <- bucketNo until histBucketScheme.numBuckets } {
        buckets(b) += 1
      }
    }

    val instanceBase = System.currentTimeMillis
    var prevTimestamp = startTime
    LazyList.from(0).map { n =>
      val instance = n % numTimeSeries + instanceBase
      val timestamp = startTime + (n.toLong / numTimeSeries) * 10000 // generate 1 sample every 10s for each instance
      // reset buckets for every timestamp
      if (prevTimestamp != timestamp) {
        prevTimestamp = timestamp
        buckets = new Array[Long](histBucketScheme.numBuckets)
      }
      updateBuckets(n % histBucketScheme.numBuckets)
      val hist = bv.LongHistogram(histBucketScheme, buckets.map(x => x))
      // Doing a plus one since we do not want only count or only sum to equal zero, which makes it invalid data.
      val count = util.Random.nextInt(99).toDouble + 1
      val sum = buckets.sum.toDouble + 1
      val tags = histTags(instance, namespace, workspace)

      if (histSchema == Schemas.otelDeltaHistogram || Schemas.otelExpDeltaHistogram == histSchema) {
        val minVal = buckets.min.toDouble
        val maxVal = buckets.max.toDouble
        new MetricTagInputRecord(Seq(timestamp, sum, count, hist, minVal, maxVal), metric, tags, histSchema)
      }
      else {
        new MetricTagInputRecord(Seq(timestamp, sum, count, hist), metric, tags, histSchema)
      }
    }
  }

  // Custom buckets 2, 6, 18, ... (2 * 3^i) with +Inf as the last bucket
  private def customBucketScheme(numBuckets: Int): bv.CustomBuckets = {
    val finiteBuckets = (0 until numBuckets-1).map { i => 2.0 * Math.pow(3.0, i) }.toArray
    bv.CustomBuckets(finiteBuckets :+ Double.PositiveInfinity)
  }

  private def histTags(instance: Long, namespace: String, workspace: String): Map[ZCUTF8, ZCUTF8] = {
    val dc = instance & oneBitMask
    val partition = (instance >> 1) & twoBitMask
    val host = (instance >> 4) & twoBitMask
    Map(dcUTF8   -> s"DC$dc".utf8,
        wsUTF8   -> workspace.utf8,
        nsUTF8   -> namespace.utf8,
        partUTF8 -> s"partition-$partition".utf8,
        hostUTF8 -> s"H$host".utf8,
        instUTF8 -> s"Instance-$instance".utf8)
  }

  /**
   * Generates cumulative (counter) histograms with the metric name "http_request_latency", for the prom-histogram
   * and otel-cumulative-histogram schemas, one sample every 10s for each series. Each series keeps its own state:
   * - every sample adds 1 to 20 observations, with latency values spread over the finite buckets and skewed
   *   towards the lower ones, plus a few in the +Inf bucket
   * - bucket values are cumulative over buckets (le) and over time; count is the +Inf bucket, i.e. the number of
   *   observations, and sum is the sum of the observed values
   * - for otel-cumulative-histogram, min and max are the smallest and largest values observed since the last reset
   * @param counterResetIntervalSamples if > 0, each series resets all its counters every this many samples, like
   *                                    a process restart. Resets are staggered across series.
   * @param seed seed of the random generator, so that the same parameters generate the same values
   */
  def genCumulativeHistogramData(startTime: Long, numTimeSeries: Int, histSchema: Schema,
                                 numBuckets: Int = 20, metricNameOverride: Option[String] = None,
                                 namespace: String = "App-0", workspace: String = "demo",
                                 counterResetIntervalSamples: Int = 0,
                                 seed: Long = 42L): LazyList[InputRecord] = {
    require(Schemas.promHistogram == histSchema || Schemas.otelCumulativeHistogram == histSchema,
            s"Not a cumulative histogram schema: ${histSchema.name}")
    require(numBuckets >= 2, "Need at least one finite bucket and the +Inf bucket")
    val metric = metricNameOverride.getOrElse("http_request_latency")
    val scheme = customBucketScheme(numBuckets)
    val withMinMax = Schemas.otelCumulativeHistogram == histSchema
    val rnd = new Random(seed)

    // Per series state
    val buckets = Array.fill(numTimeSeries)(new Array[Long](numBuckets))
    val sums = new Array[Double](numTimeSeries)
    val mins = Array.fill(numTimeSeries)(Double.NaN)
    val maxs = Array.fill(numTimeSeries)(Double.NaN)
    // Observations of the current sample per bucket (not cumulative over buckets)
    val newObservations = new Array[Long](numBuckets)

    // Picks a bucket for one observation: mostly the lower finite buckets, sometimes +Inf
    def pickBucket(): Int =
      if (rnd.nextInt(100) == 0) numBuckets - 1
      else Math.min(numBuckets - 2, (Math.abs(rnd.nextGaussian()) * (numBuckets - 1) / 3).toInt)

    def observedValue(bucket: Int): Double = {
      val lower = if (bucket == 0) 0.0 else scheme.bucketTop(bucket - 1)
      val upper = if (bucket == numBuckets - 1) lower * 2 else scheme.bucketTop(bucket)
      lower + rnd.nextDouble() * (upper - lower)
    }

    val instanceBase = System.currentTimeMillis
    LazyList.from(0).map { n =>
      val series = n % numTimeSeries
      val sampleNo = n / numTimeSeries
      val timestamp = startTime + sampleNo.toLong * 10000

      if (counterResetIntervalSamples > 0 && sampleNo > 0 && (sampleNo + series) % counterResetIntervalSamples == 0) {
        java.util.Arrays.fill(buckets(series), 0L)
        sums(series) = 0
        mins(series) = Double.NaN
        maxs(series) = Double.NaN
      }

      java.util.Arrays.fill(newObservations, 0L)
      val numObservations = 1 + rnd.nextInt(20)
      (0 until numObservations).foreach { _ =>
        val bucket = pickBucket()
        val value = observedValue(bucket)
        newObservations(bucket) += 1
        sums(series) += value
        if (mins(series).isNaN || value < mins(series)) mins(series) = value
        if (maxs(series).isNaN || value > maxs(series)) maxs(series) = value
      }
      // Make the new observations cumulative over buckets, and add them to the series
      val seriesBuckets = buckets(series)
      var cumulative = 0L
      (0 until numBuckets).foreach { b =>
        cumulative += newObservations(b)
        seriesBuckets(b) += cumulative
      }

      val hist = bv.LongHistogram(scheme, seriesBuckets.clone())
      val count = seriesBuckets(numBuckets - 1).toDouble
      val tags = histTags(series + instanceBase, namespace, workspace)
      val values: Seq[Any] = if (withMinMax) Seq(timestamp, sums(series), count, hist, mins(series), maxs(series))
                             else Seq(timestamp, sums(series), count, hist)
      new MetricTagInputRecord(values, metric, tags, histSchema)
    }
  }
}
