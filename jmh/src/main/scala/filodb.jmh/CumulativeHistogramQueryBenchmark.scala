package filodb.jmh

import java.util.concurrent.TimeUnit

import scala.concurrent.{Await, Future}
import scala.concurrent.duration._

import akka.actor.ActorSystem
import ch.qos.logback.classic.{Level, Logger}
import com.typesafe.config.{ConfigFactory, ConfigValueFactory}
import com.typesafe.scalalogging.StrictLogging
import monix.eval.Task
import monix.reactive.Observable
import org.openjdk.jmh.annotations._

import filodb.coordinator.queryplanner.SingleClusterPlanner
import filodb.core.SpreadChange
import filodb.core.binaryrecord2.RecordContainer
import filodb.core.memstore.{SomeData, TimeSeriesMemStore}
import filodb.core.metadata.Schemas
import filodb.core.query.{QueryConfig, QueryContext}
import filodb.core.store.StoreConfig
import filodb.prometheus.ast.TimeStepParams
import filodb.prometheus.parse.Parser
import filodb.query.{QueryError => QError, QueryResult => QueryResult2}
import filodb.timeseries.TestTimeseriesProducer

//scalastyle:off regex
/**
 * A macrobenchmark (IT-test level) for range queries over cumulative (counter) histograms, in-memory only (no
 * on-demand paging). No ingestion occurs while the queries run, to allow for query-focused CPU and memory allocation
 * analysis.
 * Ingests OTel cumulative histograms with explicit (classic) buckets, including periodic counter resets, and runs
 * rate over raw data, computed by the chunked histogram rate function, including counter correction across chunks.
 * The rate is aggregated with sum and histogram_quantile, so results stay small and serialization doesn't dominate.
 */
@State(Scope.Thread)
class CumulativeHistogramQueryBenchmark extends StrictLogging {
  org.slf4j.LoggerFactory.getLogger("filodb").asInstanceOf[Logger].setLevel(Level.WARN)

  import filodb.coordinator._
  import client.Client.{actorAsk, asyncAsk}
  import client.QueryCommands._
  import NodeClusterActor._

  val startTime = System.currentTimeMillis - (3600*1000)
  val queryIntervalMin = 55  // # minutes between start and stop

  val system = ActorSystem("test", ConfigFactory.load("filodb-defaults.conf")
    .withValue("filodb.memstore.ingestion-buffer-mem-size", ConfigValueFactory.fromAnyRef("300MB")))

  private val cluster = FilodbCluster(system)
  cluster.join()

  private val coordinator = cluster.coordinatorActor
  private val clusterActor = cluster.clusterSingleton(ClusterRole.Server, None)

  // Set up Prometheus dataset in cluster, initialize in metastore
  private val dataset = TestTimeseriesProducer.dataset
  private val shardMapper = new ShardMapper(numShards)
  (0 until numShards).foreach { s =>
    shardMapper.updateFromEvent(IngestionStarted(dataset.ref, s, coordinator))
  }

  Await.result(cluster.metaStore.initialize(), 3.seconds)

  val storeConf = StoreConfig(ConfigFactory.parseString("""
                                                          | flush-interval = 1h
                                                          | shard-mem-size = 96MB
                                                          | groups-per-shard = 4
                                                          | demand-paging-enabled = false
                  """.stripMargin))
  val command = SetupDataset(dataset, DatasetResourceSpec(numShards, 1), noOpSource, storeConf, overrideSchema = false)
  actorAsk(clusterActor, command) { case DatasetVerified => println(s"dataset setup") }
  coordinator ! command

  val queryConfig = QueryConfig(cluster.settings.allConfig.getConfig("filodb.query"))

  import monix.execution.Scheduler.Implicits.global

  final val numShards = 8
  final val numSamplesPerTs = 720   // 2 hours * 3600 / 10 sec interval
  final val numSeries = 1000
  final val numQueries = 50
  final val numBuckets = 20         // typical for classic (explicit bucket) histograms
  final val counterResetIntervalSamples = 180  // every 30 minutes for each series, staggered across series
  val spread = 3

  /** Polls `cond` every 100ms until it holds, failing with `what` if `timeout` elapses first. */
  private def awaitCondition(what: String, timeout: FiniteDuration)(cond: => Boolean): Unit = {
    val deadline = timeout.fromNow
    while (!cond) {
      if (deadline.isOverdue()) throw new IllegalStateException(s"Timed out after $timeout waiting for $what")
      Thread sleep 100
    }
  }

  // SetupDataset is processed asynchronously by the coordinator's IngestionActor, which creates the memstore
  // shards.  Wait until all of them exist before starting ingestion instead of guessing with a fixed sleep.
  awaitCondition(s"$numShards shards to be set up", 60.seconds) {
    cluster.memStore.activeShards(dataset.ref).size == numShards
  }

  // Manually pump in data ourselves so we know when it's done.
  val (producingFut, containerStream) = TestTimeseriesProducer.metricsToContainerStream(startTime, numShards, numSeries,
    numMetricNames = 1, numSamplesPerTs * numSeries, dataset, shardMapper, spread,
    publishIntervalSec = 10, numBuckets = numBuckets, histSchema = Some(Schemas.otelCumulativeHistogram),
    counterResetIntervalSamples = counterResetIntervalSamples)
  val endTime = startTime + (numSamplesPerTs * 10000)
  val ingestTask = containerStream.groupBy(_._1)
    // Asynchronously subcribe and ingest each shard
    .mapParallelUnordered(numShards) { groupedStream =>
      val shard = groupedStream.key
      println(s"Starting ingest cumulative histograms on shard $shard from timestamp $startTime to $endTime")
      val shardStream = groupedStream.zipWithIndex.flatMap { case ((_, bytes), idx) =>
        val data = bytes.map { array => SomeData(RecordContainer(array), idx) }
        Observable.fromIterable(data)
      }
      Task.fromFuture(cluster.memStore.startIngestion(dataset.ref, shard, shardStream, global))
    }.countL.runToFuture
  Await.result(producingFut, 90.seconds)
  // The container stream never completes (the gateway sharding queues stay open), so ingestTask can't be awaited.
  // Instead wait until the memstore has ingested every generated sample.
  val expectedRows = numSamplesPerTs.toLong * numSeries
  awaitCondition(s"$expectedRows rows to be ingested", 120.seconds) {
    cluster.memStore.numRowsIngested(dataset.ref) >= expectedRows
  }
  cluster.memStore.asInstanceOf[TimeSeriesMemStore].refreshIndexForTesting(dataset.ref) // commit lucene index
  println(s"Ingestion ended")

  // Stuff for directly executing queries ourselves
  val engine = new SingleClusterPlanner(dataset, Schemas(dataset.schema), shardMapper, 0,
    queryConfig, "raw")

  /**
   * ## ========  Queries ===========
   * They are designed to match all the time series (common case) under a particular metric and job
   */
  val selector = """http_request_latency{_ws_="demo", _ns_="App-0"}"""
  val histQuantileRateQuery = s"""histogram_quantile(0.9, sum(rate($selector[5m])))"""

  val queryStartTime = startTime/1000 + (5 * 60)  // 5 minutes from start until 60 minutes from start
  val queryStep = 120        // # of seconds between each query sample "step"
  val queryEndTime = queryStartTime + queryIntervalMin*60
  val qParams = TimeStepParams(queryStartTime, queryStep, queryEndTime)

  private def toQueryCommand(query: String) = LogicalPlan2Query(dataset.ref,
    Parser.queryRangeToLogicalPlan(query, qParams),
    QueryContext(Some(new StaticSpreadProvider(SpreadChange(0, spread))), 20000))

  val histQuantileRateCmd = toQueryCommand(histQuantileRateQuery)

  println(s"Querying data from $queryStartTime to $queryEndTime")

  // Check once that the query computes real values, so that the benchmark measures the intended work
  Await.result(asyncAsk(coordinator, histQuantileRateCmd), 60.seconds) match {
    case q: QueryResult2 =>
      val values = q.result.flatMap(_.rows().map(_.getDouble(1)).toList)
      val numValid = values.count(v => !v.isNaN)
      println(s"Check query: ${q.result.size} series, $numValid of ${values.size} values are not NaN")
      if (numValid == 0) throw new IllegalStateException("Query returned no values")
    case e: QError       => throw new IllegalStateException(s"Query failed: $e", e.t)
    case other           => throw new IllegalStateException(s"Unexpected query response: $other")
  }

  var queriesSucceeded = 0
  var queriesFailed = 0
  var queryZeroResults = 0

  @TearDown
  def shutdownFiloActors(): Unit = {
    cluster.shutdown()
    println(s"Succeeded: $queriesSucceeded   Failed: $queriesFailed Zero Results: $queryZeroResults")
    if (queriesFailed > 0) throw new RuntimeException(s"Queries failed: $queriesFailed")
    if (queryZeroResults > 0) throw new RuntimeException(s"Queries with zero results: $queryZeroResults")
  }

  private def runQueries(qCmd: LogicalPlan2Query): Unit = {
    val futures = (0 until numQueries).map { n =>
      val time = System.currentTimeMillis
      val f = asyncAsk(coordinator, qCmd.copy(qContext = qCmd.qContext.copy(queryId = n.toString, submitTime = time)))
      f.foreach {
        case q: QueryResult2 => if (q.result.nonEmpty) queriesSucceeded += 1 else queryZeroResults += 1
        case e: QError       => queriesFailed += 1
      }
      f
    }
    Await.result(Future.sequence(futures), 60.seconds)
  }

  @Benchmark
  @BenchmarkMode(Array(Mode.Throughput))
  @OutputTimeUnit(TimeUnit.SECONDS)
  @OperationsPerInvocation(numQueries)
  def histQuantileRateQueries(): Unit = runQueries(histQuantileRateCmd)
}
