package filodb.coordinator.queryplanner

import scala.concurrent.Future
import scala.concurrent.duration._

import com.softwaremill.sttp.{Response, StatusCodes, SttpBackend}
import com.softwaremill.sttp.testing.SttpBackendStub
import com.typesafe.config.ConfigFactory
import monix.execution.Scheduler.Implicits.global
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}

import filodb.core.MetricsTestData
import filodb.core.binaryrecord2.BinaryRecordRowReader
import filodb.core.memstore.{FixedMaxPartitionsEvictionPolicy, TimeSeriesMemStore}
import filodb.core.query._
import filodb.core.store.{InMemoryMetaStore, NullColumnStore}
import filodb.prometheus.ast.TimeStepParams
import filodb.prometheus.parse.Parser
import filodb.query._
import filodb.query.exec._
import filodb.query.exec.RemoteHttpClient.configBuilder

/**
 * Runs a multi-partition label names query end to end: the planner builds the plan, one local child and
 * two remote children answer (the remote ones through a stubbed HTTP backend), and the plan merges them.
 * The partitions hold DIFFERENT label names, as in production. The result must be the union of all
 * partitions, whichever partition answers first.
 */
class MultiPartitionLabelNamesMergeSpec extends AnyFunSpec with Matchers with ScalaFutures {

  implicit val defaultPatience: PatienceConfig =
    PatienceConfig(timeout = Span(30, Seconds), interval = Span(250, Millis))

  private val dataset = MetricsTestData.timeseriesDataset
  private val config = ConfigFactory.load("application_test.conf")
    .getConfig("filodb.query").withFallback(
      ConfigFactory.parseString("routing {\n  remote {\n    http {\n      timeout = 10000\n    }\n  }\n}")).resolve()
  private val queryConfig = QueryConfig(config)
    .copy(plannerSelector = Some("plannerSelector"), routingConfig = RoutingConfig(supportRemoteRawExport = true))
  private val querySession = QuerySession(QueryContext(), queryConfig)
  private val memStore = new TimeSeriesMemStore(
    ConfigFactory.load("application_test.conf").getConfig("filodb"),
    new NullColumnStore, new NullColumnStore, new InMemoryMetaStore(), Some(new FixedMaxPartitionsEvictionPolicy(20)))

  private val startSeconds = 1000
  private val endSeconds = 10000
  private val step = 100
  private val promQl = """{job="app",__name__="test"}"""

  /** Label names held by each remote partition. The host name of the endpoint selects the stub answer. */
  private def stubBackend(remoteLabels: Map[String, Seq[String]]): SttpBackend[Future, Nothing] = {
    var backend = SttpBackendStub.asynchronousFuture
    remoteLabels.foreach { case (host, labels) =>
      backend = backend
        .whenRequestMatches(_.uri.host == host)
        .thenRespondWrapped(Future {
          Response(Right(Right(MetadataSuccessResponse(labels.map(LabelSampl(_)), "success", None, None))),
                   StatusCodes.Ok, "", Nil, Nil)
        })
    }
    backend
  }

  private def partitions(timeRange: TimeRange): List[PartitionAssignment] =
    List(PartitionAssignment("local", "http://local.test:7000", timeRange, workUnit = "wu"),
         PartitionAssignment("p1", "http://p1.test:7000", timeRange, workUnit = "wu"),
         PartitionAssignment("p2", "http://p2.test:7000", timeRange, workUnit = "wu"))

  private val provider = new PartitionLocationProvider {
    override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] =
      partitions(timeRange)
    override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter],
                                       timeRange: TimeRange): List[PartitionAssignment] = partitions(timeRange)
  }

  /** Plans and runs the label names query. Returns the label names of the merged result. */
  private def runQuery(localLabels: Seq[String], localDelay: FiniteDuration,
                       remoteLabels: Map[String, Seq[String]]): Set[String] = {
    implicit val backend: SttpBackend[Future, Nothing] = stubBackend(remoteLabels)
    val localPlanner = new QueryPlanner {
      override def materialize(logicalPlan: LogicalPlan, qContext: QueryContext): ExecPlan =
        FixedLabelNamesExec(qContext, InProcessPlanDispatcher(queryConfig), localLabels, localDelay)
    }
    val planner = new MultiPartitionPlanner(provider, localPlanner, "local", dataset, queryConfig, false,
      RemoteHttpClient(configBuilder().build(), backend))
    val lp = Parser.labelNamesQueryToLogicalPlan(promQl, TimeStepParams(startSeconds, step, endSeconds))
    val params = PromQlQueryParams(promQl, startSeconds, step, endSeconds, Some("/api/v1/labels"))
    val qContext = QueryContext(origQueryParams = params, plannerParams = PlannerParams(processMultiPartition = true))
    val plan = planner.materialize(lp, qContext)

    plan.isInstanceOf[LabelNamesDistConcatExec] shouldEqual true
    plan.children.size shouldEqual 3

    val resp = plan.execute(memStore, querySession).runToFuture.futureValue
    (resp: @unchecked) match {
      case QueryResult(_, _, rvs, _, _, _, _) =>
        rvs.flatMap { rv =>
          rv.rows().map { row =>
            val br = row.asInstanceOf[BinaryRecordRowReader]
            br.schema.colValues(br.recordBase, br.recordOffset, br.schema.colNames).head
          }.toList
        }.toSet
    }
  }

  private val remote = Map("p1.test" -> Seq("c", "d", "e"), "p2.test" -> Seq("f"))

  it("should return the union of the label names of all partitions, local partition answers first") {
    runQuery(Seq("a", "b"), 0.millis, remote) shouldEqual Set("a", "b", "c", "d", "e", "f")
  }

  it("should return the union of the label names of all partitions, local partition answers last") {
    runQuery(Seq("a", "b"), 1.second, remote) shouldEqual Set("a", "b", "c", "d", "e", "f")
  }

  it("should return the union when a partition has no label names") {
    runQuery(Seq.empty, 0.millis, remote) shouldEqual Set("c", "d", "e", "f")
    runQuery(Seq("a", "b"), 0.millis, Map("p1.test" -> Seq.empty[String], "p2.test" -> Seq("f"))) shouldEqual
      Set("a", "b", "f")
  }

  it("should not repeat a label name that several partitions share") {
    val result = runQuery(Seq("_ws_", "_ns_", "a"), 0.millis,
      Map("p1.test" -> Seq("_ws_", "_ns_", "c"), "p2.test" -> Seq("_ws_", "f")))
    result shouldEqual Set("_ws_", "_ns_", "a", "c", "f")
  }
}
