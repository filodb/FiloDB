package filodb.query.exec

import scala.concurrent.duration._

import com.typesafe.config.ConfigFactory
import monix.eval.Task
import monix.execution.Scheduler
import monix.execution.Scheduler.Implicits.global
import monix.reactive.Observable
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}

import filodb.core.memstore.{FixedMaxPartitionsEvictionPolicy, TimeSeriesMemStore}
import filodb.core.query._
import filodb.core.store.{ChunkSource, InMemoryMetaStore, NullColumnStore}
import filodb.query._
import filodb.query.exec.LabelNamesTestUtil.labelNames

/**
 * Checks how LabelNamesDistConcatExec combines the answers of its children.
 * In a multi-partition query each child is one partition (MetadataRemoteExec), and the
 * partitions hold different label names. A correct result is the union of all children.
 */
class LabelNamesDistConcatSpec extends AnyFunSpec with Matchers with ScalaFutures {

  implicit val defaultPatience: PatienceConfig =
    PatienceConfig(timeout = Span(30, Seconds), interval = Span(250, Millis))

  private val config = ConfigFactory.load("application_test.conf").getConfig("filodb")
  private val queryConfig = QueryConfig(config.getConfig("query"))
  private val memStore = new TimeSeriesMemStore(
    config, new NullColumnStore, new NullColumnStore, new InMemoryMetaStore(),
    Some(new FixedMaxPartitionsEvictionPolicy(20)))

  // Every test runs with its own session, so a partial flag from one test does not leak into the next.
  private def newSession() = QuerySession(QueryContext(), queryConfig)

  private val dispatcher = new PlanDispatcher {
    override def isLocalCall: Boolean = true
    override def clusterName: String = "test"
    override def dispatch(plan: ExecPlanWithClientParams, source: ChunkSource)
                         (implicit sched: Scheduler): Task[QueryResponse] =
      plan.execPlan.execute(memStore, newSession().copy(
        preventRangeVectorSerialization = plan.clientParams.preventRangeVectorSerialization))(sched)
    override def dispatchStreaming(plan: ExecPlanWithClientParams, source: ChunkSource)
                                  (implicit sched: Scheduler): Observable[StreamQueryResponse] = ???
  }

  private def child(labels: Seq[String], delayMs: Long) =
    FixedLabelNamesExec(QueryContext(), dispatcher, labels, delayMs.millis)

  private def mapChild(numRows: Int, delayMs: Long) =
    MapFormatLabelsExec(QueryContext(), dispatcher, numRows, delayMs.millis)

  private def runPlan(children: Seq[ExecPlan], queryContext: QueryContext = QueryContext()): QueryResponse =
    LabelNamesDistConcatExec(queryContext, dispatcher, children)
      .execute(memStore, newSession()).runToFuture.futureValue

  /** Runs the merge and returns the label names. The test fails if the merge fails. */
  private def run(children: Seq[ExecPlan]): Seq[String] = (runPlan(children): @unchecked) match {
    case QueryResult(_, _, rvs, _, _, _, _) => labelNames(rvs)
    case QueryError(_, _, t)                => fail(t)
  }

  it("should return the union of the label names of all children, fastest child first") {
    val result = run(Seq(
      child(Seq("a", "b"), 0),
      child(Seq("c", "d", "e"), 300),
      child(Seq("f"), 600)))
    result.toSet shouldEqual Set("a", "b", "c", "d", "e", "f")
  }

  it("should return the union of the label names of all children, slowest child first") {
    val result = run(Seq(
      child(Seq("a", "b"), 600),
      child(Seq("c", "d", "e"), 300),
      child(Seq("f"), 0)))
    result.toSet shouldEqual Set("a", "b", "c", "d", "e", "f")
  }

  it("should skip an empty child and still return the union of the others") {
    val result = run(Seq(
      child(Seq.empty, 0),
      child(Seq("a", "b"), 200),
      child(Seq("c"), 400)))
    result.toSet shouldEqual Set("a", "b", "c")
  }

  it("should not repeat a label name that several children share") {
    val names = run(Seq(
      child(Seq("_ws_", "c", "a"), 100),
      child(Seq("b", "_ws_"), 0),
      child(Seq("a", "_ns_"), 200)))
    // The order of the names is not defined, so sort before the comparison. A repeated name would fail it.
    names.sorted shouldEqual Seq("_ns_", "_ws_", "a", "b", "c")
  }

  it("should return no range vector when no child has label names") {
    (runPlan(Seq(child(Seq.empty, 0), child(Seq.empty, 100))): @unchecked) match {
      case QueryResult(_, _, rvs, _, _, _, _) => labelNames(rvs) shouldBe empty
    }
  }

  it("should fail with a clear error when the children answer in the map format with rows") {
    // Children that answer with different formats are already rejected by the non-leaf plan (SchemaMismatch).
    // This is the case where all of them use the map format, which cannot be merged as label names.
    runPlan(Seq(mapChild(2, 0), mapChild(1, 100))) match {
      case QueryError(_, _, t) =>
        t shouldBe a[UnsupportedOperationException]
        t.getMessage should include("string rows")
      case other => fail(s"Expected a QueryError but got $other")
    }
  }

  private def contextWithLimit(limit: Int) = QueryContext(plannerParams = PlannerParams(
    enforcedLimits = PerQueryLimits.defaultEnforcedLimits().copy(execPlanSamples = limit)))

  it("should cut the merged label names at the limit and flag the result as partial") {
    val children = Seq(child(Seq("a", "b"), 0), child(Seq("b", "c", "d"), 100), child(Seq("e"), 200))
    (runPlan(children, contextWithLimit(3)): @unchecked) match {
      case QueryResult(_, _, rvs, _, _, isPartialResult, reason) =>
        val names = labelNames(rvs)
        names.size shouldEqual 3
        names.distinct.size shouldEqual 3
        Set("a", "b", "c", "d", "e") should contain allElementsOf names
        isPartialResult shouldEqual true
        reason.getOrElse("") should include("cut at 3")
    }
  }

  it("should not flag the result as partial when the label names fit exactly in the limit") {
    val children = Seq(child(Seq("a", "b"), 0), child(Seq("b", "c", "d"), 100), child(Seq("e", "a"), 200))
    (runPlan(children, contextWithLimit(5)): @unchecked) match {
      case QueryResult(_, _, rvs, _, _, isPartialResult, _) =>
        labelNames(rvs).toSet shouldEqual Set("a", "b", "c", "d", "e")
        isPartialResult shouldEqual false
    }
  }

  // A child that needs 5 seconds to answer. Its deadline is 500 ms (query timeout 1500 ms minus 1 second),
  // so InProcessPlanDispatcher cuts it off. The setting allowPartialResults decides what happens next.
  private def slowChild(labels: Seq[String], allowPartialResults: Boolean) =
    FixedLabelNamesExec(
      QueryContext(plannerParams = PlannerParams(allowPartialResults = allowPartialResults, queryTimeoutMillis = 1500)),
      InProcessPlanDispatcher(queryConfig), labels, 5.seconds)

  it("should return the labels of the other children, flagged as partial, when a child times out") {
    val children = Seq(child(Seq("a", "b"), 0), child(Seq("c"), 100), slowChild(Seq("z"), allowPartialResults = true))
    (runPlan(children): @unchecked) match {
      case QueryResult(_, _, rvs, _, _, isPartialResult, _) =>
        labelNames(rvs).toSet shouldEqual Set("a", "b", "c")
        isPartialResult shouldEqual true
    }
  }

  it("should fail with a timeout when a child times out and partial results are not allowed") {
    runPlan(Seq(child(Seq("a", "b"), 0), slowChild(Seq("z"), allowPartialResults = false))) match {
      case QueryError(_, _, t) => t shouldBe a[java.util.concurrent.TimeoutException]
      case other               => fail(s"Expected a QueryError but got $other")
    }
  }
}
