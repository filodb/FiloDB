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

import filodb.core.DatasetRef
import filodb.core.binaryrecord2.BinaryRecordRowReader
import filodb.core.memstore.{FixedMaxPartitionsEvictionPolicy, TimeSeriesMemStore}
import filodb.core.metadata.Column.ColumnType
import filodb.core.query._
import filodb.core.query.NoCloseCursor.NoCloseCursor
import filodb.core.store.{ChunkSource, InMemoryMetaStore, NullColumnStore}
import filodb.memory.format.StringArrayRowReader
import filodb.query._

/**
 * A stub child that answers with a fixed list of label names after a fixed delay.
 * It lets a test control which child answers first.
 */
final case class FixedLabelNamesExec(queryContext: QueryContext,
                                     dispatcher: PlanDispatcher,
                                     labels: Seq[String],
                                     delay: FiniteDuration,
                                     dataset: DatasetRef = DatasetRef("test")) extends MetadataLeafExecPlan {
  override def enforceSampleLimit: Boolean = false

  def doExecute(source: ChunkSource, querySession: QuerySession)(implicit sched: Scheduler): ExecResult = {
    val rv = IteratorBackedRangeVector(new CustomRangeVectorKey(Map.empty),
                                       NoCloseCursor(StringArrayRowReader(labels)), None)
    val rvs = Observable.now(rv).delayExecution(delay)
    val sch = ResultSchema(Seq(ColumnInfo("Labels", ColumnType.StringColumn)), 1)
    ExecResult(rvs, Task.eval(sch))
  }

  def args: String = s"labels=$labels, delay=$delay"
}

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
  private val querySession = QuerySession(QueryContext(), queryConfig)
  private val memStore = new TimeSeriesMemStore(
    config, new NullColumnStore, new NullColumnStore, new InMemoryMetaStore(),
    Some(new FixedMaxPartitionsEvictionPolicy(20)))

  private val dispatcher = new PlanDispatcher {
    override def isLocalCall: Boolean = true
    override def clusterName: String = "test"
    override def dispatch(plan: ExecPlanWithClientParams, source: ChunkSource)
                         (implicit sched: Scheduler): Task[QueryResponse] =
      plan.execPlan.execute(memStore, querySession.copy(
        preventRangeVectorSerialization = plan.clientParams.preventRangeVectorSerialization))(sched)
    override def dispatchStreaming(plan: ExecPlanWithClientParams, source: ChunkSource)
                                  (implicit sched: Scheduler): Observable[StreamQueryResponse] = ???
  }

  private def child(labels: Seq[String], delayMs: Long) =
    FixedLabelNamesExec(QueryContext(), dispatcher, labels, delayMs.millis)

  private def run(children: Seq[ExecPlan]): Set[String] = {
    val plan = LabelNamesDistConcatExec(QueryContext(), dispatcher, children)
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

  it("should return the union of the label names of all children, fastest child first") {
    val result = run(Seq(
      child(Seq("a", "b"), 0),
      child(Seq("c", "d", "e"), 300),
      child(Seq("f"), 600)))
    result shouldEqual Set("a", "b", "c", "d", "e", "f")
  }

  it("should return the union of the label names of all children, slowest child first") {
    val result = run(Seq(
      child(Seq("a", "b"), 600),
      child(Seq("c", "d", "e"), 300),
      child(Seq("f"), 0)))
    result shouldEqual Set("a", "b", "c", "d", "e", "f")
  }

  it("should skip an empty child and still return the union of the others") {
    val result = run(Seq(
      child(Seq.empty, 0),
      child(Seq("a", "b"), 200),
      child(Seq("c"), 400)))
    result shouldEqual Set("a", "b", "c")
  }

  it("should not repeat a label name that several children share") {
    val plan = LabelNamesDistConcatExec(QueryContext(), dispatcher, Seq(
      child(Seq("_ws_", "c", "a"), 100),
      child(Seq("b", "_ws_"), 0),
      child(Seq("a", "_ns_"), 200)))
    val resp = plan.execute(memStore, querySession).runToFuture.futureValue
    val names = (resp: @unchecked) match {
      case QueryResult(_, _, rvs, _, _, _, _) =>
        rvs.flatMap { rv =>
          rv.rows().map { row =>
            val br = row.asInstanceOf[BinaryRecordRowReader]
            br.schema.colValues(br.recordBase, br.recordOffset, br.schema.colNames).head
          }.toList
        }
    }
    // The order of the names is not defined, so sort before the comparison. A repeated name would fail it.
    names.sorted shouldEqual Seq("_ns_", "_ws_", "a", "b", "c")
  }

  it("should return no range vector when no child has label names") {
    val plan = LabelNamesDistConcatExec(QueryContext(), dispatcher, Seq(child(Seq.empty, 0), child(Seq.empty, 100)))
    val resp = plan.execute(memStore, querySession).runToFuture.futureValue
    (resp: @unchecked) match {
      case QueryResult(_, _, rvs, _, _, _, _) => rvs.flatMap(_.rows().toList) shouldBe empty
    }
  }

  // A child that needs 5 seconds to answer. Its deadline is 500 ms (query timeout 1500 ms minus 1 second),
  // so InProcessPlanDispatcher cuts it off. The setting allowPartialResults decides what happens next.
  private def slowChild(labels: Seq[String], allowPartialResults: Boolean) =
    FixedLabelNamesExec(
      QueryContext(plannerParams = PlannerParams(allowPartialResults = allowPartialResults, queryTimeoutMillis = 1500)),
      InProcessPlanDispatcher(queryConfig), labels, 5.seconds)

  it("should return the labels of the other children, flagged as partial, when a child times out") {
    val plan = LabelNamesDistConcatExec(QueryContext(), dispatcher,
      Seq(child(Seq("a", "b"), 0), child(Seq("c"), 100), slowChild(Seq("z"), allowPartialResults = true)))
    // A new session, so the partial flag does not leak into the other tests.
    val resp = plan.execute(memStore, QuerySession(QueryContext(), queryConfig)).runToFuture.futureValue
    (resp: @unchecked) match {
      case QueryResult(_, _, rvs, _, _, isPartialResult, _) =>
        val names = rvs.flatMap { rv =>
          rv.rows().map { row =>
            val br = row.asInstanceOf[BinaryRecordRowReader]
            br.schema.colValues(br.recordBase, br.recordOffset, br.schema.colNames).head
          }.toList
        }.toSet
        names shouldEqual Set("a", "b", "c")
        isPartialResult shouldEqual true
    }
  }

  it("should fail with a timeout when a child times out and partial results are not allowed") {
    val plan = LabelNamesDistConcatExec(QueryContext(), dispatcher,
      Seq(child(Seq("a", "b"), 0), slowChild(Seq("z"), allowPartialResults = false)))
    val resp = plan.execute(memStore, QuerySession(QueryContext(), queryConfig)).runToFuture.futureValue
    resp match {
      case QueryError(_, _, t) => t shouldBe a[java.util.concurrent.TimeoutException]
      case other               => fail(s"Expected a QueryError but got $other")
    }
  }
}
