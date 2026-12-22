package filodb.query.exec

import java.util.concurrent.{Executors, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean

import scala.collection.immutable
import scala.concurrent.{ExecutionContext, TimeoutException}
import scala.concurrent.duration.{DurationInt, FiniteDuration}

import com.typesafe.config.{Config, ConfigFactory}
import monix.eval.Task
import monix.execution.Scheduler
import monix.reactive.Observable
import org.scalatest.{BeforeAndAfter, BeforeAndAfterAll}
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.time.{Millis, Seconds, Span}

import filodb.core.MetricsTestData.{builder, timeseriesDataset, timeseriesSchema}
import filodb.core.TestData
import filodb.core.binaryrecord2.{RecordBuilder, RecordContainer}
import filodb.core.memstore.{FixedMaxPartitionsEvictionPolicy, SomeData, TimeSeriesMemStore}
import filodb.core.metadata.{Column, Dataset, Schemas}
import filodb.core.query.{ColumnFilter, Filter, PlannerParams, QueryConfig, QueryContext, QuerySession}
import filodb.core.store.{AllChunkScan, ChunkSource, InMemoryMetaStore, NullColumnStore}
import filodb.memory.MemFactory
import filodb.memory.data.ChunkMap
import filodb.memory.format.{SeqRowReader, ZeroCopyUTF8String}
import filodb.query._
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

// So, this is effectively a test for NonLeafExecPlan
class InProcessPlanDispatcherSpec extends AnyFunSpec
  with Matchers with ScalaFutures with BeforeAndAfter with BeforeAndAfterAll {

  import ZeroCopyUTF8String._
  import filodb.core.{MachineMetricsData => MMD}

  override def beforeAll(): Unit = {
    memStore.setup(timeseriesDataset.ref, Schemas(timeseriesSchema), 0, TestData.storeConf, 1)
    memStore.ingest(timeseriesDataset.ref, 0, SomeData(container, 0))
    memStore.setup(MMD.dataset1.ref, Schemas(MMD.schema1), 0, TestData.storeConf, 1)
    memStore.ingest(MMD.dataset1.ref, 0, mmdSomeData)
    memStore.setup(MMD.histDataset.ref, Schemas(MMD.histDataset.schema), 0, TestData.storeConf, 1)
    memStore.ingest(MMD.histDataset.ref, 0, MMD.records(MMD.histDataset, histData))
    memStore.setup(MMD.histMaxMinDS.ref, Schemas(MMD.histMaxMinDS.schema), 0, TestData.storeConf, 1)
    memStore.ingest(MMD.histMaxMinDS.ref, 0, MMD.records(MMD.histMaxMinDS, histMaxData))
    memStore.refreshIndexForTesting(timeseriesDataset.ref)
    memStore.refreshIndexForTesting(MMD.dataset1.ref)
    memStore.refreshIndexForTesting(MMD.histDataset.ref)
    memStore.refreshIndexForTesting(MMD.histMaxMinDS.ref)
  }

  after {
    ChunkMap.validateNoSharedLocks("InProcessPlanDispatcherSpec", true)
    querySession.close()
  }

  override def afterAll(): Unit = {
    memStore.shutdown()
  }

  val queryId: String = "InProcessPlanDispatcherSpec"

  implicit val executor: ExecutionContext = ExecutionContext.fromExecutor(Executors.newFixedThreadPool(2))
  implicit val scheduler: Scheduler = Scheduler(executor)
  implicit val timeout: FiniteDuration = FiniteDuration(5, TimeUnit.SECONDS)
  implicit val defaultPatience: PatienceConfig = PatienceConfig(timeout = Span(30, Seconds),
    interval = Span(250, Millis))

  val dataset: Dataset = timeseriesDataset

  val config: Config = ConfigFactory.load("application_test.conf").getConfig("filodb")
  val queryConfig = QueryConfig(config.getConfig("query"))
  val querySession = QuerySession(QueryContext(), queryConfig)
  val policy = new FixedMaxPartitionsEvictionPolicy(20)
  val memStore = new TimeSeriesMemStore(
    config, new NullColumnStore, new NullColumnStore,new InMemoryMetaStore(), Some(policy)
  )

  val partKeyLabelValues: Map[String, String] =
    Map("__name__"->"http_req_total", "job"->"myCoolService", "instance"->"someHost:8787")
  val partTagsUTF8: Map[ZeroCopyUTF8String, ZeroCopyUTF8String] =
    partKeyLabelValues.map { case (k, v) => (k.utf8, v.utf8) }
  val now: Long = System.currentTimeMillis()
  val numRawSamples = 1000
  val reportingInterval = 10000
  val tuples: immutable.IndexedSeq[(Long, Double)] = (numRawSamples until 0).by(-1).map { n =>
    (now - n * reportingInterval, n.toDouble)
  }

  // NOTE: due to max-chunk-size in storeConf = 100, this will make (numRawSamples / 100) chunks
  // Be sure to reset the builder; it is in an Object so static and shared amongst tests
  builder.reset()
  tuples.map { t => SeqRowReader(Seq(t._1, t._2, partTagsUTF8)) }.foreach(builder.addFromReader(_, timeseriesSchema))
  val container: RecordContainer = builder.allContainers.head

  val mmdBuilder = new RecordBuilder(MemFactory.onHeapFactory)
  val mmdTuples: LazyList[Seq[Any]] = MMD.linearMultiSeries().take(100)
  val mmdSomeData: SomeData = MMD.records(MMD.dataset1, mmdTuples)
  val histData: LazyList[Seq[Any]] = MMD.linearHistSeries().take(100)
  val histMaxData: LazyList[Seq[Any]] = MMD.histMaxMin(histData)

  val source = UnsupportedChunkSource()

  it ("inprocess dispatcher should execute and return monix task which in turn should return QueryResult") {
    val filters = Seq (ColumnFilter("__name__", Filter.Equals("http_req_total".utf8)),
      ColumnFilter("job", Filter.Equals("myCoolService".utf8)))

    val dispatcher: PlanDispatcher = InProcessPlanDispatcher(QueryConfig.unitTestingQueryConfig)

    val dummyDispatcher = DummyDispatcher(memStore, querySession)

    val execPlan1 = MultiSchemaPartitionsExec(QueryContext(), dummyDispatcher, timeseriesDataset.ref,
      0, filters, AllChunkScan,"_metric_")
    val execPlan2 = MultiSchemaPartitionsExec(QueryContext(), dummyDispatcher, timeseriesDataset.ref,
      0, filters, AllChunkScan,"_metric_")

    val sep = StitchRvsExec(QueryContext(), dispatcher, None, Seq(execPlan1, execPlan2))
    val result = dispatcher.dispatch(ExecPlanWithClientParams(sep, ClientParams
    (sep.queryContext.plannerParams.queryTimeoutMillis), querySession), source).runToFuture.futureValue

    result match {
      case e: QueryError => throw e.t
      case r: QueryResult =>
        r.result.size shouldEqual 1
        r.result.head.rows().length shouldEqual numRawSamples
    }
  }

  import Column.ColumnType._

  it ("inprocess dispatcher should work when a child plan returns no time series") {
    val filters = Seq (ColumnFilter("__name__", Filter.Equals("http_req_total".utf8)),
      ColumnFilter("job", Filter.Equals("myCoolService".utf8)))
    val emptyFilters = Seq (ColumnFilter("__name__", Filter.Equals("nonsense".utf8)),
      ColumnFilter("job", Filter.Equals("myCoolService".utf8)))

    val dispatcher: PlanDispatcher = InProcessPlanDispatcher(QueryConfig.unitTestingQueryConfig)

    val dummyDispatcher = DummyDispatcher(memStore, querySession)

    val execPlan1 = MultiSchemaPartitionsExec(QueryContext(), dummyDispatcher, timeseriesDataset.ref,
      0, filters, AllChunkScan, "_metric_")
    val execPlan2 = MultiSchemaPartitionsExec(QueryContext(), dummyDispatcher, timeseriesDataset.ref,
      0, emptyFilters, AllChunkScan, "_metric_")

    val sep = StitchRvsExec(QueryContext(), dispatcher, None, Seq(execPlan1, execPlan2))
    val result = dispatcher.dispatch(ExecPlanWithClientParams(sep, ClientParams
    (sep.queryContext.plannerParams.queryTimeoutMillis), querySession), source).runToFuture.futureValue

    result match {
      case e: QueryError => throw e.t
      case r: QueryResult =>
        r.resultSchema.columns.map(_.colType) shouldEqual Seq(TimestampColumn, DoubleColumn)
        r.result.size shouldEqual 1
        r.result.head.rows().length shouldEqual numRawSamples
    }


    // Switch the order and make sure it's OK if the first result doesn't have any data
    val sep2 = StitchRvsExec(QueryContext(), dispatcher, None, Seq(execPlan2, execPlan1))
    val result2 = dispatcher.dispatch(ExecPlanWithClientParams(sep2, ClientParams
    (sep.queryContext.plannerParams.queryTimeoutMillis), querySession), source).runToFuture.futureValue

    result2 match {
      case e: QueryError => throw e.t
      case r: QueryResult =>
        r.resultSchema.columns.map(_.colType) shouldEqual Seq(TimestampColumn, DoubleColumn)
        r.result.size shouldEqual 1
        r.result.head.rows().length shouldEqual numRawSamples
    }

    // Two children none of which returns data
    val sep3 = StitchRvsExec(QueryContext(), dispatcher, None, Seq(execPlan2, execPlan2))
    val result3 = dispatcher.dispatch(ExecPlanWithClientParams(sep3, ClientParams
    (sep.queryContext.plannerParams.queryTimeoutMillis), querySession), source).runToFuture.futureValue

    result3 match {
      case e: QueryError => throw e.t
      case r: QueryResult =>
        r.resultSchema.columns.map(_.colType) shouldEqual Nil
        r.result.size shouldEqual 0
    }
  }

  it ("should generate partial results when timeout occurs") {
    val filters = Seq(ColumnFilter("__name__", Filter.Equals("http_req_total".utf8)),
      ColumnFilter("job", Filter.Equals("myCoolService".utf8)))
    val emptyFilters = Seq(ColumnFilter("__name__", Filter.Equals("nonsense".utf8)),
      ColumnFilter("job", Filter.Equals("myCoolService".utf8)))

    val dispatcher: PlanDispatcher = InProcessPlanDispatcher(QueryConfig.unitTestingQueryConfig)

    val dummyDispatcher = DummyDispatcher(memStore, querySession)

    val execPlan1 = MultiSchemaPartitionsExec(QueryContext(), dummyDispatcher, timeseriesDataset.ref,
      0, filters, AllChunkScan, "_metric_")
    val execPlan2 = MultiSchemaPartitionsExec(QueryContext(), dummyDispatcher, timeseriesDataset.ref,
      0, emptyFilters, AllChunkScan, "_metric_")

    val sep = StitchRvsExec(QueryContext(plannerParams = PlannerParams(allowPartialResults = true)), dispatcher, None,
      Seq(execPlan1, execPlan2))
    val result = dispatcher.dispatch(ExecPlanWithClientParams(sep, ClientParams(2), querySession), source).runToFuture.futureValue

    result match {
      case e: QueryError => throw e.t
      case r: QueryResult =>
        r.partialResultReason.isDefined shouldEqual true
        r.partialResultReason.get shouldEqual "Result may be partial since query on some shards timed out"
        r.result.size shouldEqual 0
    }
  }
  it("should time out at the query's remaining time, not a fresh deadline counted from dispatch") {
    val dispatcher: PlanDispatcher = InProcessPlanDispatcher(QueryConfig.unitTestingQueryConfig)
    val filters = Seq(ColumnFilter("__name__", Filter.Equals("http_req_total".utf8)))
    val child = MultiSchemaPartitionsExec(QueryContext(),
      DelayedDispatcher(memStore, querySession, 3.seconds, new AtomicBoolean()), timeseriesDataset.ref,
      0, filters, AllChunkScan, "_metric_")
    // 2s timeout, 1.5s of it already spent before this in-process step: 0.5s left
    val ctx = QueryContext(plannerParams = PlannerParams(queryTimeoutMillis = 2000),
      submitTime = System.currentTimeMillis() - 1500)
    val sep = StitchRvsExec(ctx, dispatcher, None, Seq(child))
    val start = System.currentTimeMillis()
    val result = dispatcher.dispatch(ExecPlanWithClientParams(sep, ClientParams(2000), querySession), source)
      .attempt.runToFuture.futureValue
    val tookMs = System.currentTimeMillis() - start
    result.left.toOption.get shouldBe a[TimeoutException]
    tookMs should be < 1500L // a fresh 2s deadline would only give up after ~2000 ms
  }

  it("should not start an in-process plan once the query has no time left") {
    val dispatcher: PlanDispatcher = InProcessPlanDispatcher(QueryConfig.unitTestingQueryConfig)
    val filters = Seq(ColumnFilter("__name__", Filter.Equals("http_req_total".utf8)))
    val childDispatched = new AtomicBoolean()
    val child = MultiSchemaPartitionsExec(QueryContext(),
      DelayedDispatcher(memStore, querySession, 0.seconds, childDispatched), timeseriesDataset.ref,
      0, filters, AllChunkScan, "_metric_")
    val expired = QueryContext(plannerParams = PlannerParams(queryTimeoutMillis = 2000),
      submitTime = System.currentTimeMillis() - 5000)
    // Not allowed partial results: the expired deadline surfaces as a timeout
    val strict = StitchRvsExec(expired, dispatcher, None, Seq(child))
    dispatcher.dispatch(ExecPlanWithClientParams(strict, ClientParams(2000), querySession), source)
      .attempt.runToFuture.futureValue.left.toOption.get shouldBe a[TimeoutException]
    // Allowed partial results: handled like any other in-process timeout
    val partial = StitchRvsExec(expired.copy(plannerParams = expired.plannerParams.copy(allowPartialResults = true)),
      dispatcher, None, Seq(child))
    dispatcher.dispatch(ExecPlanWithClientParams(partial, ClientParams(2000), querySession), source)
      .runToFuture.futureValue match {
      case r: QueryResult => r.partialResultReason.isDefined shouldEqual true
      case other          => fail(s"expected an empty partial result, got $other")
    }
    childDispatched.get() shouldEqual false
  }

  it("should extract partition from hostname at construction") {
    val dispatcherDeployment = new InProcessPlanDispatcher(queryConfig) {
      override val clusterName = "query-server-api-tsdb1000-66bdd86ffd-bcdrt"
    }
    dispatcherDeployment.partition shouldEqual "tsdb1000"
  }
}

case class DummyDispatcher(memStore: TimeSeriesMemStore, querySession: QuerySession) extends PlanDispatcher {
  // run locally withing any check.
  override def dispatch(plan: ExecPlanWithClientParams, source: ChunkSource)
                       (implicit sched: Scheduler): Task[QueryResponse] = {
    plan.execPlan.execute(memStore, querySession)
  }

  override def clusterName: String = ???

  override def isLocalCall: Boolean = true
  override def dispatchStreaming(plan: ExecPlanWithClientParams,
                                 source: ChunkSource)(implicit sched: Scheduler): Observable[StreamQueryResponse] = {
    plan.execPlan.executeStreaming(memStore, querySession)
  }
}

/** Runs the plan after `delay`, recording that it was dispatched; stands in for a slow child. */
case class DelayedDispatcher(memStore: TimeSeriesMemStore, querySession: QuerySession,
                             delay: FiniteDuration, dispatched: AtomicBoolean) extends PlanDispatcher {
  override def dispatch(plan: ExecPlanWithClientParams, source: ChunkSource)
                       (implicit sched: Scheduler): Task[QueryResponse] =
    Task.eval(dispatched.set(true)) >> Task.sleep(delay) >> plan.execPlan.execute(memStore, querySession)

  override def clusterName: String = ???

  override def isLocalCall: Boolean = true
  override def dispatchStreaming(plan: ExecPlanWithClientParams,
                                 source: ChunkSource)(implicit sched: Scheduler): Observable[StreamQueryResponse] = ???
}
