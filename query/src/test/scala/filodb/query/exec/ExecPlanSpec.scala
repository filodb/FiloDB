package filodb.query.exec

import java.util.concurrent.atomic.AtomicInteger

import com.typesafe.config.ConfigFactory
import filodb.core.memstore.{FixedMaxPartitionsEvictionPolicy, TimeSeriesMemStore}
import filodb.core.metadata.Column.ColumnType
import filodb.core.query.NoCloseCursor.NoCloseCursor
import filodb.core.{DatasetRef, QueryTimeoutException}
import filodb.core.query.{ColumnInfo, CustomRangeVectorKey, PerQueryLimits, PlannerParams, QueryConfig, QueryContext, QuerySession, QueryStats, RangeParams, RangeVector, RangeVectorCursor, RangeVectorKey, ResultSchema, RvRange, SamplesScannedConfig, SerializedRangeVector, TransientHistRow, TransientRow}
import filodb.core.store.{ChunkSource, InMemoryMetaStore, NullColumnStore}
import filodb.memory.format.vectors.{GeometricBuckets, HistogramBuckets, LongHistogram}
import filodb.memory.format.{SeqRowReader, ZeroCopyUTF8String}
import filodb.query.{BinaryOperator, QueryError, QueryResponse, QueryResult, SortFunctionId, StreamQueryResponse}
import monix.eval.Task
import monix.execution.Scheduler
import monix.reactive.Observable
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers
import monix.execution.Scheduler.Implicits.global
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.time.{Millis, Seconds, Span}
import ZeroCopyUTF8String._


import scala.collection.immutable.Map

// scalastyle:off number.of.methods
class ExecPlanSpec extends AnyFunSpec with Matchers with ScalaFutures {
  implicit val defaultPatience: PatienceConfig = PatienceConfig(timeout = Span(30, Seconds), interval = Span(250, Millis))
  val config = ConfigFactory.load("application_test.conf").getConfig("filodb")
  val queryConfig = QueryConfig(config.getConfig("query"))
  val querySession = QuerySession(QueryContext(), queryConfig)
  val policy = new FixedMaxPartitionsEvictionPolicy(20)
  val memStore = new TimeSeriesMemStore(
    config, new NullColumnStore, new NullColumnStore, new InMemoryMetaStore(), Some(policy)
  )

  /**
   * Helper test class.
   */
  private class TestLeafPlan(val queryContext: QueryContext,
                             planDispatcher: Option[PlanDispatcher],
                             doExecuteFunc: (ChunkSource, QuerySession) => ExecResult) extends LeafExecPlan {
    override protected def args: String = "dummy-test-args"
    override def dataset: DatasetRef = ???
    override def dispatcher: PlanDispatcher = planDispatcher.getOrElse(new PlanDispatcher {
      override def clusterName: String = ???
      override def dispatch(plan: ExecPlanWithClientParams, source: ChunkSource)
                           (implicit sched: Scheduler): Task[QueryResponse] = ???
      override def dispatchStreaming(plan: ExecPlanWithClientParams, source: ChunkSource)
                                    (implicit sched: Scheduler): Observable[StreamQueryResponse] = ???
      // Force serialization by making this false, in case of true, no such filtering is performed
      override def isLocalCall: Boolean = false
    })
    override def doExecute(source: ChunkSource,
                           querySession: QuerySession)(implicit sched: Scheduler): ExecResult = {
      doExecuteFunc(source, querySession)
    }
  }

  def makeSetOperatorExecPlan(lhs: Seq[ExecPlan], rhs: Seq[ExecPlan],
                              binOp: BinaryOperator,
                              opRange: Option[RvRange],
                              qContext: QueryContext = QueryContext(),
                              qConfig: QueryConfig = queryConfig
                             ): NonLeafExecPlan = {
    SetOperatorExec(qContext,
      InProcessPlanDispatcher(queryConfig),
      lhs: Seq[ExecPlan],
      rhs: Seq[ExecPlan],
      binOp,
      None,
      Nil,
      "",
      opRange)
  }

  def makeFixedLeafExecPlan(rvs: Seq[RangeVector], schema: ResultSchema,
                            qContext: QueryContext = QueryContext(),
                            planDispatcher: Option[PlanDispatcher] = None,
                            doExecuteParamAssertion: (ChunkSource, QuerySession) => Boolean = (_, _) => true):
  ExecPlan = {
    new TestLeafPlan(qContext, planDispatcher, doExecuteFunc = (src: ChunkSource, session: QuerySession) => {
      assert(doExecuteParamAssertion(src, session), "Failed in parameter assertion in doExecute")
      ExecResult(Observable.fromIterable(rvs), Task.now(schema))
    })
  }

  it ("should not return an RV if all rows are empty/NaN") {
    // Conditions for emtpy/NaN are as follows (from SerializedRangeVector object):
    //    schema.columns(1).colType == DoubleColumn && !nextRow.getDouble(1).isNaN
    //    schema.columns(1).colType == HistogramColumn && !nextRow.getHistogram(1).isEmpty

    val rvDouble = new RangeVector {
      override def key: RangeVectorKey =
        CustomRangeVectorKey(Map("foo".utf8 -> "bar".utf8))

      override def rows(): RangeVectorCursor =
        new NoCloseCursor(Seq(
          SeqRowReader(Seq(1, Double.NaN)),
          SeqRowReader(Seq(2, Double.NaN)),
          SeqRowReader(Seq(3, Double.NaN))).iterator)

      override def outputRange: Option[RvRange] = Some(RvRange(1000, 10, 2000))
    }
    val schemaDouble = ResultSchema(
      Seq(ColumnInfo("c0", ColumnType.TimestampColumn),
        ColumnInfo("c1", ColumnType.DoubleColumn)),
      0 // numRowKeyColumns
    )

    val rvHist = new RangeVector {
      override def key: RangeVectorKey =
        CustomRangeVectorKey(Map("foo".utf8 -> "bar".utf8))

      override def rows(): RangeVectorCursor =
        new NoCloseCursor(Seq(
          SeqRowReader(Seq(1, LongHistogram.empty(HistogramBuckets.emptyBuckets))),
          SeqRowReader(Seq(2, LongHistogram.empty(HistogramBuckets.emptyBuckets))),
          SeqRowReader(Seq(3, LongHistogram.empty(HistogramBuckets.emptyBuckets)))).iterator)

      override def outputRange: Option[RvRange] = Some(RvRange(1000, 10, 2000))
    }
    val schemaHist = ResultSchema(
      Seq(ColumnInfo("c0", ColumnType.TimestampColumn),
        ColumnInfo("c1", ColumnType.HistogramColumn)),
      0 // numRowKeyColumns
    )

    val rvSchemaPairs = Seq(
      (rvDouble, schemaDouble),
      (rvHist, schemaHist)
    )

    rvSchemaPairs.foreach { case (rv, schema) =>
      val res = makeFixedLeafExecPlan(Seq(rv), schema).execute(memStore, querySession).runToFuture.futureValue
      res match {
        case QueryError(id, queryStats, t) => {
          t.printStackTrace()
          fail()
        }
        case QueryResult(_, _, result, _, _, _, _) => result.isEmpty shouldEqual true

      }
    }
  }

  it ("should not return an RV if all rows are made NaN/empty by RVT") {
    val rv = new RangeVector {
      override def key: RangeVectorKey =
        CustomRangeVectorKey(Map("foo".utf8 -> "bar".utf8))

      override def rows(): RangeVectorCursor =
        new NoCloseCursor(Seq(
          SeqRowReader(Seq[Any](1L, 17834.4)),
          SeqRowReader(Seq[Any](2L, 999.5)),
          SeqRowReader(Seq[Any](3L, 8765.123))).iterator)

      override def outputRange: Option[RvRange] = Some(RvRange(1000, 10, 2000))
    }

    val schema = ResultSchema(
      Seq(ColumnInfo("c0", ColumnType.TimestampColumn),
        ColumnInfo("c1", ColumnType.DoubleColumn)),
      1 // numRowKeyColumns
    )

    val ep = makeFixedLeafExecPlan(Seq(rv), schema)
    ep.addRangeVectorTransformer(
      ScalarOperationMapper(BinaryOperator.EQL,
        scalarOnLhs = false,
        Seq(StaticFuncArgs(1.0, RangeParams(1000, 10, 2000)))))

    ep.execute(memStore, querySession).runToFuture.futureValue
      .asInstanceOf[QueryResult].result.isEmpty shouldEqual true
  }

  it ("should correctly apply scalar operations to histogram") {
    val scalar = 500.0
    val buckets = GeometricBuckets(0.1, 10, 5)
    val bucketValues = Seq(
      Array(1L, 2L, 3L, 4L, 5L),
      Array(1L, 3L, 4L, 5L, 6L),
      Array(3L, 4L, 7L, 18L, 52L)
    )

    val rvHist = new RangeVector {
      override def key: RangeVectorKey =
        CustomRangeVectorKey(Map("foo".utf8 -> "bar".utf8))

      override def rows(): RangeVectorCursor =
        new NoCloseCursor(
          bucketValues.zipWithIndex.map{ case (arr, i) =>
            new TransientHistRow(i.toLong, LongHistogram(buckets, arr))
          }.iterator)

      override def outputRange: Option[RvRange] = Some(RvRange(1000, 1, 1000))
    }

    val schemaHist = ResultSchema(
      Seq(ColumnInfo("c0", ColumnType.TimestampColumn),
        ColumnInfo("c1", ColumnType.HistogramColumn)),
      1 // numRowKeyColumns
    )

    val plan = makeFixedLeafExecPlan(Seq(rvHist), schemaHist)
    plan.addRangeVectorTransformer(
      ScalarOperationMapper(
        BinaryOperator.ADD,
        scalarOnLhs = false,
        Seq(StaticFuncArgs(scalar, RangeParams(1000, 1, 1000)))
      )
    )

    val rows = plan.execute(memStore, querySession).runToFuture.futureValue.asInstanceOf[QueryResult].result.head.rows()
    // cannot assert size; will exhaust the iterator
    for ((row, irow) <- rows.zipWithIndex) {
      val hist = row.getHistogram(1)
      val arr = bucketValues(irow)
      (0 until hist.numBuckets).foreach{ ibucket =>
        hist.bucketValue(ibucket) shouldEqual arr(ibucket) + scalar
      }
    }
  }

  it ("should fail if result size limit is exceeded") {
    val rv = new RangeVector {
      override def key: RangeVectorKey =
        CustomRangeVectorKey(Map("foo".utf8 -> "bar".utf8))

      override def rows(): RangeVectorCursor =
        new NoCloseCursor(Seq(
          SeqRowReader(Seq[Any](1L, 17834.4)),
          SeqRowReader(Seq[Any](2L, 999.5)),
          SeqRowReader(Seq[Any](3L, 8765.123))).iterator)

      override def outputRange: Option[RvRange] = Some(RvRange(1000, 10, 2000))
    }

    val schema = ResultSchema(
      Seq(ColumnInfo("c0", ColumnType.TimestampColumn),
          ColumnInfo("c1", ColumnType.DoubleColumn)),
      1 // numRowKeyColumns
    )

    val rawQueryConfig = config.getConfig("query")
    val confEnforce = ConfigFactory.parseString("enforce-result-byte-limit = true").withFallback(rawQueryConfig)
    val confAllow = ConfigFactory.parseString("enforce-result-byte-limit = false").withFallback(rawQueryConfig)

    val qContextWithLowLimit =
      QueryContext(plannerParams = PlannerParams(enforcedLimits = PerQueryLimits(execPlanResultBytes = 5)))
    val qContextWithHighLimit =
      QueryContext(plannerParams = PlannerParams(enforcedLimits = PerQueryLimits(execPlanResultBytes = Long.MaxValue)))

    // All combos between [low, high] limit and [enforce, allow] protocol
    val querySessionEnforceLow = QuerySession(qContextWithLowLimit, QueryConfig(confEnforce))
    val querySessionAllowLow = QuerySession(qContextWithLowLimit, QueryConfig(confAllow))
    val querySessionEnforceHigh = QuerySession(qContextWithHighLimit, QueryConfig(confEnforce))
    val querySessionAllowHigh = QuerySession(qContextWithHighLimit, QueryConfig(confAllow))

    val planLow = makeFixedLeafExecPlan(Seq(rv), schema, qContextWithLowLimit)
    val planHigh = makeFixedLeafExecPlan(Seq(rv), schema, qContextWithHighLimit)

    // Only the low limit should yield a QueryError when enforced.
    planLow.execute(memStore, querySessionEnforceLow).runToFuture.futureValue.isInstanceOf[QueryError] shouldEqual true
    planHigh.execute(memStore, querySessionEnforceHigh).runToFuture.futureValue.isInstanceOf[QueryResult] shouldEqual true
    planLow.execute(memStore, querySessionAllowLow).runToFuture.futureValue.isInstanceOf[QueryResult] shouldEqual true
    planHigh.execute(memStore, querySessionAllowHigh).runToFuture.futureValue.isInstanceOf[QueryResult] shouldEqual true
  }

  it("should serialize/not serialize the rangeVector based on the parameter " +
    "preventRangeVectorSerialization param in leaf exec") {
    val rv = new RangeVector {
      override def key: RangeVectorKey =
        CustomRangeVectorKey(Map("foo".utf8 -> "bar".utf8))

      override def rows(): RangeVectorCursor =
        new NoCloseCursor(
          (0 until 10).zipWithIndex.map{ case (obs, i) =>
            new TransientRow(i.toLong, obs)
          }.iterator)

      override def outputRange: Option[RvRange] = Some(RvRange(1000, 1, 1000))
    }

    val schema = ResultSchema(
      Seq(ColumnInfo("timestamp", ColumnType.TimestampColumn),
        ColumnInfo("value", ColumnType.DoubleColumn)),
      1 // numRowKeyColumns
    )

    val plan = makeFixedLeafExecPlan(Seq(rv), schema)
    plan.execute(memStore, querySession).runToFuture.futureValue match {
      case res: QueryResult  =>
        val rv = res.result.head
        // By default we expect a SerializableRangeVector
        assert(rv.isInstanceOf[SerializedRangeVector])
        rv.rows().map(rr => (rr.getLong(0), rr.getDouble(1))).toList shouldEqual
          (0 until 10).zipWithIndex.map{ case (obs, i) => (i, obs.toDouble)}.toList
      case error: QueryError =>
        assert(false, "expected QueryResult got " + error)
    }

    // Same call with preventRangeVectorSerialization=true should not give a SerializedRangeVector
    val plan1 = makeFixedLeafExecPlan(Seq(rv), schema)
    plan1.execute(memStore, querySession.copy(preventRangeVectorSerialization=true)).runToFuture.futureValue match {
      case res: QueryResult  =>
        val rv = res.result.head
        // By default we expect a SerializableRangeVector
        // Now we expect a non-SerializedRangeVector because preventRangeVectorSerialization=true
        assert(!rv.isInstanceOf[SerializedRangeVector])
        rv.rows().map(rr => (rr.getLong(0), rr.getDouble(1))).toList shouldEqual
          (0 until 10).zipWithIndex.map{ case (obs, i) => (i, obs.toDouble)}.toList
      case error: QueryError =>
        assert(false, "expected QueryResult got " + error)
    }

  }

  describe("deadline checks while serializing result range vectors") {
    // Lazy RVs whose rows() takes 50 ms each, so 100 of them run far past a 500 ms timeout
    def slowRvs(rowsCalls: AtomicInteger): Seq[RangeVector] = (0 until 100).map { i =>
      new RangeVector {
        override def key: RangeVectorKey = CustomRangeVectorKey(Map("i".utf8 -> i.toString.utf8))
        override def rows(): RangeVectorCursor = {
          rowsCalls.incrementAndGet()
          Thread.sleep(50)
          new NoCloseCursor(Iterator(new TransientRow(1000L, i.toDouble)))
        }
        override def outputRange: Option[RvRange] = None
      }
    }
    val schema = ResultSchema(Seq(ColumnInfo("timestamp", ColumnType.TimestampColumn),
                                  ColumnInfo("value", ColumnType.DoubleColumn)), 1)
    def qContext: QueryContext = QueryContext(plannerParams = PlannerParams(queryTimeoutMillis = 500))

    it("should stop serializing once the query is past its deadline") {
      val rowsCalls = new AtomicInteger(0)
      val plan = makeFixedLeafExecPlan(slowRvs(rowsCalls), schema, qContext)
      plan.execute(memStore, querySession).runToFuture.futureValue match {
        case QueryError(_, _, t: QueryTimeoutException) => t.timedOutAt should startWith("serialize-")
        case other => fail(s"expected a QueryTimeoutException, got $other")
      }
      rowsCalls.get() should be < 50
    }

    it("should stop serializing a streaming result once the query is past its deadline") {
      val rowsCalls = new AtomicInteger(0)
      val plan = makeFixedLeafExecPlan(slowRvs(rowsCalls), schema, qContext)
      // executeStreaming fails the stream; callers (QueryActor) turn the failure into a StreamQueryError
      plan.executeStreaming(memStore, querySession).toListL.attempt.runToFuture.futureValue match {
        case Left(t: QueryTimeoutException) => t.timedOutAt should startWith("serialize-")
        case other => fail(s"expected the stream to fail with a QueryTimeoutException, got $other")
      }
      rowsCalls.get() should be < 50
    }
  }

  describe("samples-scanned accounting tests") {

    def assertSamplesScanned(queryStats: QueryStats, expectedCounts: Map[Seq[String], Long]): Unit = {
      for ((key, value) <- expectedCounts) {
        assert(value == queryStats.getSamplesScannedCounter(key).get())
      }

      // Have to awkwardly account for the Nil key; Nil is always added for some plans.
      val nilInExpected = expectedCounts.exists(_._1.isEmpty)
      val nilInActual = queryStats.get(Nil).isDefined
      if (!nilInExpected && nilInActual) {
        // Make sure we've already asserted the values of all other keys.
        assert(queryStats.unsafeSize() == 1 + expectedCounts.size)
        // Make sure no samples-scanned have been counted against Nil.
        assert(queryStats.getSamplesScannedCounter(Nil).get() == 0)
      } else {
        // Make sure we've already asserted the values of all keys.
        assert(queryStats.unsafeSize() == expectedCounts.size)
      }
    }

    def makeQuerySession(config: SamplesScannedConfig): QuerySession = {
      val plannerParams = querySession.qContext.plannerParams.copy(samplesScannedConfig = config)
      val queryContext = querySession.qContext.copy(plannerParams = plannerParams)
      querySession.copy(qContext = queryContext)
    }

    it("should correctly count single-plan samples") {
      val numRvRows = 10
      val range = Some(RvRange(0, 1, numRvRows - 1))
      val rv = new RangeVector {
        override def key: RangeVectorKey =
          CustomRangeVectorKey(Map("abc".utf8 -> "123".utf8))
        override def rows(): RangeVectorCursor =
          new NoCloseCursor(
            (0 until numRvRows).zipWithIndex.map { case (obs, i) =>
              new TransientRow(i.toLong, obs)
            }.iterator)
        override def outputRange: Option[RvRange] = range
        override def numRows: Option[Int] = Some(numRvRows)
      }

      val schema = ResultSchema(
        Seq(ColumnInfo("timestamp", ColumnType.TimestampColumn),
          ColumnInfo("value", ColumnType.DoubleColumn)),
        1 // numRowKeyColumns
      )

      val samplesScannedConfig = SamplesScannedConfig(
        // 10 double rows; 1 series; 6 pk bytes.
        // -> 10*2*3=60 row samples; 1*5=5 series samples; 6*7=42 pk samples
        // -> 107 total samples before serialization
        // -> 214 total samples after serialization
        execResultSamplesEnabled = true,
        execChildSamplesEnabled = true,
        rvtSamplesEnabled = true,
        rvtChildSamplesEnabled = true,
        srvSamplesEnabled = true,
        defaultRowMultiplier = 1,
        defaultSamplesPerRow = 999,
        defaultSamplesPerSeries = 999,
        defaultSamplesPerPartKeyByte = 999,
        classToSamplesPerRow = Map(classOf[TestLeafPlan] -> 3),
        classToSamplesPerSeries = Map(classOf[TestLeafPlan] -> 5),
        classToSamplesPerPartKeyByte = Map(classOf[TestLeafPlan] -> 7),

        // None of this should be used.
        defaultSamplesPerChildRow = 999,
        defaultSamplesPerChildSeries = 999,
        defaultSamplesPerChildPartKeyByte = 999,
        classToSamplesPerChildRow = Map(classOf[TestLeafPlan] -> 999),
        classToSamplesPerChildSeries = Map(classOf[TestLeafPlan] -> 999),
        classToSamplesPerChildPartKeyByte = Map(classOf[TestLeafPlan] -> 999),
      )

      val samplesScannedQuerySession = makeQuerySession(samplesScannedConfig)
      val dispatcher = Some(InProcessPlanDispatcher(queryConfig))
      val plan = makeFixedLeafExecPlan(Seq(rv), schema,
        planDispatcher = dispatcher,
        qContext = samplesScannedQuerySession.qContext,
        doExecuteParamAssertion = (_, qs) => {
          // Similar to TimeSeriesShard.lookupPartitions: leaf adds the QueryStats entry.
          qs.queryStats.getSamplesScannedCounter(Seq("key"))
          !qs.preventRangeVectorSerialization
        })
      plan.execute(memStore, samplesScannedQuerySession).runToFuture.futureValue match {
        case res: QueryResult =>
          assertSamplesScanned(res.queryStats, Map(Seq("key") -> 214))
        case error: QueryError =>
          assert(false, "expected QueryResult got " + error)
      }
    }

    it("should correctly count nested plan samples") {
      val numRvRows = 10
      val range = Some(RvRange(0, 1, numRvRows - 1))
      val lhsRv = new RangeVector {
        override def key: RangeVectorKey =
          CustomRangeVectorKey(Map("lhs".utf8 -> "left".utf8))
        override def rows(): RangeVectorCursor =
          new NoCloseCursor(
            (0 until numRvRows).zipWithIndex.map { case (obs, i) =>
              new TransientRow(i.toLong, obs)
            }.iterator)
        override def outputRange: Option[RvRange] = range
        override def numRows: Option[Int] = Some(numRvRows)
      }

      val rhsRv = new RangeVector {
        override def key: RangeVectorKey =
          CustomRangeVectorKey(Map("rhs".utf8 -> "right".utf8))
        override def rows(): RangeVectorCursor =
          new NoCloseCursor(
            (0 until numRvRows).zipWithIndex.map { case (obs, i) =>
              new TransientRow(i.toLong, obs)
            }.iterator)
        override def outputRange: Option[RvRange] = range
        override def numRows: Option[Int] = Some(numRvRows)
      }

      val schema = ResultSchema(
        Seq(ColumnInfo("timestamp", ColumnType.TimestampColumn),
          ColumnInfo("value", ColumnType.DoubleColumn)),
        1 // numRowKeyColumns
      )

      // LHS Leaf:
      //   10*2*6=120 row samples; 1*7=7 series samples; 7*8=56 pk samples
      //   -> 183 samples before serialization
      //   -> 366 samples after serialization
      // RHS Leaf:
      //   10*2*6=120 row samples; 1*7=7 series samples; 8*8=64 pk samples
      //   -> 191 samples before serialization
      //   -> 382 samples after serialization
      // Join:
      //   20*2*15=600 row samples; 2*16=32 series samples; 15*17=255 pk samples
      //   -> 887 samples
      //   20*2*12=480 child row samples; 2*13=26 child series samples; 15*14=210 child pk samples
      //   -> 716 child samples
      //   -> 1603 total samples
      // -> 2351 total samples
      val samplesScannedConfig = SamplesScannedConfig(
        execResultSamplesEnabled = true,
        execChildSamplesEnabled = true,
        rvtSamplesEnabled = true,
        rvtChildSamplesEnabled = true,
        srvSamplesEnabled = true,
        defaultRowMultiplier = 1,

        // All 9999 values should not be used.
        defaultSamplesPerRow = 9999,
        defaultSamplesPerSeries = 9999,
        defaultSamplesPerPartKeyByte = 9999,
        classToSamplesPerRow = Map(classOf[TestLeafPlan] -> 6, classOf[SetOperatorExec] -> 15),
        classToSamplesPerSeries = Map(classOf[TestLeafPlan] -> 7, classOf[SetOperatorExec] -> 16),
        classToSamplesPerPartKeyByte = Map(classOf[TestLeafPlan] -> 8, classOf[SetOperatorExec] -> 17),
        defaultSamplesPerChildRow = 9999,
        defaultSamplesPerChildSeries = 9999,
        defaultSamplesPerChildPartKeyByte = 9999,
        classToSamplesPerChildRow = Map(classOf[SetOperatorExec] -> 12),
        classToSamplesPerChildSeries = Map(classOf[SetOperatorExec] -> 13),
        classToSamplesPerChildPartKeyByte = Map(classOf[SetOperatorExec] -> 14),
      )

      val samplesScannedQuerySession = makeQuerySession(samplesScannedConfig)
      val dispatcher = Some(InProcessPlanDispatcher(queryConfig))
      val lhs = makeFixedLeafExecPlan(Seq(lhsRv), schema,
        qContext = samplesScannedQuerySession.qContext,
        planDispatcher = dispatcher,
        doExecuteParamAssertion = (_, qs) => {
          // Similar to TimeSeriesShard.lookupPartitions: leaf adds the QueryStats entry.
          qs.queryStats.getSamplesScannedCounter(Seq("key"))
          !qs.preventRangeVectorSerialization
        }) :: Nil
      val rhs = makeFixedLeafExecPlan(Seq(rhsRv), schema,
        qContext = samplesScannedQuerySession.qContext,
        planDispatcher = dispatcher,
        doExecuteParamAssertion = (_, qs) => {
          // Similar to TimeSeriesShard.lookupPartitions: leaf adds the QueryStats entry.
          qs.queryStats.getSamplesScannedCounter(Seq("key"))
          !qs.preventRangeVectorSerialization
        }) :: Nil
      val plan = makeSetOperatorExecPlan(lhs, rhs, BinaryOperator.LOR, range)
      plan.execute(memStore, samplesScannedQuerySession).runToFuture.futureValue match {
        case res: QueryResult =>
          assertSamplesScanned(res.queryStats, Map(Seq("key") -> 2351))
        case error: QueryError =>
          assert(false, "expected QueryResult got " + error)
      }
    }

    it("should correctly count nested histogram plan samples") {
      val numRvRows = 10
      val range = Some(RvRange(0, 1, numRvRows - 1))
      val buckets = GeometricBuckets(0.1, 10, 5)

      val lhsRv = new RangeVector {
        override def key: RangeVectorKey =
          CustomRangeVectorKey(Map("lhs".utf8 -> "left".utf8))

        override def rows(): RangeVectorCursor =
          new NoCloseCursor(
            (0 until numRvRows).zipWithIndex.map { case (obs, iRow) =>
              val bucketValues = (0 until buckets.numBuckets)
                .map(iBucket => (iBucket + iRow).toLong).toArray
              SeqRowReader(Seq(iRow.toLong, LongHistogram(buckets, bucketValues)))
            }.iterator)

        override def outputRange: Option[RvRange] = range

        override def numRows: Option[Int] = Some(numRvRows)
      }

      val rhsRv = new RangeVector {
        override def key: RangeVectorKey =
          CustomRangeVectorKey(Map("rhs".utf8 -> "right".utf8))

        override def rows(): RangeVectorCursor =
          new NoCloseCursor(
            (0 until numRvRows).zipWithIndex.map { case (obs, iRow) =>
              val bucketValues = (0 until buckets.numBuckets)
                .map(iBucket => (iBucket + iRow).toLong).toArray
              SeqRowReader(Seq(iRow.toLong, LongHistogram(buckets, bucketValues)))
            }.iterator)

        override def outputRange: Option[RvRange] = range

        override def numRows: Option[Int] = Some(numRvRows)
      }

      val schema = ResultSchema(
        Seq(ColumnInfo("timestamp", ColumnType.TimestampColumn),
          ColumnInfo("value", ColumnType.HistogramColumn)),
        1 // numRowKeyColumns
      )

      // LHS Leaf:
      //   10*26*1=260 row samples; 1*1=1 series samples; 7*1=7 pk samples
      //   -> 268 samples before serialization
      //   -> 536 samples after serialization
      // RHS Leaf:
      //   10*26*1=260 row samples; 1*1=1 series samples; 8*1=8 pk samples
      //   -> 269 samples before serialization
      //   -> 538 samples after serialization
      // Join:
      //   20*26*1=520 row samples; 2*1=2 series samples; 15*1=15 pk samples
      //   -> 537 samples
      //   20*26*1=520 child row samples; 2*1=2 child series samples; 15*1=15 child pk samples
      //   -> 537 child samples
      //   -> 1074 total samples
      // -> 2148 total samples
      val samplesScannedConfig = SamplesScannedConfig(
        execResultSamplesEnabled = true,
        execChildSamplesEnabled = true,
        rvtSamplesEnabled = true,
        rvtChildSamplesEnabled = true,
        srvSamplesEnabled = true,
        defaultRowMultiplier = 1.0,
        histogramRowMultiplier = 25.0,
        defaultSamplesPerRow = 1,
        defaultSamplesPerSeries = 1,
        defaultSamplesPerPartKeyByte = 1,
        defaultSamplesPerChildRow = 1,
        defaultSamplesPerChildSeries = 1,
        defaultSamplesPerChildPartKeyByte = 1,
      )

      val samplesScannedQuerySession = makeQuerySession(samplesScannedConfig)
      val dispatcher = Some(InProcessPlanDispatcher(queryConfig))
      val lhs = makeFixedLeafExecPlan(Seq(lhsRv), schema,
        qContext = samplesScannedQuerySession.qContext,
        planDispatcher = dispatcher,
        doExecuteParamAssertion = (_, qs) => {
          // Similar to TimeSeriesShard.lookupPartitions: leaf adds the QueryStats entry.
          qs.queryStats.getSamplesScannedCounter(Seq("key"))
          !qs.preventRangeVectorSerialization
        }) :: Nil
      val rhs = makeFixedLeafExecPlan(Seq(rhsRv), schema,
        qContext = samplesScannedQuerySession.qContext,
        planDispatcher = dispatcher,
        doExecuteParamAssertion = (_, qs) => {
          // Similar to TimeSeriesShard.lookupPartitions: leaf adds the QueryStats entry.
          qs.queryStats.getSamplesScannedCounter(Seq("key"))
          !qs.preventRangeVectorSerialization
        }) :: Nil
      val plan = makeSetOperatorExecPlan(lhs, rhs, BinaryOperator.LOR, range)
      plan.execute(memStore, samplesScannedQuerySession).runToFuture.futureValue match {
        case res: QueryResult =>
          assertSamplesScanned(res.queryStats, Map(Seq("key") -> 2148))
        case error: QueryError =>
          assert(false, "expected QueryResult got " + error.t)
      }
    }

    it("should correctly count with default values") {
      val numRvRows = 10
      val range = Some(RvRange(0, 1, numRvRows - 1))
      val lhsRv = new RangeVector {
        override def key: RangeVectorKey =
          CustomRangeVectorKey(Map("lhs".utf8 -> "left".utf8))
        override def rows(): RangeVectorCursor =
          new NoCloseCursor(
            (0 until numRvRows).zipWithIndex.map { case (obs, i) =>
              new TransientRow(i.toLong, obs)
            }.iterator)
        override def outputRange: Option[RvRange] = range
        override def numRows: Option[Int] = Some(numRvRows)
      }

      val rhsRv = new RangeVector {
        override def key: RangeVectorKey =
          CustomRangeVectorKey(Map("rhs".utf8 -> "right".utf8))
        override def rows(): RangeVectorCursor =
          new NoCloseCursor(
            (0 until numRvRows).zipWithIndex.map { case (obs, i) =>
              new TransientRow(i.toLong, obs)
            }.iterator)
        override def outputRange: Option[RvRange] = range
        override def numRows: Option[Int] = Some(numRvRows)
      }

      val schema = ResultSchema(
        Seq(ColumnInfo("timestamp", ColumnType.TimestampColumn),
          ColumnInfo("value", ColumnType.DoubleColumn)),
        1 // numRowKeyColumns
      )

      // LHS Leaf:
      //   10*2*2=40 row samples; 1*3=3 series samples; 7*4=28 pk samples
      //   -> 71 samples before serialization
      //   -> 142 samples after serialization
      // RHS Leaf:
      //   10*2*2=40 row samples; 1*3=3 series samples; 8*4=32 pk samples
      //   -> 75 samples before serialization
      //   -> 150 samples after serialization
      // Join:
      //   20*2*2=80 row samples; 2*3=6 series samples; 15*4=60 pk samples
      //   -> 146 samples
      //   20*2*5=200 child row samples; 2*6=12 child series samples; 15*7=105 child pk samples
      //   -> 317 child samples
      //   -> 463 total samples
      // RVT:
      //   20*2*2=80 row samples; 2*3=6 series samples; 15*4=60 pk samples
      //   -> 146 samples
      //   20*2*5=200 child row samples; 2*6=12 child series samples; 15*7=105 child pk samples
      //   -> 317 child samples
      //   -> 463 total samples
      // -> 1218 total samples; lhsKey=601, rhsKey=617
      val samplesScannedConfig = SamplesScannedConfig(
        execResultSamplesEnabled = true,
        execChildSamplesEnabled = true,
        rvtSamplesEnabled = true,
        rvtChildSamplesEnabled = true,
        srvSamplesEnabled = true,
        defaultSamplesPerRow = 2,
        defaultSamplesPerSeries = 3,
        defaultSamplesPerPartKeyByte = 4,
        defaultSamplesPerChildRow = 5,
        defaultSamplesPerChildSeries = 6,
        defaultSamplesPerChildPartKeyByte =7
      )

      val samplesScannedQuerySession = makeQuerySession(samplesScannedConfig)
      val dispatcher = Some(InProcessPlanDispatcher(queryConfig))
      val lhs = makeFixedLeafExecPlan(Seq(lhsRv), schema,
        qContext = samplesScannedQuerySession.qContext,
        planDispatcher = dispatcher,
        doExecuteParamAssertion = (_, qs) => {
          // Similar to TimeSeriesShard.lookupPartitions: leaf adds the QueryStats entry.
          qs.queryStats.getSamplesScannedCounter(Seq("lhsKey"))
          !qs.preventRangeVectorSerialization
        }) :: Nil
      val rhs = makeFixedLeafExecPlan(Seq(rhsRv), schema,
        qContext = samplesScannedQuerySession.qContext,
        planDispatcher = dispatcher,
        doExecuteParamAssertion = (_, qs) => {
          // Similar to TimeSeriesShard.lookupPartitions: leaf adds the QueryStats entry.
          qs.queryStats.getSamplesScannedCounter(Seq("rhsKey"))
          !qs.preventRangeVectorSerialization
        }) :: Nil
      val plan = makeSetOperatorExecPlan(lhs, rhs, BinaryOperator.LOR, range)
      plan.addRangeVectorTransformer(new SortFunctionMapper(SortFunctionId.Sort))

      plan.execute(memStore, samplesScannedQuerySession).runToFuture.futureValue match {
        case res: QueryResult =>
          // Values slightly larger than expected here due to integer-snapping
          //   after division during trackSamplesScanned.
          assertSamplesScanned(res.queryStats, Map(
            Seq("lhsKey") -> 604,
            Seq("rhsKey") -> 619,
          ))
        case error: QueryError =>
          assert(false, "expected QueryResult got " + error)
      }
    }

    it("should not count any intermediate samples when disabled") {
      val numRvRows = 10
      val range = Some(RvRange(0, 1, numRvRows - 1))
      val lhsRv = new RangeVector {
        override def key: RangeVectorKey =
          CustomRangeVectorKey(Map("lhs".utf8 -> "left".utf8))

        override def rows(): RangeVectorCursor =
          new NoCloseCursor(
            (0 until numRvRows).zipWithIndex.map { case (obs, i) =>
              new TransientRow(i.toLong, obs)
            }.iterator)

        override def outputRange: Option[RvRange] = range

        override def numRows: Option[Int] = Some(numRvRows)
      }

      val rhsRv = new RangeVector {
        override def key: RangeVectorKey =
          CustomRangeVectorKey(Map("rhs".utf8 -> "right".utf8))

        override def rows(): RangeVectorCursor =
          new NoCloseCursor(
            (0 until numRvRows).zipWithIndex.map { case (obs, i) =>
              new TransientRow(i.toLong, obs)
            }.iterator)

        override def outputRange: Option[RvRange] = range

        override def numRows: Option[Int] = Some(numRvRows)
      }

      val schema = ResultSchema(
        Seq(ColumnInfo("timestamp", ColumnType.TimestampColumn),
          ColumnInfo("value", ColumnType.DoubleColumn)),
        1 // numRowKeyColumns
      )

      val samplesScannedConfig = SamplesScannedConfig(
        execResultSamplesEnabled = false,
        execChildSamplesEnabled = false,
        rvtSamplesEnabled = false,
        rvtChildSamplesEnabled = false,
        srvSamplesEnabled = false,
        defaultSamplesPerRow = 2,
        defaultSamplesPerSeries = 3,
        defaultSamplesPerPartKeyByte = 4,
        defaultSamplesPerChildRow = 5,
        defaultSamplesPerChildSeries = 6,
        defaultSamplesPerChildPartKeyByte = 7
      )

      val samplesScannedQuerySession = makeQuerySession(samplesScannedConfig)
      val dispatcher = Some(InProcessPlanDispatcher(queryConfig))
      val lhs = makeFixedLeafExecPlan(Seq(lhsRv), schema,
        planDispatcher = dispatcher,
        qContext = samplesScannedQuerySession.qContext,
        doExecuteParamAssertion = (_, qs) => {
          // Similar to TimeSeriesShard.lookupPartitions: leaf adds the QueryStats entry.
          qs.queryStats.getSamplesScannedCounter(Seq("key"))
          !qs.preventRangeVectorSerialization
        }) :: Nil
      val rhs = makeFixedLeafExecPlan(Seq(rhsRv), schema,
        planDispatcher = dispatcher,
        qContext = samplesScannedQuerySession.qContext,
        doExecuteParamAssertion = (_, qs) => {
          // Similar to TimeSeriesShard.lookupPartitions: leaf adds the QueryStats entry.
          qs.queryStats.getSamplesScannedCounter(Seq("key"))
          !qs.preventRangeVectorSerialization
        }) :: Nil
      val plan = makeSetOperatorExecPlan(lhs, rhs, BinaryOperator.LOR, range)
      plan.addRangeVectorTransformer(new SortFunctionMapper(SortFunctionId.Sort))

      plan.execute(memStore, samplesScannedQuerySession).runToFuture.futureValue match {
        case res: QueryResult =>
          assertSamplesScanned(res.queryStats, Map(Seq("key") -> 0))
        case error: QueryError =>
          assert(false, "expected QueryResult got " + error)
      }
    }

    it("should count only immediate doExecute result samples when all others are disabled") {
      val numRvRows = 10
      val range = Some(RvRange(0, 1, numRvRows - 1))
      val lhsRv = new RangeVector {
        override def key: RangeVectorKey =
          CustomRangeVectorKey(Map("lhs".utf8 -> "left".utf8))

        override def rows(): RangeVectorCursor =
          new NoCloseCursor(
            (0 until numRvRows).zipWithIndex.map { case (obs, i) =>
              new TransientRow(i.toLong, obs)
            }.iterator)

        override def outputRange: Option[RvRange] = range

        override def numRows: Option[Int] = Some(numRvRows)
      }

      val rhsRv = new RangeVector {
        override def key: RangeVectorKey =
          CustomRangeVectorKey(Map("rhs".utf8 -> "right".utf8))

        override def rows(): RangeVectorCursor =
          new NoCloseCursor(
            (0 until numRvRows).zipWithIndex.map { case (obs, i) =>
              new TransientRow(i.toLong, obs)
            }.iterator)

        override def outputRange: Option[RvRange] = range

        override def numRows: Option[Int] = Some(numRvRows)
      }

      val schema = ResultSchema(
        Seq(ColumnInfo("timestamp", ColumnType.TimestampColumn),
          ColumnInfo("value", ColumnType.DoubleColumn)),
        1 // numRowKeyColumns
      )

      // LHS Leaf:
      //   10*2*2=40 row samples; 1*3=3 series samples; 7*4=28 pk samples
      //   -> 71 samples
      // RHS Leaf:
      //   10*2*2=40 row samples; 1*3=3 series samples; 8*4=32 pk samples
      //   -> 75 samples
      // Join:
      //   20*2*2=80 row samples; 2*3=6 series samples; 15*4=60 pk samples
      //   -> 146 samples
      // -> 292 total samples
      val samplesScannedConfig = SamplesScannedConfig(
        execResultSamplesEnabled = true,
        execChildSamplesEnabled = false,
        rvtSamplesEnabled = false,
        rvtChildSamplesEnabled = false,
        srvSamplesEnabled = false,
        defaultSamplesPerRow = 2,
        defaultSamplesPerSeries = 3,
        defaultSamplesPerPartKeyByte = 4,
        defaultSamplesPerChildRow = 5,
        defaultSamplesPerChildSeries = 6,
        defaultSamplesPerChildPartKeyByte = 7
      )

      val samplesScannedQuerySession = makeQuerySession(samplesScannedConfig)

      val dispatcher = Some(InProcessPlanDispatcher(queryConfig))
      val lhs = makeFixedLeafExecPlan(Seq(lhsRv), schema,
        qContext = samplesScannedQuerySession.qContext,
        planDispatcher = dispatcher,
        doExecuteParamAssertion = (_, qs) => {
          // Similar to TimeSeriesShard.lookupPartitions: leaf adds the QueryStats entry.
          qs.queryStats.getSamplesScannedCounter(Seq("key"))
          !qs.preventRangeVectorSerialization
        }) :: Nil
      val rhs = makeFixedLeafExecPlan(Seq(rhsRv), schema,
        qContext = samplesScannedQuerySession.qContext,
        planDispatcher = dispatcher,
        doExecuteParamAssertion = (_, qs) => {
          // Similar to TimeSeriesShard.lookupPartitions: leaf adds the QueryStats entry.
          qs.queryStats.getSamplesScannedCounter(Seq("key"))
          !qs.preventRangeVectorSerialization
        }) :: Nil
      val plan = makeSetOperatorExecPlan(lhs, rhs, BinaryOperator.LOR, range)
      plan.addRangeVectorTransformer(new SortFunctionMapper(SortFunctionId.Sort))

      plan.execute(memStore, samplesScannedQuerySession).runToFuture.futureValue match {
        case res: QueryResult =>
          assertSamplesScanned(res.queryStats, Map(Seq("key") -> 292))
        case error: QueryError =>
          assert(false, "expected QueryResult got " + error)
      }
    }

    it("should count only ExecPlan child samples when all others are disabled") {
      val numRvRows = 10
      val range = Some(RvRange(0, 1, numRvRows - 1))
      val lhsRv = new RangeVector {
        override def key: RangeVectorKey =
          CustomRangeVectorKey(Map("lhs".utf8 -> "left".utf8))

        override def rows(): RangeVectorCursor =
          new NoCloseCursor(
            (0 until numRvRows).zipWithIndex.map { case (obs, i) =>
              new TransientRow(i.toLong, obs)
            }.iterator)

        override def outputRange: Option[RvRange] = range

        override def numRows: Option[Int] = Some(numRvRows)
      }

      val rhsRv = new RangeVector {
        override def key: RangeVectorKey =
          CustomRangeVectorKey(Map("rhs".utf8 -> "right".utf8))

        override def rows(): RangeVectorCursor =
          new NoCloseCursor(
            (0 until numRvRows).zipWithIndex.map { case (obs, i) =>
              new TransientRow(i.toLong, obs)
            }.iterator)

        override def outputRange: Option[RvRange] = range

        override def numRows: Option[Int] = Some(numRvRows)
      }

      val schema = ResultSchema(
        Seq(ColumnInfo("timestamp", ColumnType.TimestampColumn),
          ColumnInfo("value", ColumnType.DoubleColumn)),
        1 // numRowKeyColumns
      )

      // Join:
      //   20*2*5=200 child row samples; 2*6=12 child series samples; 15*7=105 child pk samples
      //   -> 317 child samples
      // -> 317 total samples
      val samplesScannedConfig = SamplesScannedConfig(
        execResultSamplesEnabled = false,
        execChildSamplesEnabled = true,
        rvtSamplesEnabled = false,
        rvtChildSamplesEnabled = false,
        srvSamplesEnabled = false,
        defaultSamplesPerRow = 2,
        defaultSamplesPerSeries = 3,
        defaultSamplesPerPartKeyByte = 4,
        defaultSamplesPerChildRow = 5,
        defaultSamplesPerChildSeries = 6,
        defaultSamplesPerChildPartKeyByte = 7
      )

      val samplesScannedQuerySession = makeQuerySession(samplesScannedConfig)
      val dispatcher = Some(InProcessPlanDispatcher(queryConfig))
      val lhs = makeFixedLeafExecPlan(Seq(lhsRv), schema,
        planDispatcher = dispatcher,
        qContext = samplesScannedQuerySession.qContext,
        doExecuteParamAssertion = (_, qs) => {
          // Similar to TimeSeriesShard.lookupPartitions: leaf adds the QueryStats entry.
          qs.queryStats.getSamplesScannedCounter(Seq("key"))
          !qs.preventRangeVectorSerialization
        }) :: Nil
      val rhs = makeFixedLeafExecPlan(Seq(rhsRv), schema,
        planDispatcher = dispatcher,
        qContext = samplesScannedQuerySession.qContext,
        doExecuteParamAssertion = (_, qs) => {
          // Similar to TimeSeriesShard.lookupPartitions: leaf adds the QueryStats entry.
          qs.queryStats.getSamplesScannedCounter(Seq("key"))
          !qs.preventRangeVectorSerialization
        }) :: Nil
      val plan = makeSetOperatorExecPlan(lhs, rhs, BinaryOperator.LOR, range)
      plan.addRangeVectorTransformer(new SortFunctionMapper(SortFunctionId.Sort))

      plan.execute(memStore, samplesScannedQuerySession).runToFuture.futureValue match {
        case res: QueryResult =>
          assertSamplesScanned(res.queryStats, Map(Seq("key") -> 317))
        case error: QueryError =>
          assert(false, "expected QueryResult got " + error)
      }
    }

    it("should count only RangeVectorTransformer samples when all others are disabled") {
      val numRvRows = 10
      val range = Some(RvRange(0, 1, numRvRows - 1))
      val lhsRv = new RangeVector {
        override def key: RangeVectorKey =
          CustomRangeVectorKey(Map("lhs".utf8 -> "left".utf8))

        override def rows(): RangeVectorCursor =
          new NoCloseCursor(
            (0 until numRvRows).zipWithIndex.map { case (obs, i) =>
              new TransientRow(i.toLong, obs)
            }.iterator)

        override def outputRange: Option[RvRange] = range

        override def numRows: Option[Int] = Some(numRvRows)
      }

      val rhsRv = new RangeVector {
        override def key: RangeVectorKey =
          CustomRangeVectorKey(Map("rhs".utf8 -> "right".utf8))

        override def rows(): RangeVectorCursor =
          new NoCloseCursor(
            (0 until numRvRows).zipWithIndex.map { case (obs, i) =>
              new TransientRow(i.toLong, obs)
            }.iterator)

        override def outputRange: Option[RvRange] = range

        override def numRows: Option[Int] = Some(numRvRows)
      }

      val schema = ResultSchema(
        Seq(ColumnInfo("timestamp", ColumnType.TimestampColumn),
          ColumnInfo("value", ColumnType.DoubleColumn)),
        1 // numRowKeyColumns
      )

      // RVT:
      //   20*2*2=80 row samples; 2*3=6 series samples; 15*4=60 pk samples
      //   -> 146 samples
      // -> 146 total samples
      val samplesScannedConfig = SamplesScannedConfig(
        execResultSamplesEnabled = false,
        execChildSamplesEnabled = false,
        rvtSamplesEnabled = true,
        rvtChildSamplesEnabled = false,
        srvSamplesEnabled = false,
        defaultSamplesPerRow = 2,
        defaultSamplesPerSeries = 3,
        defaultSamplesPerPartKeyByte = 4,
        defaultSamplesPerChildRow = 5,
        defaultSamplesPerChildSeries = 6,
        defaultSamplesPerChildPartKeyByte = 7
      )

      val samplesScannedQuerySession = makeQuerySession(samplesScannedConfig)
      val dispatcher = Some(InProcessPlanDispatcher(queryConfig))
      val lhs = makeFixedLeafExecPlan(Seq(lhsRv), schema,
        planDispatcher = dispatcher,
        qContext = samplesScannedQuerySession.qContext,
        doExecuteParamAssertion = (_, qs) => {
          // Similar to TimeSeriesShard.lookupPartitions: leaf adds the QueryStats entry.
          qs.queryStats.getSamplesScannedCounter(Seq("key"))
          !qs.preventRangeVectorSerialization
        }) :: Nil
      val rhs = makeFixedLeafExecPlan(Seq(rhsRv), schema,
        planDispatcher = dispatcher,
        qContext = samplesScannedQuerySession.qContext,
        doExecuteParamAssertion = (_, qs) => {
          // Similar to TimeSeriesShard.lookupPartitions: leaf adds the QueryStats entry.
          qs.queryStats.getSamplesScannedCounter(Seq("key"))
          !qs.preventRangeVectorSerialization
        }) :: Nil
      val plan = makeSetOperatorExecPlan(lhs, rhs, BinaryOperator.LOR, range)
      plan.addRangeVectorTransformer(new SortFunctionMapper(SortFunctionId.Sort))

      plan.execute(memStore, samplesScannedQuerySession).runToFuture.futureValue match {
        case res: QueryResult =>
          assertSamplesScanned(res.queryStats, Map(Seq("key") -> 146))
        case error: QueryError =>
          assert(false, "expected QueryResult got " + error)
      }
    }

    it("should count only RangeVectorTransformer child samples when all others are disabled") {
      val numRvRows = 10
      val range = Some(RvRange(0, 1, numRvRows - 1))
      val lhsRv = new RangeVector {
        override def key: RangeVectorKey =
          CustomRangeVectorKey(Map("lhs".utf8 -> "left".utf8))

        override def rows(): RangeVectorCursor =
          new NoCloseCursor(
            (0 until numRvRows).zipWithIndex.map { case (obs, i) =>
              new TransientRow(i.toLong, obs)
            }.iterator)

        override def outputRange: Option[RvRange] = range

        override def numRows: Option[Int] = Some(numRvRows)
      }

      val rhsRv = new RangeVector {
        override def key: RangeVectorKey =
          CustomRangeVectorKey(Map("rhs".utf8 -> "right".utf8))

        override def rows(): RangeVectorCursor =
          new NoCloseCursor(
            (0 until numRvRows).zipWithIndex.map { case (obs, i) =>
              new TransientRow(i.toLong, obs)
            }.iterator)

        override def outputRange: Option[RvRange] = range

        override def numRows: Option[Int] = Some(numRvRows)
      }

      val schema = ResultSchema(
        Seq(ColumnInfo("timestamp", ColumnType.TimestampColumn),
          ColumnInfo("value", ColumnType.DoubleColumn)),
        1 // numRowKeyColumns
      )

      // RVT:
      //   20*2*5=200 child row samples; 2*6=12 child series samples; 15*7=105 child pk samples
      //   -> 317 child samples
      // -> 317 total samples
      val samplesScannedConfig = SamplesScannedConfig(
        execResultSamplesEnabled = false,
        execChildSamplesEnabled = false,
        rvtSamplesEnabled = false,
        rvtChildSamplesEnabled = true,
        srvSamplesEnabled = false,
        defaultSamplesPerRow = 2,
        defaultSamplesPerSeries = 3,
        defaultSamplesPerPartKeyByte = 4,
        defaultSamplesPerChildRow = 5,
        defaultSamplesPerChildSeries = 6,
        defaultSamplesPerChildPartKeyByte = 7
      )

      val samplesScannedQuerySession = makeQuerySession(samplesScannedConfig)
      val dispatcher = Some(InProcessPlanDispatcher(queryConfig))
      val lhs = makeFixedLeafExecPlan(Seq(lhsRv), schema,
        planDispatcher = dispatcher,
        qContext = samplesScannedQuerySession.qContext,
        doExecuteParamAssertion = (_, qs) => {
          // Similar to TimeSeriesShard.lookupPartitions: leaf adds the QueryStats entry.
          qs.queryStats.getSamplesScannedCounter(Seq("key"))
          !qs.preventRangeVectorSerialization
        }) :: Nil
      val rhs = makeFixedLeafExecPlan(Seq(rhsRv), schema,
        planDispatcher = dispatcher,
        qContext = samplesScannedQuerySession.qContext,
        doExecuteParamAssertion = (_, qs) => {
          // Similar to TimeSeriesShard.lookupPartitions: leaf adds the QueryStats entry.
          qs.queryStats.getSamplesScannedCounter(Seq("key"))
          !qs.preventRangeVectorSerialization
        }) :: Nil
      val plan = makeSetOperatorExecPlan(lhs, rhs, BinaryOperator.LOR, range)
      plan.addRangeVectorTransformer(new SortFunctionMapper(SortFunctionId.Sort))

      plan.execute(memStore, samplesScannedQuerySession).runToFuture.futureValue match {
        case res: QueryResult =>
          assertSamplesScanned(res.queryStats, Map(Seq("key") -> 317))
        case error: QueryError =>
          assert(false, "expected QueryResult got " + error)
      }
    }

    it("should count only SerializedRangeVector samples when all others are disabled") {
      // NOTE: no meaningful numRows() or outputRange() implementations so we
      //   can be reasonably certain QueryStats counts reported during this test
      //   are sourced from SerializedRangeVectors exclusively.
      val numRvRows = 10
      val range = Some(RvRange(0, 1, numRvRows - 1))
      val lhsRv = new RangeVector {
        override def key: RangeVectorKey =
          CustomRangeVectorKey(Map("lhs".utf8 -> "left".utf8))

        override def rows(): RangeVectorCursor =
          new NoCloseCursor(
            (0 until numRvRows).zipWithIndex.map { case (obs, i) =>
              new TransientRow(i.toLong, obs)
            }.iterator)

        override def outputRange: Option[RvRange] = None
      }

      val rhsRv = new RangeVector {
        override def key: RangeVectorKey =
          CustomRangeVectorKey(Map("rhs".utf8 -> "right".utf8))

        override def rows(): RangeVectorCursor =
          new NoCloseCursor(
            (0 until numRvRows).zipWithIndex.map { case (obs, i) =>
              new TransientRow(i.toLong, obs)
            }.iterator)

        override def outputRange: Option[RvRange] = None
      }

      val schema = ResultSchema(
        Seq(ColumnInfo("timestamp", ColumnType.TimestampColumn),
          ColumnInfo("value", ColumnType.DoubleColumn)),
        1 // numRowKeyColumns
      )

      // LHS Leaf:
      //   10*2*2=40 row samples; 1*3=3 series samples; 7*4=28 pk samples
      //   -> 71 samples
      // RHS Leaf:
      //   10*2*2=40 row samples; 1*3=3 series samples; 8*4=32 pk samples
      //   -> 75 samples
      // -> 146 total samples
      val samplesScannedConfig = SamplesScannedConfig(
        execResultSamplesEnabled = false,
        execChildSamplesEnabled = false,
        rvtSamplesEnabled = false,
        rvtChildSamplesEnabled = false,
        srvSamplesEnabled = true,
        defaultSamplesPerRow = 2,
        defaultSamplesPerSeries = 3,
        defaultSamplesPerPartKeyByte = 4,
        defaultSamplesPerChildRow = 5,
        defaultSamplesPerChildSeries = 6,
        defaultSamplesPerChildPartKeyByte = 7
      )

      val samplesScannedQuerySession = makeQuerySession(samplesScannedConfig)
      val dispatcher = Some(InProcessPlanDispatcher(queryConfig))
      val lhs = makeFixedLeafExecPlan(Seq(lhsRv), schema,
        qContext = samplesScannedQuerySession.qContext,
        planDispatcher = dispatcher,
        doExecuteParamAssertion = (_, qs) => {
          // Similar to TimeSeriesShard.lookupPartitions: leaf adds the QueryStats entry.
          qs.queryStats.getSamplesScannedCounter(Seq("key"))
          !qs.preventRangeVectorSerialization
        }) :: Nil
      val rhs = makeFixedLeafExecPlan(Seq(rhsRv), schema,
        qContext = samplesScannedQuerySession.qContext,
        planDispatcher = dispatcher,
        doExecuteParamAssertion = (_, qs) => {
          // Similar to TimeSeriesShard.lookupPartitions: leaf adds the QueryStats entry.
          qs.queryStats.getSamplesScannedCounter(Seq("key"))
          !qs.preventRangeVectorSerialization
        }) :: Nil
      val plan = makeSetOperatorExecPlan(lhs, rhs, BinaryOperator.LOR, range)
      plan.addRangeVectorTransformer(new SortFunctionMapper(SortFunctionId.Sort))

      plan.execute(memStore, samplesScannedQuerySession).runToFuture.futureValue match {
        case res: QueryResult =>
          assertSamplesScanned(res.queryStats, Map(Seq("key") -> 146))
        case error: QueryError =>
          assert(false, "expected QueryResult got " + error)
      }
    }
  }

  it("should serialize/not serialize the rangeVector based on the parameter " +
    "preventRangeVectorSerialization param in non leaf exec") {
    val range = Some(RvRange(0, 1, 9))
    val rv = new RangeVector {
      override def key: RangeVectorKey =
        CustomRangeVectorKey(Map("foo".utf8 -> "bar".utf8))

      override def rows(): RangeVectorCursor =
        new NoCloseCursor(
          (0 until 10).zipWithIndex.map{ case (obs, i) =>
            new TransientRow(i.toLong, obs)
          }.iterator)

      override def outputRange: Option[RvRange] = range
    }

    val schema = ResultSchema(
      Seq(ColumnInfo("timestamp", ColumnType.TimestampColumn),
        ColumnInfo("value", ColumnType.DoubleColumn)),
      1 // numRowKeyColumns
    )

    val dispatcher = Some(InProcessPlanDispatcher(queryConfig))
    val lhs = makeFixedLeafExecPlan(Seq(rv), schema, planDispatcher = dispatcher,
      doExecuteParamAssertion = (_, qs) => !qs.preventRangeVectorSerialization)::Nil
    val rhs = makeFixedLeafExecPlan(Seq(rv), schema, planDispatcher = dispatcher,
      doExecuteParamAssertion = (_, qs) => !qs.preventRangeVectorSerialization)::Nil
    val plan = makeSetOperatorExecPlan(lhs, rhs, BinaryOperator.LOR, range)
    plan.execute(memStore, querySession).runToFuture.futureValue match {
      case res: QueryResult  =>
        val rv = res.result.head
        // By default we expect a SerializableRangeVector
        assert(rv.isInstanceOf[SerializedRangeVector])
        rv.rows().map(rr => (rr.getLong(0), rr.getDouble(1))).toList shouldEqual
          (0 until 10).zipWithIndex.map{ case (obs, i) => (i, obs.toDouble)}.toList
      case error: QueryError =>
        assert(false, "expected QueryResult got " + error)
    }

    // Same call with preventRangeVectorSerialization=true should not give a SerializedRangeVector
    // Also ensure the flag is propagated to the child exec plan
    val lhs1 = makeFixedLeafExecPlan(Seq(rv), schema, planDispatcher = dispatcher,
      doExecuteParamAssertion = (_, qs) => qs.preventRangeVectorSerialization)::Nil
    val rhs1 = makeFixedLeafExecPlan(Seq(rv), schema, planDispatcher = dispatcher,
      doExecuteParamAssertion = (_, qs) => qs.preventRangeVectorSerialization)::Nil
    val plan1 = makeSetOperatorExecPlan(lhs1, rhs1, BinaryOperator.LOR, range)
    val qs = querySession.copy(preventRangeVectorSerialization=true,
                                queryConfig = queryConfig.copy(enableLocalDispatch = true))
    plan1.execute(memStore, qs).runToFuture.futureValue match {
      case res: QueryResult  =>
        val rv = res.result.head
        // By default we expect a SerializableRangeVector
        assert(!rv.isInstanceOf[SerializedRangeVector])
        rv.rows().map(rr => (rr.getLong(0), rr.getDouble(1))).toList shouldEqual
          (0 until 10).zipWithIndex.map{ case (obs, i) => (i, obs.toDouble)}.toList
      case error: QueryError =>
        assert(false, "expected QueryResult got " + error)
    }

    // Another case is when the parent exec plan doesnt serialize the response but it needs to tell its children who
    // execute locally to not serialize the Rvs. This happens when a sub plan is dispatched to a remote node and the
    // result of the top node needs to be serialized, however, the child exec plans all are local and should not
    // serialize the range vectors

    // Start by enabling the feature in planner params
    val qConfig = querySession.queryConfig.copy(enableLocalDispatch=true)
    // The root is expected to be serialized but the leaves are not
    val qs1 = querySession.copy(
          queryConfig = qConfig,
          preventRangeVectorSerialization = false)
    val lhs2 = makeFixedLeafExecPlan(Seq(rv), schema, planDispatcher = dispatcher,
      doExecuteParamAssertion = (_, qs) => qs.preventRangeVectorSerialization)::Nil
    val rhs2 = makeFixedLeafExecPlan(Seq(rv), schema, planDispatcher = dispatcher,
      doExecuteParamAssertion = (_, qs) => qs.preventRangeVectorSerialization)::Nil
    val plan2 = makeSetOperatorExecPlan(lhs2, rhs2, BinaryOperator.LOR, range)
    plan2.execute(memStore, qs1)
      .runToFuture.futureValue match {
      case res: QueryResult  =>
        val rv = res.result.head
        // By default we expect a SerializableRangeVector for parent
        assert(rv.isInstanceOf[SerializedRangeVector])
        rv.rows().map(rr => (rr.getLong(0), rr.getDouble(1))).toList shouldEqual
          (0 until 10).zipWithIndex.map{ case (obs, i) => (i, obs.toDouble)}.toList
      case error: QueryError =>
        assert(false, "expected QueryResult got " + error)
    }


  }
}
// scalastyle:on number.of.methods
