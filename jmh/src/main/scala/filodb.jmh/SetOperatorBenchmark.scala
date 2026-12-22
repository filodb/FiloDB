// SetOperatorExec.compose is protected[exec]; this small accessor exposes it to the benchmark without
// widening visibility in production code.
package filodb.query.exec {

  import monix.eval.Task
  import monix.reactive.Observable

  import filodb.core.query.{QuerySession, RangeVector, ResultSchema}
  import filodb.query.QueryResult

  object SetOperatorBenchmarkAccess {
    def compose(plan: SetOperatorExec,
                childResponses: Observable[(QueryResult, Int)],
                firstSchema: Task[ResultSchema],
                querySession: QuerySession): Observable[RangeVector] =
      plan.compose(childResponses, firstSchema, querySession)
  }
}

package filodb.jmh {

  import java.util.concurrent.TimeUnit

  import scala.concurrent.duration._

  import ch.qos.logback.classic.{Level, Logger}
  import com.typesafe.config.ConfigFactory
  import monix.eval.Task
  import monix.execution.Scheduler
  import monix.execution.schedulers.SchedulerService
  import monix.reactive.Observable
  import org.openjdk.jmh.annotations.{Level => JMHLevel, _}

  import filodb.core.DatasetRef
  import filodb.core.binaryrecord2.RecordBuilder
  import filodb.core.metadata.Column.ColumnType
  import filodb.core.metadata.Schemas
  import filodb.core.query._
  import filodb.core.store.{AllChunkScan, ChunkSource}
  import filodb.memory.MemFactory
  import filodb.memory.format.ZeroCopyUTF8String._
  import filodb.query.{BinaryOperator, QueryResponse, QueryResult, StreamQueryResponse}
  import filodb.query.exec._

  /**
   * Measures SetOperatorExec.compose: matching the range vectors of both sides by their join keys and then
   * reading all result rows.
   *
   * Inputs are SerializedRangeVectors, as received from child plans. Their keys are either
   * PartitionRangeVectorKey (Akka dispatch; labelValues decodes the part key on every call) or
   * BrMapRangeVectorKey (Flight dispatch; labelValues is decoded once and cached). The range vectors are
   * recreated with fresh keys for every invocation, so that each one pays that decode, as a real query would.
   *
   * Operations, with numSeries lhs series spread across 10 jobs:
   *   and        lhs_metric and rhs_metric           (every lhs series has a match)
   *   andOnJob   lhs_metric and on(job) rhs_metric   (10 rhs series; numSeries / 10 lhs series match each)
   *   or         lhs_metric or rhs_metric            (half the series of each side have a match on the other side)
   *   unless     lhs_metric unless rhs_metric        (half the lhs series have a match)
   *
   * Run with allocation profiling:
   *   sbt "jmh/jmh:run -i 5 -wi 3 -f1 -t1 -prof gc .*SetOperatorBenchmark.*"
   */
  @State(Scope.Thread)
  @BenchmarkMode(Array(Mode.AverageTime))
  @OutputTimeUnit(TimeUnit.MILLISECONDS)
  @Warmup(iterations = 3, time = 2, timeUnit = TimeUnit.SECONDS)
  @Measurement(iterations = 5, time = 3, timeUnit = TimeUnit.SECONDS)
  @Fork(1)
  class SetOperatorBenchmark {

    org.slf4j.LoggerFactory.getLogger("filodb").asInstanceOf[Logger].setLevel(Level.ERROR)

    @Param(Array("1000", "10000"))
    var numSeries: Int = _

    @Param(Array("and", "andOnJob", "or", "unless"))
    var op: String = _

    @Param(Array("partKey", "brMap"))
    var keyType: String = _

    // rows per series; 60 = 1h at 1m step
    @Param(Array("60"))
    var numRows: Int = _

    implicit val scheduler: SchedulerService = Scheduler.computation(1, "set-operator-bench")

    private val numJobs = 10
    private val queryConfig = QueryConfig(ConfigFactory.load("filodb-defaults.conf").getConfig("filodb.query"))
    private val promSchema = Schemas.promCounter
    private val metricColumn = promSchema.options.metricColumn
    private val partKeyCols = promSchema.partition.columns.map(ColumnInfo(_))
    private val resultSchema = ResultSchema(Seq(ColumnInfo("timestamp", ColumnType.TimestampColumn),
                                                ColumnInfo("value", ColumnType.DoubleColumn)), 1)
    private val recSchema = resultSchema.toRecordSchema
    private val firstSchema = Task.now(resultSchema)
    private val queryStats = QueryStats()
    private val startMs = 1000000L
    private val stepMs = 60000L
    // one small container per key: the default container size would need GBs of heap for 20k keys
    private val KeyContainerSize = RecordBuilder.MinContainerSize

    private val dummyDispatcher = new PlanDispatcher {
      override def dispatch(plan: ExecPlanWithClientParams, source: ChunkSource)
                           (implicit sched: Scheduler): Task[QueryResponse] = ???
      override def dispatchStreaming(plan: ExecPlanWithClientParams, source: ChunkSource)
                                    (implicit sched: Scheduler): Observable[StreamQueryResponse] = ???
      override def clusterName: String = "bench"
      override def isLocalCall: Boolean = true
    }
    // compose only uses the number of lhs children, so a single placeholder child per side suffices
    private val dummyChild = MultiSchemaPartitionsExec(QueryContext(), dummyDispatcher, DatasetRef("bench"), 0, Nil,
                                                       AllChunkScan, metricColumn)

    private var plan: SetOperatorExec = _
    private var lhsResult: QueryResult = _
    private var rhsResult: QueryResult = _

    @Setup(JMHLevel.Trial)
    def setup(): Unit = {
      val rvRange = RvRange(startMs, stepMs, startMs + (numRows - 1) * stepMs)
      def tags(i: Int) = Map("_ws_" -> "demo", "_ns_" -> "app", "job" -> s"job-${i % numJobs}",
        "instance" -> s"host-$i", "pod" -> s"pod-${i / 10}", "container" -> s"c-${i % 10}", "zone" -> s"z-${i % 3}")

      val lhs = (0 until numSeries).map(i => makeRv("lhs_metric", tags(i), rvRange, i))
      val half = numSeries / 2
      val (rhs, binaryOp, on, expectedRvs) = op match {
        case "and" =>
          ((0 until numSeries).map(i => makeRv("rhs_metric", tags(i), rvRange, i)),
            BinaryOperator.LAND, None, numSeries)
        case "andOnJob" =>
          ((0 until numJobs).map(j => makeRv("rhs_metric", Map("_ws_" -> "demo", "_ns_" -> "app",
            "job" -> s"job-$j"), rvRange, j)), BinaryOperator.LAND, Some(Seq("job")), numSeries)
        case "or" =>
          // matched series are returned from both sides
          ((half until numSeries + half).map(i => makeRv("rhs_metric", tags(i), rvRange, i)),
            BinaryOperator.LOR, None, 2 * numSeries)
        case "unless" =>
          ((half until numSeries + half).map(i => makeRv("rhs_metric", tags(i), rvRange, i)),
            BinaryOperator.LUnless, None, half)
      }
      lhsResult = toQueryResult(lhs)
      rhsResult = toQueryResult(rhs)
      plan = SetOperatorExec(QueryContext(), dummyDispatcher, Seq(dummyChild), Seq(dummyChild), binaryOp,
        on, Nil, metricColumn, Some(rvRange))

      // sanity check so a broken setup does not silently benchmark an empty result
      val actual = runOp()._1
      require(actual == expectedRvs, s"Expected $expectedRvs result series, got $actual")
    }

    private def makeRv(metric: String, tags: Map[String, String], range: RvRange, seed: Int): RangeVector = {
      val builder = new RecordBuilder(MemFactory.onHeapFactory, KeyContainerSize)
      val offset = builder.partKeyFromObjects(promSchema, metric.utf8, tags.map { case (k, v) => k.utf8 -> v.utf8 })
      val base = builder.allContainers.head.base.asInstanceOf[Array[Byte]]
      val partKey = PartitionRangeVectorKey(Right((base, offset)), promSchema.partKeySchema, partKeyCols,
        0, 0, 0, promSchema.name)
      val rvKey: RangeVectorKey = keyType match {
        case "partKey" => partKey
        case "brMap" =>
          val b = new RecordBuilder(MemFactory.onHeapFactory, KeyContainerSize)
          partKey.writeToMapBr(b)
          val c = b.allContainers.head
          BrMapRangeVectorKey(c.base, c.allOffsets(0))
      }
      val rowCount = numRows // RangeVector also defines numRows
      new RangeVector {
        import NoCloseCursor._
        override def key: RangeVectorKey = rvKey
        override def rows(): RangeVectorCursor =
          Iterator.tabulate(rowCount)(n => new TransientRow(range.startMs + n * stepMs, (seed + n).toDouble))
        override def outputRange: Option[RvRange] = Some(range)
      }
    }

    // Serialize all RVs of one side into shared containers, as a child plan's result would be
    private def toQueryResult(rvs: Seq[RangeVector]): QueryResult = {
      val builder = SerializedRangeVector.newBuilder()
      QueryResult("bench", resultSchema,
        rvs.map(rv => SerializedRangeVector(rv, builder, recSchema, "bench", queryStats)))
    }

    /**
     * BrMapRangeVectorKey caches its decoded labelValues in a lazy val. Since inputs are reused across invocations,
     * give every invocation SerializedRangeVectors with fresh, equal keys over the same containers.
     */
    @Setup(JMHLevel.Invocation)
    def freshKeys(): Unit = {
      lhsResult = withFreshKeys(lhsResult)
      rhsResult = withFreshKeys(rhsResult)
    }

    private def withFreshKeys(res: QueryResult): QueryResult = res.copy(result = res.result.map {
      case srv: SerializedRangeVector =>
        val key = srv.key match {
          case k: BrMapRangeVectorKey => BrMapRangeVectorKey(k.base, k.offset)
          case k                      => k // labelValues is not cached, nothing to reset
        }
        new SerializedRangeVector(key, srv.numRowsSerialized, srv.containersIterator.toSeq, srv.schema,
          srv.startRecordNo, srv.outputRange)
    })

    // Returns (number of result series, sum of all non NaN result values) so the work cannot be optimized away
    private def runOp(): (Int, Double) = {
      // fresh context per run, so long benchmark iterations never trip the query timeout
      val session = QuerySession(QueryContext(), queryConfig)
      var numRvs = 0
      var sum = 0d
      SetOperatorBenchmarkAccess
        .compose(plan, Observable((lhsResult, 0), (rhsResult, 1)), firstSchema, session)
        .foreachL { rv =>
          numRvs += 1
          val rows = rv.rows()
          while (rows.hasNext) {
            val v = rows.next().getDouble(1)
            if (!java.lang.Double.isNaN(v)) sum += v
          }
          rows.close()
        }
        .runSyncUnsafe(5.minutes)
      (numRvs, sum)
    }

    @Benchmark
    def compose(): Double = runOp()._2

    @TearDown(JMHLevel.Trial)
    def tearDown(): Unit = scheduler.shutdown()
  }
}
