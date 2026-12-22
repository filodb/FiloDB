// BinaryJoinExec.compose is protected[exec]; this small accessor exposes it to the benchmark without
// widening visibility in production code.
package filodb.query.exec {

  import monix.eval.Task
  import monix.reactive.Observable

  import filodb.core.query.{QuerySession, RangeVector, ResultSchema}
  import filodb.query.QueryResult

  object BinaryJoinBenchmarkAccess {
    def compose(plan: BinaryJoinExec,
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
  import filodb.memory.format.ZeroCopyUTF8String
  import filodb.memory.format.ZeroCopyUTF8String._
  import filodb.query.{BinaryOperator, Cardinality, QueryResponse, QueryResult, StreamQueryResponse}
  import filodb.query.exec._

  /**
   * Measures BinaryJoinExec.compose: matching the range vectors of both sides by their join keys, computing
   * the result keys, and then evaluating the binary operator over all result rows.
   *
   * Inputs are SerializedRangeVectors, as received from child plans. Their keys are either
   * PartitionRangeVectorKey (Akka dispatch; labelValues decodes the part key on every call) or
   * BrMapRangeVectorKey (Flight dispatch; labelValues is decoded once and cached).
   *
   * Join shapes:
   *   oneToOne      lhs_metric + rhs_metric                                  (match on all labels but the metric)
   *   oneToOneOn    lhs_metric + on(instance) rhs_metric
   *   groupLeft     lhs_metric * on(pod) group_left(owner, team) pod_info    (10 lhs series per pod_info series)
   *
   * Run with allocation profiling:
   *   sbt "jmh/jmh:run -i 5 -wi 3 -f1 -t1 -prof gc .*BinaryJoinBenchmark.*"
   */
  @State(Scope.Thread)
  @BenchmarkMode(Array(Mode.AverageTime))
  @OutputTimeUnit(TimeUnit.MILLISECONDS)
  @Warmup(iterations = 3, time = 2, timeUnit = TimeUnit.SECONDS)
  @Measurement(iterations = 5, time = 3, timeUnit = TimeUnit.SECONDS)
  @Fork(1)
  class BinaryJoinBenchmark {

    org.slf4j.LoggerFactory.getLogger("filodb").asInstanceOf[Logger].setLevel(Level.ERROR)

    @Param(Array("1000", "10000"))
    var numSeries: Int = _

    @Param(Array("oneToOne", "oneToOneOn", "groupLeft"))
    var joinType: String = _

    @Param(Array("partKey", "brMap"))
    var keyType: String = _

    // rows per series; 60 = 1h at 1m step
    @Param(Array("60"))
    var numRows: Int = _

    implicit val scheduler: SchedulerService = Scheduler.computation(1, "binary-join-bench")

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

    private var plan: BinaryJoinExec = _
    private var lhsResult: QueryResult = _
    private var rhsResult: QueryResult = _

    @Setup(JMHLevel.Trial)
    def setup(): Unit = {
      val rvRange = RvRange(startMs, stepMs, startMs + (numRows - 1) * stepMs)
      def lhsTags(i: Int) = Map("_ws_" -> "demo", "_ns_" -> "app", "job" -> "api-server",
        "instance" -> s"host-$i", "pod" -> s"pod-${i / 10}", "container" -> s"c-${i % 10}", "zone" -> s"z-${i % 3}")

      val lhs = (0 until numSeries).map(i => makeRv("lhs_metric", lhsTags(i), rvRange, i))
      val (rhs, cardinality, on, include, op) = joinType match {
        case "oneToOne" =>
          ((0 until numSeries).map(i => makeRv("rhs_metric", lhsTags(i), rvRange, i)),
            Cardinality.OneToOne, None, Nil, BinaryOperator.ADD)
        case "oneToOneOn" =>
          ((0 until numSeries).map(i => makeRv("rhs_metric", lhsTags(i) + ("extra" -> s"x-$i"), rvRange, i)),
            Cardinality.OneToOne, Some(Seq("instance")), Nil, BinaryOperator.ADD)
        case "groupLeft" =>
          ((0 until numSeries / 10).map { p =>
            makeRv("pod_info", Map("_ws_" -> "demo", "_ns_" -> "app", "pod" -> s"pod-$p",
              "owner" -> s"owner-${p % 7}", "team" -> s"team-${p % 5}"), rvRange, p)
          }, Cardinality.ManyToOne, Some(Seq("pod")), Seq("owner", "team"), BinaryOperator.MUL)
      }
      lhsResult = toQueryResult(lhs)
      rhsResult = toQueryResult(rhs)
      plan = BinaryJoinExec(QueryContext(), dummyDispatcher, Seq(dummyChild), Seq(dummyChild), op, cardinality,
        on, Nil, include, metricColumn, Some(rvRange))

      // sanity check so a broken setup does not silently benchmark an empty join
      // every lhs series matches exactly one rhs series in all join shapes
      val actual = runJoin()._1
      require(actual == numSeries, s"Expected $numSeries result series, got $actual")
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
        rvs.map(rv => new FreshKeyRv(SerializedRangeVector(rv, builder, recSchema, "bench", queryStats))))
    }

    /**
     * BrMapRangeVectorKey caches its decoded labelValues in a lazy val. Since inputs are reused across invocations,
     * give every invocation fresh keys so that each join pays the decode, as a real query would.
     */
    @Setup(JMHLevel.Invocation)
    def resetKeys(): Unit = {
      lhsResult.result.foreach(_.asInstanceOf[FreshKeyRv].resetKey())
      rhsResult.result.foreach(_.asInstanceOf[FreshKeyRv].resetKey())
    }

    // Returns (number of result series, sum of all result values) so the work cannot be optimized away
    private def runJoin(): (Int, Double) = {
      // fresh context per run, so long benchmark iterations never trip the query timeout
      val session = QuerySession(QueryContext(), queryConfig)
      var numRvs = 0
      var sum = 0d
      BinaryJoinBenchmarkAccess
        .compose(plan, Observable((lhsResult, 0), (rhsResult, 1)), firstSchema, session)
        .foreachL { rv =>
          numRvs += 1
          val rows = rv.rows()
          while (rows.hasNext) sum += rows.next().getDouble(1)
          rows.close()
        }
        .runSyncUnsafe(1.minute)
      (numRvs, sum)
    }

    @Benchmark
    def compose(): Double = runJoin()._2

    // Floor for compose: only reads the rows of every input series, without any key handling or joining
    @Benchmark
    def scanInputs(): Double = {
      var sum = 0d
      val it = lhsResult.result.iterator ++ rhsResult.result.iterator
      while (it.hasNext) {
        val rows = it.next().rows()
        while (rows.hasNext) sum += rows.next().getDouble(1)
        rows.close()
      }
      sum
    }

    @TearDown(JMHLevel.Trial)
    def tearDown(): Unit = scheduler.shutdown()
  }

  /** Delegates to a SerializedRangeVector, but allows its key to be replaced with an equal but uncached instance */
  final class FreshKeyRv(srv: SerializedRangeVector) extends RangeVector {
    var key: RangeVectorKey = srv.key
    override def rows(): RangeVectorCursor = srv.rows()
    override def outputRange: Option[RvRange] = srv.outputRange
    def resetKey(): Unit = key match {
      case k: BrMapRangeVectorKey => key = BrMapRangeVectorKey(k.base, k.offset)
      case _                      => // labelValues is not cached, nothing to reset
    }
  }
}
