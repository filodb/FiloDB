package filodb.query.exec

import monix.eval.Task
import monix.execution.Scheduler.Implicits.global
import monix.reactive.Observable
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import filodb.core.binaryrecord2.RecordBuilder
import filodb.core.metadata.Column.ColumnType
import filodb.core.metadata.Schemas
import filodb.core.query._
import filodb.memory.MemFactory
import filodb.memory.format.{ZeroCopyUTF8String => Utf8Str}
import filodb.memory.format.ZeroCopyUTF8String._
import filodb.query._

/**
 * Checks the join and result keys of BinaryJoinExec against a reference implementation that filters the fully
 * decoded labelValues, for every key type and many combinations of operator, cardinality, on/ignoring and include.
 */
class BinaryJoinResultKeySpec extends AnyFunSpec with Matchers with ScalaFutures {
  import MultiSchemaPartitionsExecSpec._

  private val metric = "_metric_"
  private val promSchema = Schemas.promCounter
  private val queryConfig = QueryConfig(com.typesafe.config.ConfigFactory.load("application_test.conf")
                                          .getConfig("filodb.query"))
  private val resultSchema = ResultSchema(Seq(ColumnInfo("timestamp", ColumnType.TimestampColumn),
                                              ColumnInfo("value", ColumnType.DoubleColumn)), 1)
  private val queryStats = QueryStats()

  private type Labels = Map[Utf8Str, Utf8Str]

  private def makeKey(keyType: String, metricName: String, tags: Map[String, String]): RangeVectorKey = {
    val utf8Tags = tags.map { case (k, v) => k.utf8 -> v.utf8 }
    val builder = new RecordBuilder(MemFactory.onHeapFactory)
    val offset = builder.partKeyFromObjects(promSchema, metricName.utf8, utf8Tags)
    val partKey = PartitionRangeVectorKey(Right((builder.allContainers.head.base.asInstanceOf[Array[Byte]], offset)),
      promSchema.partKeySchema, promSchema.partition.columns.map(ColumnInfo(_)), 0, 0, 0, promSchema.name)
    keyType match {
      case "partKey" => partKey
      case "brMap" =>
        val b = new RecordBuilder(MemFactory.onHeapFactory)
        partKey.writeToMapBr(b)
        val c = b.allContainers.head
        BrMapRangeVectorKey(c.base, c.allOffsets(0))
      case "custom" => CustomRangeVectorKey(utf8Tags + (metric.utf8 -> metricName.utf8))
    }
  }

  private def makeRv(k: RangeVectorKey): RangeVector = new RangeVector {
    import NoCloseCursor._
    override def key: RangeVectorKey = k
    override def rows(): RangeVectorCursor = Iterator(new TransientRow(1000L, 1d))
    override def outputRange: Option[RvRange] = None
  }

  private val common = Map("_ws_" -> "ws", "_ns_" -> "ns", "job" -> "node")
  // "many" side: 2 series per pod; owner on half of them, so that group_left(owner) both adds and overwrites it
  private def cpuTags(i: Int) = common ++ Map("instance" -> s"inst-$i", "pod" -> s"pod-${i / 2}") ++
    (if (i % 2 == 0) Map("owner" -> "cpu-owner") else Map.empty)
  // "one" side info series: team has an empty value on pod-1, which removes it from the result
  private def infoTags(p: Int) = Map("_ws_" -> "ws", "_ns_" -> "ns", "pod" -> s"pod-$p", "owner" -> s"owner-$p",
    "team" -> (if (p == 1) "" else s"team-$p"))

  private def cpu(keyType: String) = (0 until 6).map(i => makeKey(keyType, "cpu", cpuTags(i)))
  private def mem(keyType: String) = (0 until 6).map(i => makeKey(keyType, "mem", cpuTags(i)))
  private def info(keyType: String) = (0 until 3).map(p => makeKey(keyType, "info", infoTags(p)))

  // ------- reference implementation: the original logic operating on the fully decoded labelValues -------
  private def refJoinKey(lv: Labels, on: Option[Seq[String]], ignoring: Seq[String]): Labels =
    on.map(o => lv.filter(l => o.contains(l._1.toString)))
      .getOrElse(lv.filterNot(l => (ignoring :+ metric).contains(l._1.toString)))

  private def refResultKey(oneSide: Labels, otherSide: Labels, op: BinaryOperator, card: Cardinality,
                           on: Option[Seq[String]], ignoring: Seq[String], include: Seq[String]): Labels = {
    var result = otherSide
    if (op.isInstanceOf[MathOperator]) result = result - metric.utf8
    if (card == Cardinality.OneToOne) {
      result = on.map(o => result.filter(l => o.contains(l._1.toString)))
        .getOrElse(result.filterNot(l => ignoring.contains(l._1.toString)))
    } else {
      include.foreach { x =>
        oneSide.get(x.utf8).foreach { v =>
          if (v.toString.equals("")) result -= x.utf8 else result += (x.utf8 -> v)
        }
      }
    }
    result
  }

  case class JoinCase(name: String, op: BinaryOperator, card: Cardinality, on: Option[Seq[String]],
                      ignoring: Seq[String], include: Seq[String],
                      lhs: String => Seq[RangeVectorKey], rhs: String => Seq[RangeVectorKey])

  private val cases = Seq(
    JoinCase("one-to-one math", BinaryOperator.ADD, Cardinality.OneToOne, None, Nil, Nil, cpu, mem),
    JoinCase("one-to-one math ignoring", BinaryOperator.SUB, Cardinality.OneToOne, None, Seq("job", "owner"), Nil,
      cpu, mem),
    JoinCase("one-to-one math on", BinaryOperator.DIV, Cardinality.OneToOne, Some(Seq("instance", "pod")), Nil, Nil,
      cpu, mem),
    JoinCase("one-to-one comparison", BinaryOperator.GTR, Cardinality.OneToOne, None, Nil, Nil, cpu, mem),
    JoinCase("one-to-one comparison ignoring", BinaryOperator.LSS, Cardinality.OneToOne, None, Seq("job"), Nil,
      cpu, mem),
    JoinCase("one-to-one comparison ignoring metric", BinaryOperator.LSS, Cardinality.OneToOne, None,
      Seq("job", metric), Nil, cpu, mem),
    JoinCase("one-to-one bool comparison on", BinaryOperator.EQL_BOOL, Cardinality.OneToOne, Some(Seq("instance")),
      Nil, Nil, cpu, mem),
    JoinCase("group_left math", BinaryOperator.MUL, Cardinality.ManyToOne, Some(Seq("pod")), Nil,
      Seq("owner", "team", "missing"), cpu, info),
    JoinCase("group_left math without include", BinaryOperator.MUL, Cardinality.ManyToOne, Some(Seq("pod")), Nil,
      Nil, cpu, info),
    JoinCase("group_left math including the metric", BinaryOperator.MUL, Cardinality.ManyToOne, Some(Seq("pod")),
      Nil, Seq(metric, "team"), cpu, info),
    JoinCase("group_left comparison", BinaryOperator.GTE, Cardinality.ManyToOne, Some(Seq("pod")), Nil,
      Seq("owner", "team", "owner"), cpu, info),
    JoinCase("group_left comparison ignoring", BinaryOperator.GTE, Cardinality.ManyToOne, None,
      Seq("instance", "job", "owner", "team"), Seq("team"), cpu, info),
    JoinCase("group_right math", BinaryOperator.ADD, Cardinality.OneToMany, Some(Seq("pod")), Nil,
      Seq("owner", "team"), info, cpu),
    JoinCase("group_right comparison", BinaryOperator.NEQ, Cardinality.OneToMany, Some(Seq("pod")), Nil,
      Seq("team"), info, cpu)
  )

  private def runJoin(c: JoinCase, lhsKeys: Seq[RangeVectorKey], rhsKeys: Seq[RangeVectorKey]): Seq[RangeVector] = {
    val plan = BinaryJoinExec(QueryContext(), dummyDispatcher, Seq(dummyPlan), Seq(dummyPlan), c.op, c.card, c.on,
      c.ignoring, c.include, metric, None)
    val lhsRes = QueryResult("id", resultSchema, lhsKeys.map(makeRv))
    val rhsRes = QueryResult("id", resultSchema, rhsKeys.map(makeRv))
    plan.compose(Observable((rhsRes, 1), (lhsRes, 0)), Task.now(resultSchema),
                 QuerySession(QueryContext(), queryConfig)).toListL.runToFuture.futureValue
  }

  describe("BinaryJoinExec result keys") {
    for {
      c <- cases
      keyType <- Seq("partKey", "brMap", "custom")
    } {
      it(s"should match the reference implementation for ${c.name} with $keyType keys") {
        val lhsKeys = c.lhs(keyType)
        val rhsKeys = c.rhs(keyType)
        val (oneSide, otherSide) = if (c.card == Cardinality.OneToMany) (lhsKeys, rhsKeys) else (rhsKeys, lhsKeys)
        val expected = for {
          other <- otherSide
          one <- oneSide
          if refJoinKey(one.labelValues, c.on, c.ignoring) == refJoinKey(other.labelValues, c.on, c.ignoring)
        } yield refResultKey(one.labelValues, other.labelValues, c.op, c.card, c.on, c.ignoring, c.include)

        expected should not be empty
        val actual = runJoin(c, lhsKeys, rhsKeys).map(_.key.labelValues)
        actual should contain theSameElementsAs expected.distinct
      }
    }
  }
}
