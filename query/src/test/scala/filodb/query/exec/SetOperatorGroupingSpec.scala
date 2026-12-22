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
 * Set operators where many range vectors with different labels share a join key, and some range vectors are split
 * across two shards (as on a change of spread) and need to be stitched, for every key type.
 */
class SetOperatorGroupingSpec extends AnyFunSpec with Matchers with ScalaFutures {
  import MultiSchemaPartitionsExecSpec._

  private val metric = "_metric_"
  private val promSchema = Schemas.promCounter
  private val queryConfig = QueryConfig(com.typesafe.config.ConfigFactory.load("application_test.conf")
                                          .getConfig("filodb.query"))
  private val resultSchema = ResultSchema(Seq(ColumnInfo("timestamp", ColumnType.TimestampColumn),
                                              ColumnInfo("value", ColumnType.DoubleColumn)), 1)
  private val range = RvRange(startMs = 0, stepMs = 10, endMs = 50)
  private val steps = 0 to 5
  private val numInstances = 9
  private val splitInstances = Set(0, 4, 5) // split across two shards
  private val lhsJobs = 3 // instance i belongs to job i % lhsJobs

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

  // values(step) for the steps present, NaN for the others
  private def makeRv(k: RangeVectorKey, value: Int => Double, present: Int => Boolean): RangeVector = new RangeVector {
    import NoCloseCursor._
    override def key: RangeVectorKey = k
    override def rows(): RangeVectorCursor = steps.iterator.map { s =>
      new TransientRow(range.startMs + s * range.stepMs, if (present(s)) value(s) else Double.NaN)
    }
    override def outputRange: Option[RvRange] = Some(range)
  }

  private def lhsValue(i: Int)(s: Int): Double = 100d * i + s
  private def rhsValue(j: Int)(s: Int): Double = -100d * j - s
  private def lhsTags(i: Int) = Map("job" -> s"job-${i % lhsJobs}", "instance" -> s"inst-$i")

  // lhs series; split ones come as two range vectors, the first half of the steps from one shard and the rest
  // from the other
  private def lhsRvs(keyType: String): Seq[RangeVector] = (0 until numInstances).flatMap { i =>
    if (splitInstances.contains(i)) Seq(
      makeRv(makeKey(keyType, "cpu", lhsTags(i)), lhsValue(i), _ < 3),
      makeRv(makeKey(keyType, "cpu", lhsTags(i)), lhsValue(i), _ >= 3))
    else Seq(makeRv(makeKey(keyType, "cpu", lhsTags(i)), lhsValue(i), _ => true))
  }

  // one rhs series for each of the given jobs
  private def rhsRvs(keyType: String, jobs: Seq[Int]): Seq[RangeVector] =
    jobs.map(j => makeRv(makeKey(keyType, "up", Map("job" -> s"job-$j")), rhsValue(j), _ => true))

  private def run(op: BinaryOperator, keyType: String, rhsJobs: Seq[Int]): Map[Labels, Seq[Double]] = {
    val plan = SetOperatorExec(QueryContext(), dummyDispatcher, Seq(dummyPlan), Seq(dummyPlan), op,
      Some(Seq("job")), Nil, metric, Some(range))
    val lhsRes = QueryResult("id", resultSchema, lhsRvs(keyType))
    val rhsRes = QueryResult("id", resultSchema, rhsRvs(keyType, rhsJobs))
    val result = plan.compose(Observable((lhsRes, 0), (rhsRes, 1)), Task.now(resultSchema),
                              QuerySession(QueryContext(), queryConfig)).toListL.runToFuture.futureValue
    val byKey = result.map(rv => rv.key.labelValues -> rv.rows().map(_.getDouble(1)).toList)
    withClue("one result range vector per distinct set of labels: ") {
      byKey.map(_._1).distinct.size shouldEqual byKey.size
    }
    byKey.toMap
  }

  private type Labels = Map[Utf8Str, Utf8Str]
  private def labels(metricName: String, tags: Map[String, String]): Labels =
    tags.map { case (k, v) => k.utf8 -> v.utf8 } + (metric.utf8 -> metricName.utf8)
  private def allSteps(value: Int => Double): Seq[Double] = steps.map(value)
  private val nans = steps.map(_ => Double.NaN)

  // compares NaN values as equal
  private def assertSameResult(actual: Map[Labels, Seq[Double]], expected: Map[Labels, Seq[Double]]): Unit = {
    actual.keySet shouldEqual expected.keySet
    expected.foreach { case (k, v) =>
      withClue(s"$k: ") { actual(k).map(_.toString) shouldEqual v.map(_.toString) }
    }
  }

  for (keyType <- Seq("partKey", "brMap", "custom")) {
    describe(s"set operators with on(job) and $keyType keys") {
      val instancesOfJobs = (jobs: Set[Int]) => (0 until numInstances).filter(i => jobs.contains(i % lhsJobs))

      it("and should return each lhs series of the matched jobs once, stitched across shards") {
        val expected = instancesOfJobs(Set(0, 1)).map(i => labels("cpu", lhsTags(i)) -> allSteps(lhsValue(i))).toMap
        assertSameResult(run(BinaryOperator.LAND, keyType, Seq(0, 1)), expected)
      }

      it("unless should return each lhs series of the unmatched jobs once, stitched across shards") {
        val expected = instancesOfJobs(Set(1, 2)).map(i => labels("cpu", lhsTags(i)) -> allSteps(lhsValue(i))).toMap
        assertSameResult(run(BinaryOperator.LUnless, keyType, Seq(0)), expected)
      }

      it("or should return every lhs series once, stitched across shards, and rhs values where lhs has none") {
        val lhsExpected = (0 until numInstances).map(i => labels("cpu", lhsTags(i)) -> allSteps(lhsValue(i)))
        // rhs series of jobs present on the lhs have no values, since every lhs series has a value at every step
        val rhsExpected = Seq(0, 1).map(j => labels("up", Map("job" -> s"job-$j")) -> nans) :+
          (labels("up", Map("job" -> "job-7")) -> allSteps(rhsValue(7)))
        assertSameResult(run(BinaryOperator.LOR, keyType, Seq(0, 1, 7)), (lhsExpected ++ rhsExpected).toMap)
      }
    }
  }
}
