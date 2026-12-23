package filodb.coordinator

import scala.util.{Failure, Random, Success, Try}

import akka.actor.Actor
import com.typesafe.config.{Config, ConfigFactory}
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import filodb.core.binaryrecord2.RecordContainer
import filodb.core.metadata.Column.ColumnType
import filodb.core.query._
import filodb.core.query.NoCloseCursor.NoCloseCursor
import filodb.memory.format.ZeroCopyUTF8String._
import filodb.query.{QueryError, QueryResponse, QueryResult}

/** Test helpers shared by the ReplySizeGuard specs (including the multi-jvm ReplySizeGuardRemotingSpec). */
object ReplySizeGuardSpec {
  val columns = Seq(ColumnInfo("timestamp", ColumnType.TimestampColumn), ColumnInfo("value", ColumnType.DoubleColumn))
  val resultSchema = ResultSchema(columns, 1)

  /** A serialized range vector with `rows` random samples (random doubles don't compress, unlike timestamps). */
  def srv(name: String, rows: Int, rand: Random = new Random(42)): SerializedRangeVector = {
    val key = CustomRangeVectorKey(Map("__name__".utf8 -> name.utf8))
    val it = Iterator.tabulate(rows)(i => new TransientRow(1600000000000L + i * 10000L, rand.nextDouble()))
    SerializedRangeVector(IteratorBackedRangeVector(key, NoCloseCursor(it), None), columns, QueryStats())
  }

  def result(rvs: Seq[RangeVector], id: String = "q-1"): QueryResult = QueryResult(id, resultSchema, rvs)

  /** `n` vectors built with one RecordBuilder, so they share record containers, as ExecPlan builds a plan's result. */
  def sharedSrvs(n: Int, rows: Int): Seq[SerializedRangeVector] = {
    val builder = SerializedRangeVector.newBuilder()
    val recSchema = SerializedRangeVector.toSchema(columns)
    (1 to n).map { i =>
      val key = CustomRangeVectorKey(Map("__name__".utf8 -> s"m$i".utf8))
      val rand = new Random(i)
      val it = Iterator.tabulate(rows)(j => new TransientRow(1600000000000L + j * 10000L, rand.nextDouble()))
      SerializedRangeVector(IteratorBackedRangeVector(key, NoCloseCursor(it), None), builder, recSchema, "test",
                            QueryStats())
    }
  }

  /** Bytes of the distinct record containers behind `rvs`, each counted once (by identity). */
  def distinctContainerBytes(rvs: Seq[SerializedRangeVector]): Long = {
    val seen = java.util.Collections.newSetFromMap(new java.util.IdentityHashMap[RecordContainer, java.lang.Boolean]())
    rvs.flatMap(_.containersIterator).filter(seen.add).map(_.numBytes.toLong).sum
  }

  /** Config as FiloDB nodes see it in tests: application_test.conf (10 MiB frame) over filodb-defaults.conf. */
  def testConfig(overrides: String = ""): Config =
    ConfigFactory.parseString(overrides)
      .withFallback(ConfigFactory.parseResources("application_test.conf"))
      .withFallback(ConfigFactory.load("filodb-defaults.conf"))
      .resolve()

  /** Replies to "query" with `reply`, passed through `guard` when one is given, as QueryActor does. */
  class Responder(reply: QueryResponse, guard: Option[ReplySizeGuard],
                  allowPartialResults: Boolean = false) extends Actor {
    def receive: Receive = {
      case "query" =>
        val replyTo = sender()
        replyTo ! guard.map(_.check(reply, AkkaReplySizeGuard.destination(replyTo), "TestPlan", allowPartialResults))
          .getOrElse(reply)
    }
  }
}

/**
 * Unit tests of ReplySizeGuard's decision logic. Verifies that:
 *  - replies delivered in-process (no destination) are never checked or measured;
 *  - replies whose estimate is well below the limit are sent without being measured, and the estimate counts
 *    shared record containers once, plus the keys, and stops summing once it reaches the measuring threshold;
 *  - replies that are measured are sent unchanged when they fit, up to the limit itself;
 *  - a reply over the limit becomes a QueryError with a QueryLimitException that keeps the query id and stats, or,
 *    when the query allows partial results, an empty partial result giving the reason;
 *  - errors pass through, and nothing changes when the check is disabled or a reply can't be measured;
 *  - each measurement is reported, and only when one is made;
 *  - the settings are read correctly from config, including the defaults and the off switch.
 * The real serializer is tested in ReplySizeGuardAkkaSpec, and replies over Akka remoting in
 * ReplySizeGuardRemotingSpec.
 */
class ReplySizeGuardSpec extends AnyFunSpec with Matchers {
  import ReplySizeGuardSpec._

  // where a reply goes: another process (checked), or delivered in-process (not checked)
  private val remote = Some("akka.tcp://filo-standalone@10.0.0.1:2552")
  private val local = None

  /** A guard whose measured size is given, and which counts how often it measured. */
  private class Fixture(settings: ReplySizeGuardSettings, measured: Try[Long]) {
    var measureCalls = 0
    var reported = List.empty[(Long, Long)] // (bytes, nanos) passed to onMeasured
    val guard = new ReplySizeGuard(settings, (_: AnyRef) => { measureCalls += 1; measured },
                                   (bytes, nanos) => reported = (bytes, nanos) :: reported)
  }

  // payload limit 900 bytes, replies estimated below 500 bytes aren't measured
  private val small = ReplySizeGuardSettings(enabled = true, maxMessageBytes = 1000, envelopeMarginBytes = 100,
                                             estimateThresholdFraction = 0.5)
  // threshold 0: every reply to a remote actor is measured
  private val alwaysMeasure = small.copy(estimateThresholdFraction = 0.0)

  describe("ReplySizeGuard") {
    it("passes replies to local actors through unchanged, without measuring them") {
      val f = new Fixture(alwaysMeasure, Success(1000000L))
      val qr = result(Seq(srv("m", 10)))
      f.guard.check(qr, local, "Plan") shouldBe theSameInstanceAs(qr)
      f.measureCalls shouldEqual 0
    }

    it("doesn't measure a reply whose estimated size is well below the frame") {
      val f = new Fixture(small.copy(maxMessageBytes = 1L << 30), Success(Long.MaxValue))
      val qr = result(Seq(srv("m", 10)))
      f.guard.check(qr, remote, "Plan") shouldBe theSameInstanceAs(qr)
      f.measureCalls shouldEqual 0
    }

    it("measures a reply whose estimate is near the frame, and sends it when it fits") {
      val f = new Fixture(alwaysMeasure, Success(900L)) // exactly the payload limit
      val qr = result(Seq(srv("m", 10)))
      f.guard.check(qr, remote, "Plan") shouldBe theSameInstanceAs(qr)
      f.measureCalls shouldEqual 1
    }

    it("replaces a reply that doesn't fit with a QueryError carrying a QueryLimitException") {
      val f = new Fixture(alwaysMeasure, Success(901L))
      val qr = result(Seq(srv("m", 10)), id = "query-42")
      val checked = f.guard.check(qr, remote, "LocalPartitionReduceAggregateExec")
      checked shouldBe a[QueryError]
      val err = checked.asInstanceOf[QueryError]
      err.id shouldEqual "query-42"
      err.queryStats shouldBe theSameInstanceAs(qr.queryStats) // stats still reach the caller
      err.t shouldBe a[QueryLimitException]
      err.t.asInstanceOf[QueryLimitException].queryId shouldEqual "query-42"
      err.t.getMessage should include("901 bytes")
      err.t.getMessage should include("1000-byte limit")
      err.t.getMessage should include("Try to apply more filters")
    }

    it("replies with an empty partial result giving the reason when the query allows partial results") {
      val f = new Fixture(alwaysMeasure, Success(901L))
      val qr = result(Seq(srv("m", 10)), id = "query-43")
      val checked = f.guard.check(qr, remote, "LabelValuesExec", allowPartialResults = true)
      checked shouldBe a[QueryResult]
      val partial = checked.asInstanceOf[QueryResult]
      partial.id shouldEqual "query-43"
      partial.result shouldBe empty
      partial.mayBePartial shouldEqual true
      partial.partialResultReason.get should include("Result may be partial")
      partial.partialResultReason.get should include("901 bytes")
      partial.queryStats shouldBe theSameInstanceAs(qr.queryStats)
      partial.warnings shouldBe theSameInstanceAs(qr.warnings)
    }

    it("passes a result that fits through unchanged even when the query allows partial results") {
      val f = new Fixture(alwaysMeasure, Success(900L))
      val qr = result(Seq(srv("m", 10)))
      f.guard.check(qr, remote, "Plan", allowPartialResults = true) shouldBe theSameInstanceAs(qr)
    }

    it("reports each measurement, and only when it measures") {
      val measured = new Fixture(alwaysMeasure, Success(123L))
      measured.guard.check(result(Seq(srv("m", 10))), remote, "Plan")
      measured.reported.map(_._1) shouldEqual List(123L)
      measured.reported.head._2 should be >= 0L

      val skipped = new Fixture(small.copy(maxMessageBytes = 1L << 30), Success(123L))
      skipped.guard.check(result(Seq(srv("m", 10))), remote, "Plan")
      skipped.reported shouldBe empty

      val failed = new Fixture(alwaysMeasure, Failure(new IllegalStateException("cannot serialize")))
      failed.guard.check(result(Seq(srv("m", 10))), remote, "Plan")
      failed.reported shouldBe empty
    }

    it("estimates shared record containers once, plus the keys, without walking rows") {
      val rvs = sharedSrvs(20, 1000)
      val distinct = distinctContainerBytes(rvs)
      // precondition: the vectors do share containers, so counting per vector would count them more than once
      rvs.map(_.containersIterator.map(_.numBytes.toLong).sum).sum should be > distinct
      val guard = new ReplySizeGuard(small.copy(maxMessageBytes = 1L << 30, estimateThresholdFraction = 1.0),
                                     (_: AnyRef) => Success(0L))
      guard.estimatedBytes(result(rvs)) shouldEqual Some(distinct + rvs.map(_.key.keySize.toLong).sum)
    }

    it("measures a reply whose estimate reaches the threshold, and not one just under it") {
      val qr = result(sharedSrvs(5, 1000))
      val estimate = new ReplySizeGuard(small.copy(maxMessageBytes = 1L << 30, estimateThresholdFraction = 1.0),
                                        (_: AnyRef) => Success(0L)).estimatedBytes(qr).get
      val at = new Fixture(small.copy(maxMessageBytes = estimate, estimateThresholdFraction = 1.0), Success(1L))
      at.guard.check(qr, remote, "Plan")
      at.measureCalls shouldEqual 1
      val above = new Fixture(small.copy(maxMessageBytes = estimate + 1, estimateThresholdFraction = 1.0), Success(1L))
      above.guard.check(qr, remote, "Plan")
      above.measureCalls shouldEqual 0
    }

    it("stops summing once the estimate reaches the measuring threshold") {
      val rvs = (1 to 10).map(i => srv(s"m$i", 1000, new Random(i)))   // separate builders: no shared containers
      val notEstimable = IteratorBackedRangeVector(CustomRangeVectorKey(Map.empty), NoCloseCursor(Iterator.empty), None)
      val full = new ReplySizeGuard(small.copy(maxMessageBytes = 1L << 30, estimateThresholdFraction = 1.0),
                                    (_: AnyRef) => Success(0L))
      val first = full.estimatedBytes(result(rvs.take(1))).get
      full.estimatedBytes(result(rvs)).get should be > first
      // threshold = the first vector's size: the sum stops right after it, and never reaches the vector it can't size
      val early = new ReplySizeGuard(small.copy(maxMessageBytes = first, estimateThresholdFraction = 1.0),
                                     (_: AnyRef) => Success(0L))
      early.estimatedBytes(result(rvs)) shouldEqual Some(first)
      early.estimatedBytes(result(rvs.take(1) :+ notEstimable)) shouldEqual Some(first)
      full.estimatedBytes(result(rvs.take(1) :+ notEstimable)) shouldEqual None
    }

    it("measures a reply when one of its range vectors can't estimate its size") {
      val f = new Fixture(small.copy(maxMessageBytes = 1L << 30, estimateThresholdFraction = 1.0), Success(10L))
      val notSerializable = IteratorBackedRangeVector(CustomRangeVectorKey(Map.empty), NoCloseCursor(Iterator.empty),
                                                      None)
      val qr = result(Seq(srv("m", 1), notSerializable))
      f.guard.check(qr, remote, "Plan") shouldBe theSameInstanceAs(qr)
      f.measureCalls shouldEqual 1
    }

    it("leaves errors alone") {
      val f = new Fixture(alwaysMeasure, Success(Long.MaxValue))
      val err: QueryResponse = QueryError("q", QueryStats(), new RuntimeException("boom"))
      f.guard.check(err, remote, "Plan") shouldBe theSameInstanceAs(err)
      f.measureCalls shouldEqual 0
    }

    it("does nothing when disabled") {
      val f = new Fixture(alwaysMeasure.copy(enabled = false), Success(Long.MaxValue))
      val qr = result(Seq(srv("m", 10)))
      f.guard.check(qr, remote, "Plan") shouldBe theSameInstanceAs(qr)
      f.measureCalls shouldEqual 0
    }

    it("sends the reply unchanged when it can't be measured") {
      val f = new Fixture(alwaysMeasure, Failure(new IllegalStateException("cannot serialize")))
      val qr = result(Seq(srv("m", 10)))
      f.guard.check(qr, remote, "Plan") shouldBe theSameInstanceAs(qr)
    }
  }

  describe("ReplySizeGuardSettings") {
    it("reads the frame size from Akka's remoting config and the rest from filodb.query.reply-size-check") {
      val s = AkkaReplySizeGuard.settings(testConfig())
      s.enabled shouldEqual true
      s.maxMessageBytes shouldEqual 10L * 1024 * 1024 // application_test.conf
      s.envelopeMarginBytes shouldEqual 4L * 1024
      s.estimateThresholdFraction shouldEqual 0.5
      s.maxPayloadBytes shouldEqual s.maxMessageBytes - s.envelopeMarginBytes
      s.estimateThresholdBytes shouldEqual s.maxMessageBytes / 2
    }

    it("uses the production frame size from filodb-defaults.conf") {
      AkkaReplySizeGuard.settings(ConfigFactory.load("filodb-defaults.conf"))
        .maxMessageBytes shouldEqual 18L * 1024 * 1024
    }

    it("can be switched off") {
      AkkaReplySizeGuard.settings(testConfig("filodb.query.reply-size-check.enabled = false"))
        .enabled shouldEqual false
    }

    it("is off when classic remoting has no frame size configured") {
      val noFrame = ConfigFactory.parseString("filodb.query.reply-size-check.enabled = true")
      AkkaReplySizeGuard.settings(noFrame).enabled shouldEqual false
    }

    it("falls back to the defaults when the reply-size-check block is missing") {
      val s = AkkaReplySizeGuard.settings(
        ConfigFactory.parseString("akka.remote.netty.tcp.maximum-frame-size = 1 MiB"))
      s.enabled shouldEqual true
      s.maxMessageBytes shouldEqual 1024L * 1024
      s.envelopeMarginBytes shouldEqual 4L * 1024
      s.estimateThresholdFraction shouldEqual 0.5
    }

    it("rejects a threshold fraction outside 0..1") {
      an[IllegalArgumentException] should be thrownBy small.copy(estimateThresholdFraction = 1.5)
    }
  }
}
