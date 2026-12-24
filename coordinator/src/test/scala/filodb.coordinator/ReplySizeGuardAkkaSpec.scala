package filodb.coordinator

import scala.util.{Random, Try}

import akka.actor.{ActorSystem, ExtendedActorSystem}
import akka.serialization.SerializationExtension
import akka.testkit.{TestKit, TestProbe}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import filodb.core.query._
import filodb.core.query.NoCloseCursor.NoCloseCursor
import filodb.memory.format.ZeroCopyUTF8String._
import filodb.query.{QueryError, QueryResult}

/**
 * ReplySizeGuard with a real actor system's serializer (FiloDB's Kryo + lz4) and application_test.conf's 10 MiB
 * maximum-frame-size. Verifies that:
 *  - the Akka settings read the test frame size;
 *  - AkkaReplySizeGuard.destination tells an actor in another actor system (a destination) from a local one (none);
 *  - a result whose serialized size is over the frame is replaced by a QueryError, and that error is small;
 *  - the same oversized result sent to a local actor is left alone;
 *  - a result that fits is sent unchanged, even when it is measured;
 *  - the decision uses the compressed size: a result estimated over the frame but compressing under it is sent.
 * Nothing is sent between actor systems here; the end-to-end tests over Akka remoting are in the multi-jvm
 * ReplySizeGuardRemotingSpec.
 */
class ReplySizeGuardAkkaSpec extends AnyFunSpec with Matchers with BeforeAndAfterAll {
  import ReplySizeGuardSpec._

  private val system = ActorSystem("node", testConfig(
    """akka.actor.provider = "remote"
      |akka.remote.netty.tcp.hostname = "127.0.0.1"
      |akka.remote.netty.tcp.port = 0""".stripMargin))

  override def afterAll(): Unit = {
    TestKit.shutdownActorSystem(system)
    super.afterAll()
  }

  private val guard = AkkaReplySizeGuard(system)
  private val serialization = SerializationExtension(system)
  private def serializedBytes(msg: AnyRef): Long = serialization.serialize(msg).get.length.toLong
  private def estimatedBytes(qr: QueryResult): Long =
    qr.result.collect { case s: SerializableRangeVector => s.estimatedSerializedBytes }.sum

  // a reply leaving this process, e.g. to a query front end's actor system
  private val remote = Some("akka.tcp://caller@127.0.0.1:2599")

  // 8 RVs x 200k random samples: ~26 MB before compression; random doubles keep it over 10 MiB after lz4
  private val tooBig = result((1 to 8).map(i => srv(s"m$i", 200000, new Random(i))), id = "too-big")
  private val fits = result((1 to 8).map(i => srv(s"m$i", 20000, new Random(i))), id = "fits")

  describe("ReplySizeGuard with Akka's serializer") {
    it("reads the 10 MiB test frame") {
      guard.settings.enabled shouldEqual true
      guard.settings.maxMessageBytes shouldEqual 10L * 1024 * 1024
    }

    it("gives a destination for an actor in another actor system, and none for a local one") {
      val remoteRef = system.asInstanceOf[ExtendedActorSystem].provider
        .resolveActorRef("akka.tcp://caller@127.0.0.1:2599/user/asker")
      AkkaReplySizeGuard.destination(remoteRef) shouldEqual Some("akka.tcp://caller@127.0.0.1:2599")
      AkkaReplySizeGuard.destination(TestProbe()(system).ref) shouldEqual None
    }

    it("fails a result whose serialized size is over the frame, and the error itself is small") {
      serializedBytes(tooBig) should be > guard.settings.maxMessageBytes // precondition: Akka would drop it
      val checked = guard.check(tooBig, remote, "TestPlan")
      checked shouldBe a[QueryError]
      checked.asInstanceOf[QueryError].t shouldBe a[QueryLimitException]
      serializedBytes(checked) should be < 64L * 1024
    }

    it("sends the same oversized result unchanged to a local actor") {
      val local = AkkaReplySizeGuard.destination(TestProbe()(system).ref)
      guard.check(tooBig, local, "TestPlan") shouldBe theSameInstanceAs(tooBig)
    }

    it("sends a result that fits unchanged, even when it is measured") {
      val strict = new ReplySizeGuard(guard.settings.copy(estimateThresholdFraction = 0.0),
                                      (m: AnyRef) => Try(serializedBytes(m)))
      serializedBytes(fits) should be < guard.settings.maxPayloadBytes
      strict.check(fits, remote, "TestPlan") shouldBe theSameInstanceAs(fits)
    }

    it("decides on the compressed size: a result estimated over the frame can still be sent") {
      // Sequential timestamps and a constant value compress well: estimated over the frame, sent well under it
      val key = CustomRangeVectorKey(Map("__name__".utf8 -> "flat".utf8))
      val compressible = result((1 to 8).map { _ =>
        val it = Iterator.tabulate(200000)(j => new TransientRow(1600000000000L + j * 10000L, 1.0))
        SerializedRangeVector(IteratorBackedRangeVector(key, NoCloseCursor(it), None), columns, QueryStats())
      })
      estimatedBytes(compressible) should be > guard.settings.maxMessageBytes
      serializedBytes(compressible) should be < guard.settings.maxPayloadBytes
      guard.check(compressible, remote, "TestPlan") shouldBe theSameInstanceAs(compressible)
    }
  }
}
