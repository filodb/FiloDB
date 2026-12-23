package filodb.coordinator

import scala.concurrent.Await
import scala.concurrent.duration._
import scala.util.{Random, Try}

import akka.actor.Props
import akka.pattern.{ask, AskTimeoutException}
import akka.remote.testkit.{MultiNodeConfig, MultiNodeSpec}
import akka.testkit.ImplicitSender
import akka.util.Timeout
import com.typesafe.config.ConfigFactory

import filodb.core.query.QueryLimitException
import filodb.query.{QueryError, QueryResult}

/**
 * Two nodes in separate JVMs talking over classic Akka remoting, with FiloDB's serializers (Kryo + lz4) and
 * application_test.conf's 10 MiB maximum-frame-size. Separate JVMs keep this independent of whatever other specs in
 * the shared test JVM have done to Akka remoting (e.g. Kamon instrumentation attached mid-run).
 */
object ReplySizeGuardMultiNodeConfig extends MultiNodeConfig {
  val replier = role("replier") // the FiloDB node that runs the plan and replies
  val asker = role("asker")     // a query front end, or the node running the parent plan, which asks

  commonConfig(ConfigFactory.parseString("akka.actor.provider = remote")
    .withFallback(ConfigFactory.parseResources("application_test.conf"))
    .withFallback(ConfigFactory.load("filodb-defaults.conf")))
}

// One class per JVM: sbt-multi-jvm starts a JVM for each; Node1 plays `replier`, Node2 plays `asker`
class ReplySizeGuardRemotingSpecMultiJvmNode1 extends ReplySizeGuardRemotingSpec
class ReplySizeGuardRemotingSpecMultiJvmNode2 extends ReplySizeGuardRemotingSpec

/**
 * End-to-end tests of ReplySizeGuard over real Akka remoting: the replier node answers the asker's ask with a result
 * that is too large for the 10 MiB frame, or one that fits. Verifies that:
 *  - without the guard, Akka drops the oversized reply and the asker's ask times out (the bug being fixed);
 *  - with the guard, the asker gets a QueryLimitException at once instead;
 *  - with the guard and partial results allowed, the asker gets an empty partial result with the reason at once;
 *  - with the guard, a reply that fits is delivered unchanged.
 */
abstract class ReplySizeGuardRemotingSpec extends MultiNodeSpec(ReplySizeGuardMultiNodeConfig)
  with ClusterMultiNodeSpec with ImplicitSender {

  import ReplySizeGuardMultiNodeConfig._
  import ReplySizeGuardSpec._

  override def initialParticipants: Int = roles.size

  // 8 RVs x 200k random samples: ~26 MB before compression; random doubles keep it over 10 MiB after lz4
  private lazy val tooBig = result((1 to 8).map(i => srv(s"m$i", 200000, new Random(i))), id = "too-big")
  private lazy val fits = result((1 to 8).map(i => srv(s"m$i", 20000, new Random(i))), id = "fits")

  /** Asks the replier's actor `name` from this node, as ActorPlanDispatcher does. */
  private def askReplier(name: String, timeout: FiniteDuration): Try[Any] = {
    val ref = Await.result(system.actorSelection(node(replier) / "user" / name).resolveOne(10.seconds), 15.seconds)
    Try(Await.result(ref.ask("query")(Timeout(timeout)), timeout + 5.seconds))
  }

  "A FiloDB node replying over Akka remoting" must {
    "start its responders" in {
      runOn(replier) {
        val guard = AkkaReplySizeGuard(system)
        guard.settings.maxMessageBytes shouldEqual 10L * 1024 * 1024
        system.actorOf(Props(new Responder(tooBig, None)), "unguarded-big")
        system.actorOf(Props(new Responder(tooBig, Some(guard))), "guarded-big")
        system.actorOf(Props(new Responder(fits, Some(guard))), "guarded-fits")
        system.actorOf(Props(new Responder(tooBig, Some(guard), allowPartialResults = true)), "guarded-big-partial")
      }
      enterBarrier("responders-started")
    }

    "without the guard, drop an oversized reply, so the asker's ask times out (the bug)" in {
      runOn(asker) {
        val outcome = askReplier("unguarded-big", 5.seconds)
        outcome.isFailure shouldEqual true
        outcome.failed.get shouldBe an[AskTimeoutException]
      }
      enterBarrier("unguarded-done")
    }

    "with the guard, send a QueryLimitException at once instead" in {
      runOn(asker) {
        val start = System.nanoTime()
        val reply = askReplier("guarded-big", 30.seconds).get
        val elapsedMs = (System.nanoTime() - start) / 1000000
        reply shouldBe a[QueryError]
        val err = reply.asInstanceOf[QueryError]
        err.id shouldEqual "too-big"
        err.t shouldBe a[QueryLimitException]
        err.t.getMessage should include("Try to apply more filters")
        elapsedMs should be < 15000L // nowhere near the 30 s ask timeout
      }
      enterBarrier("guarded-big-done")
    }

    "with the guard and partial results allowed, send an empty partial result with the reason at once" in {
      runOn(asker) {
        val start = System.nanoTime()
        val reply = askReplier("guarded-big-partial", 30.seconds).get
        val elapsedMs = (System.nanoTime() - start) / 1000000
        reply shouldBe a[QueryResult]
        val partial = reply.asInstanceOf[QueryResult]
        partial.id shouldEqual "too-big"
        partial.result shouldBe empty
        partial.mayBePartial shouldEqual true
        partial.partialResultReason.get should include("larger than the 10485760-byte limit")
        elapsedMs should be < 15000L
      }
      enterBarrier("guarded-big-partial-done")
    }

    "with the guard, deliver a reply that fits as before" in {
      runOn(asker) {
        val reply = askReplier("guarded-fits", 30.seconds).get
        reply shouldBe a[QueryResult]
        val qr = reply.asInstanceOf[QueryResult]
        qr.id shouldEqual "fits"
        qr.result.size shouldEqual 8
        qr.result.map(_.rows().size).sum shouldEqual 8 * 20000
      }
      enterBarrier("finished")
    }
  }
}
