package filodb.coordinator.v2

import com.typesafe.config.ConfigFactory
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import filodb.coordinator.FilodbSettings

class LocalNodeIdentitySpec extends AnyFunSpec with Matchers {

  private def settings(conf: String): FilodbSettings = new FilodbSettings(ConfigFactory.parseString(conf))

  it("should strip the domain from hostnames") {
    LocalNodeIdentity.shortHostname("filodb-raw-tsdb1-5.filodb-raw-tsdb1.ns.svc.cluster.local") shouldEqual
      "filodb-raw-tsdb1-5"
    LocalNodeIdentity.shortHostname("filodb-raw-tsdb1-5") shouldEqual "filodb-raw-tsdb1-5"
  }

  it("should extract the ordinal from stateful set hostnames") {
    LocalNodeIdentity.ordinalFromHostname("filodb-host-0") shouldEqual Some(0)
    LocalNodeIdentity.ordinalFromHostname("filodb-host-10") shouldEqual Some(10)
    LocalNodeIdentity.ordinalFromHostname("filodb-raw-tsdb1-5.filodb-raw-tsdb1.ns.svc.cluster.local") shouldEqual
      Some(5)
    // the digits of tsdb1 are part of the name, not an ordinal
    LocalNodeIdentity.ordinalFromHostname("filodb-raw-tsdb1") shouldEqual None
    LocalNodeIdentity.ordinalFromHostname("my-laptop") shouldEqual None
    LocalNodeIdentity.ordinalFromHostname("") shouldEqual None
  }

  it("should derive the ordinal from the emulated hostname when localhost-ordinal is not set") {
    val s = settings("filodb.cluster-discovery.localhost-hostname = \"filodb-local-p1-1\"")
    LocalNodeIdentity.hostname(s) shouldEqual "filodb-local-p1-1"
    LocalNodeIdentity.ordinal(s) shouldEqual Some(1)
    LocalNodeIdentity.configuredOrdinal(s) shouldEqual Some(1)
  }

  it("should prefer localhost-ordinal over the ordinal of the hostname") {
    val s = settings(
      """filodb.cluster-discovery.localhost-hostname = "filodb-local-p1-1"
        |filodb.cluster-discovery.localhost-ordinal = 0
        |""".stripMargin)
    LocalNodeIdentity.hostname(s) shouldEqual "filodb-local-p1-1"
    LocalNodeIdentity.ordinal(s) shouldEqual Some(0)
    LocalNodeIdentity.configuredOrdinal(s) shouldEqual Some(0)
  }

  it("should not derive a configured ordinal from the machine hostname") {
    LocalNodeIdentity.configuredOrdinal(settings("")) shouldEqual None
  }

  it("should populate the identity from config") {
    val identity = LocalNodeIdentity(settings(
      """filodb.cluster-discovery.localhost-hostname = "filodb-raw-tsdb3-6.domain"
        |filodb.deployment-partition-name = "tsdb3"
        |filodb.cluster-type = "raw"
        |akka.remote.netty.tcp.hostname = "10.1.2.3"
        |akka.remote.netty.tcp.port = 2552
        |""".stripMargin))
    identity.hostname shouldEqual "filodb-raw-tsdb3-6"
    identity.ordinal shouldEqual Some(6)
    identity.partitionName shouldEqual "tsdb3"
    identity.clusterType shouldEqual "raw"
    identity.akkaAddress shouldEqual "10.1.2.3:2552"
    identity.startTimeMs should be > 0L
  }
}
