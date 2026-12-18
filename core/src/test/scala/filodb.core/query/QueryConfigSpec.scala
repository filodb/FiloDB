package filodb.core.query

import com.typesafe.config.ConfigFactory
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import filodb.core.GlobalConfig

class QueryConfigSpec extends AnyFunSpec with Matchers {

  private def queryConfigWith(flightDeny: String, flightAllow: String, grpcDeny: String = ""): QueryConfig = {
    val conf = ConfigFactory.parseString(
      s"""
         |grpc.partitions-deny-list = "$grpcDeny"
         |grpc.flight.partitions-deny-list = "$flightDeny"
         |grpc.flight.partitions-allow-list = "$flightAllow"
         |""".stripMargin)
      .withFallback(GlobalConfig.defaultFiloConfig.getConfig("query"))
    QueryConfig(conf)
  }

  it("should parse partition lists trimming, lower-casing and dropping empty entries") {
    QueryConfig.parsePartitionList("") shouldEqual Set.empty
    QueryConfig.parsePartitionList(" CellA , cellB,, ") shouldEqual Set("cella", "cellb")
  }

  it("should default to flight disabled for all partitions with empty allow list") {
    val qc = QueryConfig(GlobalConfig.defaultFiloConfig.getConfig("query"))
    qc.flightPartitionsDenyList shouldEqual Set("*")
    qc.flightPartitionsAllowList shouldEqual Set.empty
    qc.isFlightEnabledForPartition("anyCell") shouldEqual false
    qc.isGrpcEnabledForPartition("anyCell") shouldEqual true
  }

  it("should enable flight only for allow-listed partitions when deny list is *") {
    val qc = queryConfigWith("*", "CellA, cellB")
    qc.isFlightEnabledForPartition("cellA") shouldEqual true
    qc.isFlightEnabledForPartition("CELLB") shouldEqual true
    qc.isFlightEnabledForPartition("cellC") shouldEqual false
  }

  it("should let allow list take precedence over an explicit deny by name") {
    val qc = queryConfigWith("cellA, cellC", "cellA")
    qc.isFlightEnabledForPartition("cellA") shouldEqual true
    qc.isFlightEnabledForPartition("cellC") shouldEqual false
    qc.isFlightEnabledForPartition("cellD") shouldEqual true
  }

  it("should honor grpc deny list") {
    queryConfigWith("*", "", grpcDeny = "*").isGrpcEnabledForPartition("cellA") shouldEqual false
    val qc = queryConfigWith("*", "", grpcDeny = "CellA")
    qc.isGrpcEnabledForPartition("cella") shouldEqual false
    qc.isGrpcEnabledForPartition("cellB") shouldEqual true
  }
}
