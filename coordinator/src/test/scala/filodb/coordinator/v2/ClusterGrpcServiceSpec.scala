package filodb.coordinator.v2

import java.util.concurrent.TimeUnit

import akka.actor.ActorRef
import io.grpc.{ManagedChannel, Server, Status, StatusRuntimeException}
import io.grpc.inprocess.{InProcessChannelBuilder, InProcessServerBuilder}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import filodb.coordinator.{IngestionStarted, RecoveryInProgress, ShardMapper, ShardMapperV2}
import filodb.core.DatasetRef
import filodb.grpc.{ClusterServiceGrpc, GrpcClusterService}

class ClusterGrpcServiceSpec extends AnyFunSpec with Matchers with BeforeAndAfterAll {

  private val dataset = DatasetRef("prometheus")
  private val failingDataset = DatasetRef("failing")

  // node 1 of a 2 node cluster with 8 shards: shards 0-3 and 6 are active, 4 is recovering, 5 and 7 unassigned
  private val mapper = new ShardMapper(8)
  (0 to 3).foreach(s => mapper.updateFromEvent(IngestionStarted(dataset, s, ActorRef.noSender)))
  mapper.updateFromEvent(IngestionStarted(dataset, 6, ActorRef.noSender))
  mapper.updateFromEvent(RecoveryInProgress(dataset, 4, ActorRef.noSender, 50))

  private val identity = LocalNodeIdentity("filodb-raw-tsdb1-1", Some(1), "tsdb1", "raw", "10.0.0.1:2552", 1234L)
  private val service = new ClusterGrpcService(identity, 2, "filodb-raw-tsdb1-%s.domain:2552", {
    case `dataset`        => mapper
    case `failingDataset` => throw new IllegalStateException("boom")
    case _                => new ShardMapper(0)
  })

  private val serverName = InProcessServerBuilder.generateName()
  private val server: Server = InProcessServerBuilder.forName(serverName).directExecutor()
    .addService(service).build().start()
  private val channel: ManagedChannel = InProcessChannelBuilder.forName(serverName).directExecutor().build()
  private val stub = ClusterServiceGrpc.newBlockingStub(channel)

  override def afterAll(): Unit = {
    channel.shutdownNow()
    server.shutdownNow().awaitTermination(10, TimeUnit.SECONDS)
  }

  private def getShardMap(ds: String): GrpcClusterService.GetShardMapResponse =
    stub.getShardMap(GrpcClusterService.GetShardMapRequest.newBuilder().setDataset(ds).build())

  it("should return the shard map in the same bitmap layout as ShardMapperV2") {
    val response = getShardMap("prometheus")
    response.getDatasetFound shouldEqual true
    response.getNumNodes shouldEqual 2
    response.getNumShards shouldEqual 8
    response.getHostNameFormat shouldEqual "filodb-raw-tsdb1-%s.domain:2552"
    response.getShardState.toByteArray shouldEqual ShardMapperV2.shardMapperBitMapRepresentation(mapper)
    // 1111 0010
    response.getShardState.toByteArray shouldEqual Array(0xF2.toByte)
  }

  it("should return the identity of the node") {
    val id = getShardMap("prometheus").getIdentity
    id.getHostname shouldEqual "filodb-raw-tsdb1-1"
    id.getOrdinal shouldEqual 1
    id.getPartitionName shouldEqual "tsdb1"
    id.getClusterType shouldEqual "raw"
    id.getAkkaAddress shouldEqual "10.0.0.1:2552"
    id.getStartTimeMs shouldEqual 1234L
  }

  it("should report an unknown dataset as not found, still with the identity of the node") {
    val response = getShardMap("unknown")
    response.getDatasetFound shouldEqual false
    response.getNumShards shouldEqual 0
    response.getShardState.isEmpty shouldEqual true
    response.getIdentity.getHostname shouldEqual "filodb-raw-tsdb1-1"
  }

  it("should report an unknown ordinal as -1") {
    val noOrdinal = new ClusterGrpcService(identity.copy(ordinal = None), 2, "127.0.0.1", _ => mapper)
    noOrdinal.shardMapResponse("prometheus").getIdentity.getOrdinal shouldEqual -1
  }

  it("should fail the call with INTERNAL when the shard map cannot be read") {
    val e = intercept[StatusRuntimeException](getShardMap("failing"))
    e.getStatus.getCode shouldEqual Status.Code.INTERNAL
    e.getStatus.getDescription shouldEqual "boom"
  }
}
