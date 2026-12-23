package filodb.coordinator.v2

import com.google.protobuf.ByteString
import com.typesafe.scalalogging.StrictLogging
import io.grpc.Status
import io.grpc.stub.StreamObserver

import filodb.coordinator.{FilodbSettings, ShardMapper, ShardMapperV2}
import filodb.core.DatasetRef
import filodb.core.metrics.FilodbMetrics
import filodb.grpc.ClusterServiceGrpc.ClusterServiceImplBase
import filodb.grpc.GrpcClusterService

/**
 * gRPC equivalent of the GetShardMapV2 akka call of the ClusterV2 NewNodeCoordinatorActor. Callers like the query
 * service ask every node of the cluster for its shard map; with gRPC they do not need an akka round trip to resolve
 * the coordinator actor first. Every reply carries the identity of the node, so that a caller which reached a
 * different node than it intended (for example because DNS is broken) can tell, and ignore the reply.
 *
 * Replies are computed from the cluster shard map the node already maintains, so serving them is cheap and does not
 * involve any actor.
 *
 * @param identity       identity of this node
 * @param numNodes       number of nodes in the cluster
 * @param hostNameFormat stateful set hostname format of the cluster nodes
 * @param shardMapperFn  this node's view of the shard status of the cluster, per dataset. A mapper with zero shards
 *                       means the dataset is not set up on this node
 */
class ClusterGrpcService(identity: LocalNodeIdentity,
                         numNodes: Int,
                         hostNameFormat: String,
                         shardMapperFn: DatasetRef => ShardMapper) extends ClusterServiceImplBase with StrictLogging {

  private val requestsCounter = FilodbMetrics.counter("grpc-get-shard-map-requests")

  private val identityProto = GrpcClusterService.NodeIdentity.newBuilder()
    .setHostname(identity.hostname)
    .setOrdinal(identity.ordinal.getOrElse(-1))
    .setPartitionName(identity.partitionName)
    .setClusterType(identity.clusterType)
    .setAkkaAddress(identity.akkaAddress)
    .setStartTimeMs(identity.startTimeMs)
    .build()

  logger.info(s"[ClusterV2] Serving shard map over gRPC as $identity")

  private[v2] def shardMapResponse(dataset: String): GrpcClusterService.GetShardMapResponse = {
    val builder = GrpcClusterService.GetShardMapResponse.newBuilder().setIdentity(identityProto)
    val mapper = shardMapperFn(DatasetRef.fromDotString(dataset))
    if (mapper.numShards > 0) {
      builder.setDatasetFound(true)
        .setNumNodes(numNodes)
        .setNumShards(mapper.numShards)
        .setHostNameFormat(hostNameFormat)
        .setShardState(ByteString.copyFrom(ShardMapperV2.shardMapperBitMapRepresentation(mapper)))
    }
    builder.build()
  }

  override def getShardMap(request: GrpcClusterService.GetShardMapRequest,
                           responseObserver: StreamObserver[GrpcClusterService.GetShardMapResponse]): Unit = {
    try {
      val response = shardMapResponse(request.getDataset)
      requestsCounter.increment(1, Map("dataset" -> request.getDataset,
                                       "datasetFound" -> response.getDatasetFound.toString))
      responseObserver.onNext(response)
      responseObserver.onCompleted()
    } catch { case e: Exception =>
      logger.error(s"[ClusterV2] Error while serving gRPC getShardMap for dataset: ${request.getDataset}", e)
      requestsCounter.increment(1, Map("dataset" -> request.getDataset, "datasetFound" -> "error"))
      responseObserver.onError(Status.INTERNAL.withDescription(e.getMessage).withCause(e).asRuntimeException())
    }
  }
}

object ClusterGrpcService {
  def apply(settings: FilodbSettings, clusterDiscovery: FiloDbClusterDiscovery): ClusterGrpcService =
    new ClusterGrpcService(
      LocalNodeIdentity(settings),
      settings.minNumNodes.getOrElse(0),
      // same default as the GetShardMapV2 reply in local dev environments without a stateful sets hostname format
      settings.hostNameFormat.getOrElse("127.0.0.1"),
      clusterDiscovery.shardMapper)
}
