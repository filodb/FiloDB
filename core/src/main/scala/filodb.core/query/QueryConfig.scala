package filodb.core.query

import java.util.concurrent.TimeUnit

import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.jdk.CollectionConverters._

import com.typesafe.config.Config
import net.ceedubs.ficus.Ficus._

object QueryConfig {
  val DefaultVectorsLimit = 150
  // scalastyle:off method.length
  def apply(queryConfig: Config): QueryConfig = {
    val askTimeout = queryConfig.as[FiniteDuration]("ask-timeout")
    val staleSampleAfterMs = queryConfig.getDuration("stale-sample-after").toMillis
    val minStepMs = queryConfig.getDuration("min-step").toMillis
    val fastReduceMaxWindows = queryConfig.getInt("fastreduce-max-windows")
    val routingConfig = queryConfig.getConfig("routing")
    val parser = queryConfig.as[String]("parser")
    val translatePromToFilodbHistogram = queryConfig.getBoolean("translate-prom-to-filodb-histogram")
    val enforceResultByteLimit = queryConfig.as[Boolean]("enforce-result-byte-limit")
    val allowPartialResultsMetadataQuery = queryConfig.getBoolean("allow-partial-results-metadataquery")
    val allowPartialResultsRangeQuery = queryConfig.getBoolean("allow-partial-results-rangequery")
    val grpcDenyList = queryConfig.getString("grpc.partitions-deny-list")
    val flightDenyList = queryConfig.getString("grpc.flight.partitions-deny-list")
    val flightAllowList = queryConfig.as[Option[String]]("grpc.flight.partitions-allow-list").getOrElse("")
    val containerOverrides = queryConfig.as[Map[String, Int]]("container-size-overrides")
    val numRvsPerResultMessage = queryConfig.getInt("num-rvs-per-result-message")

    val supportRemoteRawExport = queryConfig.getBoolean("routing.enable-remote-raw-exports")
    val  enableApproximatelyEqualCheckInStitch =
      queryConfig.getBoolean("routing.enable-approximate-equals-in-stitch")
    val maxRemoteRawExportTimeRange =
      FiniteDuration(
        queryConfig.getDuration("routing.max-time-range-remote-raw-export").toMillis, TimeUnit.MILLISECONDS)
    val periodOfUncertaintyMs = queryConfig.getDuration("routing.period-of-uncertainty-ms").toMillis
    val tenantsWithDisabledRemoteStitch : Set[String] =
      queryConfig.getStringList("routing.disabled-remote-stitch-tenants").asScala.toSet
    val stitchDisabledTenantColumn = queryConfig.getString("routing.disabled-remote-stitch-tenant-column-name")
    val useLegacyMetadataRouting = queryConfig.as[Option[Boolean]](
      "routing.use-legacy-metadata-routing").getOrElse(false)
    val enableTimeSplitAggregatePushdown = queryConfig.as[Option[Boolean]](
      "routing.enable-time-split-aggregate-pushdown").getOrElse(false)
    val timeSplitAggregatePushdownTenants: Set[String] =
      if (queryConfig.hasPath("routing.time-split-aggregate-pushdown-tenants"))
        queryConfig.getStringList("routing.time-split-aggregate-pushdown-tenants").asScala.toSet
      else Set.empty

    val rc = RoutingConfig(
      supportRemoteRawExport,
      maxRemoteRawExportTimeRange,
      enableApproximatelyEqualCheckInStitch,
      periodOfUncertaintyMs,
      tenantsWithDisabledRemoteStitch,
      stitchDisabledTenantColumn,
      useLegacyMetadataRouting,
      enableTimeSplitAggregatePushdown,
      timeSplitAggregatePushdownTenants
    )

    val scCachingEnabled = queryConfig.as[Boolean]("single.cluster.cache.enabled")
    val scCacheSize = queryConfig.as[Int]("single.cluster.cache.cache-size")
    val cachingConfig = CachingConfig(scCachingEnabled, scCacheSize)
    val enableLocalDispatch = queryConfig.getBoolean("enable-local-dispatch")
    val labelCardinalityPartKeyScanEnabled =
      queryConfig.as[Option[Boolean]]("label-cardinality-partkey-scan-enabled").getOrElse(false)

    QueryConfig(askTimeout, staleSampleAfterMs, minStepMs, fastReduceMaxWindows, parser, translatePromToFilodbHistogram,
      true, routingConfig.as[Option[String]]("partition_name"),
      routingConfig.as[Option[Long]]("remote.http.timeout"),
      routingConfig.as[Option[String]]("remote.http.endpoint"),
      routingConfig.as[Option[String]]("remote.grpc.endpoint"),
      numRvsPerResultMessage, enforceResultByteLimit,
      allowPartialResultsRangeQuery, allowPartialResultsMetadataQuery,
      parsePartitionList(grpcDenyList),
      parsePartitionList(flightDenyList),
      None,
      containerOverrides, rc, cachingConfig, enableLocalDispatch, labelCardinalityPartKeyScanEnabled,
      parsePartitionList(flightAllowList))
  }

  /**
   * Parses a comma delimited list of partition names into a lower-cased set, dropping empty entries.
   */
  def parsePartitionList(list: String): Set[String] =
    list.split(",").map(_.trim.toLowerCase).filter(_.nonEmpty).toSet
  // scalastyle:on method.length

  import scala.concurrent.duration._
  /**
   * IMPORTANT: Use this for testing only, using this for anything other than testing may yield undesired behavior
   */
  val unitTestingQueryConfig = QueryConfig(askTimeout = 10.seconds,
                                           staleSampleAfterMs = 5.minutes.toMillis,
                                           minStepMs = 1,
                                           fastReduceMaxWindows = 50,
                                           parser = "antlr",
                                           translatePromToFilodbHistogram = true,
                                           partitionName = None,
                                           remoteHttpTimeoutMs = None,
                                           remoteHttpEndpoint = None,
                                           remoteGrpcEndpoint = None,
                                           enforceResultByteLimit = false,
                                           allowPartialResultsRangeQuery = false,
                                           allowPartialResultsMetadataQuery = true,
                                           recordContainerOverrides =
                                             Map("filodb-query-exec-aggregate-large-container" -> 65536,
                                                  "filodb-query-exec-metadataexec"             -> 8192))
}

case class RoutingConfig(
                          supportRemoteRawExport: Boolean                = false,
                          maxRemoteRawExportTimeRange: FiniteDuration    = 3 days,
                          enableApproximatelyEqualCheckInStitch: Boolean = true,
                          periodOfUncertaintyMs: Long                    = (5 minutes).toMillis,
                          tenantsWithDisabledRemoteStitch: Set[String]   = Set.empty,
                          stitchDisabledTenantColumn: String             = "",
                          useLegacyMetadataRouting: Boolean              = false,
                          enableTimeSplitAggregatePushdown: Boolean      = false,
                          timeSplitAggregatePushdownTenants: Set[String] = Set.empty
                        )

case class CachingConfig(
                        singleClusterPlannerCachingEnabled: Boolean = true,
                        singleClusterPlannerCachingSize: Int = 2048
                        )

case class QueryConfig(askTimeout: FiniteDuration,
                       staleSampleAfterMs: Long,
                       minStepMs: Long,
                       fastReduceMaxWindows: Int,
                       parser: String,
                       translatePromToFilodbHistogram: Boolean,
                       fasterRateEnabled: Boolean = true, // deprecated and not used anymore
                       partitionName: Option[String],
                       remoteHttpTimeoutMs: Option[Long],
                       remoteHttpEndpoint: Option[String],
                       remoteGrpcEndpoint: Option[String],
                       numRvsPerResultMessage: Int = 100,
                       enforceResultByteLimit: Boolean = false,
                       allowPartialResultsRangeQuery: Boolean = false,
                       allowPartialResultsMetadataQuery: Boolean = true,
                       grpcPartitionsDenyList: Set[String] = Set.empty,
                       flightPartitionsDenyList: Set[String] = Set.empty,
                       plannerSelector: Option[String] = None,
                       recordContainerOverrides: Map[String, Int] = Map.empty,
                       routingConfig: RoutingConfig               = RoutingConfig(),
                       cachingConfig: CachingConfig               = CachingConfig(),
                       enableLocalDispatch: Boolean = false,
                       labelCardinalityPartKeyScanEnabled: Boolean = false,
                       flightPartitionsAllowList: Set[String] = Set.empty) {

  /**
   * Flight is used for a partition if it is explicitly allow-listed, or if it is not deny-listed
   * (neither by name nor via the "*" wildcard). The allow list takes precedence over the deny list.
   */
  def isFlightEnabledForPartition(partitionName: String): Boolean = {
    val name = partitionName.toLowerCase
    flightPartitionsAllowList.contains(name) ||
      !(flightPartitionsDenyList.contains("*") || flightPartitionsDenyList.contains(name))
  }

  /**
   * gRPC is used for a partition if it is not deny-listed (neither by name nor via the "*" wildcard).
   */
  def isGrpcEnabledForPartition(partitionName: String): Boolean = {
    val name = partitionName.toLowerCase
    !(grpcPartitionsDenyList.contains("*") || grpcPartitionsDenyList.contains(name))
  }
}
