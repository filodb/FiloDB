package filodb.coordinator.v2

import java.lang.management.ManagementFactory
import java.net.InetAddress

import scala.util.Try

import filodb.coordinator.FilodbSettings

/**
 * Who this node believes it is, derived only from its own environment: the hostname of the machine (the pod name
 * in a k8s stateful set) and its config. It does not depend on how other nodes or clients address it, which is
 * what makes it useful to detect a caller reaching the wrong node, for example when DNS is broken.
 *
 * @param hostname      short hostname, without the domain
 * @param ordinal       ordinal of the node in the cluster; it decides the shards the node owns
 * @param partitionName deployment partition the node is configured for, e.g. tsdb1
 * @param clusterType   type of the cluster the node is configured for, e.g. raw
 * @param akkaAddress   host:port the node advertises for akka remoting
 * @param startTimeMs   start time of this process
 */
final case class LocalNodeIdentity(hostname: String,
                                   ordinal: Option[Int],
                                   partitionName: String,
                                   clusterType: String,
                                   akkaAddress: String,
                                   startTimeMs: Long)

object LocalNodeIdentity {

  private val OrdinalSuffix = "-(\\d+)$".r.unanchored

  def shortHostname(hostname: String): String =
    if (hostname.contains(".")) hostname.substring(0, hostname.indexOf('.')) else hostname

  /**
   * Hostname of this node: `cluster-discovery.localhost-hostname` if configured, else the machine hostname.
   */
  def hostname(settings: FilodbSettings): String =
    shortHostname(settings.localhostHostname.getOrElse(InetAddress.getLocalHost.getHostName))

  /**
   * Extracts the ordinal at the end of a k8s stateful set hostname such as filodb-host-0 or filodb-host-10.
   */
  def ordinalFromHostname(hostname: String): Option[Int] =
    shortHostname(hostname) match {
      case OrdinalSuffix(ordinal) => Try(Integer.parseInt(ordinal)).toOption
      case _                      => None
    }

  /**
   * Ordinal set explicitly through config, either directly or through the emulated hostname. Unlike
   * `FiloDbClusterDiscovery.ordinalOfLocalhost`, it never looks at the machine hostname.
   */
  def configuredOrdinal(settings: FilodbSettings): Option[Int] =
    settings.localhostOrdinal.orElse(settings.localhostHostname.flatMap(ordinalFromHostname))

  /**
   * The ordinal this node owns shards for: `cluster-discovery.localhost-ordinal` if configured, else extracted
   * from the hostname.
   */
  def ordinal(settings: FilodbSettings): Option[Int] =
    settings.localhostOrdinal.orElse(ordinalFromHostname(hostname(settings)))

  def apply(settings: FilodbSettings): LocalNodeIdentity = {
    val akkaHost = Try(settings.allConfig.getString("akka.remote.netty.tcp.hostname")).getOrElse("")
    val akkaPort = Try(settings.allConfig.getInt("akka.remote.netty.tcp.port")).getOrElse(0)
    LocalNodeIdentity(
      // only reported, so a hostname lookup failure (when the ordinal is configured) must not fail the startup
      hostname = Try(hostname(settings)).getOrElse("unknown"),
      ordinal = Try(ordinal(settings)).toOption.flatten,
      partitionName = settings.config.getString("deployment-partition-name"),
      clusterType = settings.config.getString("cluster-type"),
      akkaAddress = s"$akkaHost:$akkaPort",
      startTimeMs = ManagementFactory.getRuntimeMXBean.getStartTime)
  }
}
