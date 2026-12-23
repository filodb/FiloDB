package filodb.coordinator

import akka.actor.{ActorRef, ActorSystem}
import akka.serialization.SerializationExtension
import com.typesafe.config.{Config, ConfigFactory}

/**
 * [[ReplySizeGuard]] for replies sent over classic Akka remoting, as [[QueryActor]] does.
 *
 * Akka remoting discards any message larger than `akka.remote.netty.tcp.maximum-frame-size`, and only the sender
 * logs it (`OversizedPayloadException`, "Discarding oversized payload"). The receiver is never told, so the asking
 * side waits until its ask times out and the user gets a timeout with no reason. A guard made here measures replies
 * with the actor system's own serializer (Kryo + lz4 in FiloDB), i.e. exactly what Akka checks against the frame
 * size, so it only replaces replies that Akka would have dropped anyway.
 */
object AkkaReplySizeGuard {
  val ConfigPath = "filodb.query.reply-size-check"
  val FrameSizePath = "akka.remote.netty.tcp.maximum-frame-size"

  // Same as filodb-defaults.conf, for configs that don't include the block
  private val Defaults = ConfigFactory.parseString(
    """enabled = true
      |estimate-threshold-fraction = 0.5
      |envelope-margin = 4 KiB""".stripMargin)

  /**
   * The guard's settings, read from the full (root) config: the limit is `akka.remote.netty.tcp.maximum-frame-size`,
   * the rest comes from `filodb.query.reply-size-check`. The check is disabled when it is switched off, or when that
   * frame size isn't configured, since there is no limit to check.
   */
  def settings(rootConfig: Config): ReplySizeGuardSettings = {
    val c = (if (rootConfig.hasPath(ConfigPath)) rootConfig.getConfig(ConfigPath) else ConfigFactory.empty())
      .withFallback(Defaults)
    val hasFrame = rootConfig.hasPath(FrameSizePath)
    ReplySizeGuardSettings(
      enabled = c.getBoolean("enabled") && hasFrame,
      maxMessageBytes = if (hasFrame) rootConfig.getBytes(FrameSizePath) else Long.MaxValue,
      envelopeMarginBytes = c.getBytes("envelope-margin"),
      estimateThresholdFraction = c.getDouble("estimate-threshold-fraction"))
  }

  /**
   * A guard for `system`: its settings come from the system's config, and it measures replies with the system's
   * serializer.
   *
   * @param onMeasured called with the serialized size (bytes) and the time measuring took (nanoseconds)
   */
  def apply(system: ActorSystem, onMeasured: (Long, Long) => Unit = (_, _) => ()): ReplySizeGuard = {
    val serialization = SerializationExtension(system)
    new ReplySizeGuard(settings(system.settings.config),
      (msg: AnyRef) => serialization.serialize(msg).map(_.length.toLong), onMeasured)
  }

  /**
   * The destination to pass to [[ReplySizeGuard.check]] for a reply to `ref`: its address when it's in another actor
   * system, so the reply goes over remoting; None when it's local, so the reply is passed in memory.
   */
  def destination(ref: ActorRef): Option[String] =
    Some(ref.path.address).filter(_.hasGlobalScope).map(_.toString)
}
