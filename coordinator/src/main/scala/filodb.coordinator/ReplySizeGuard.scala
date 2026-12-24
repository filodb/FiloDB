package filodb.coordinator

import scala.util.{Failure, Success, Try}

import com.typesafe.scalalogging.StrictLogging

import filodb.core.binaryrecord2.RecordContainer
import filodb.core.query.{QueryLimitException, ResultSchema, SerializableRangeVector, SerializedRangeVector}
import filodb.query.{QueryError, QueryResponse, QueryResult}

/**
 * Settings for [[ReplySizeGuard]].
 *
 * @param enabled                   when false, every reply is passed through unchanged
 * @param maxMessageBytes           the transport's maximum message size
 * @param envelopeMarginBytes       room left in that limit for what the transport adds around the serialized reply
 * @param estimateThresholdFraction replies whose estimated size is below this fraction of the limit are sent without
 *                                  being measured; only larger ones pay for an extra serialization
 */
final case class ReplySizeGuardSettings(enabled: Boolean,
                                        maxMessageBytes: Long,
                                        envelopeMarginBytes: Long,
                                        estimateThresholdFraction: Double) {
  require(estimateThresholdFraction >= 0 && estimateThresholdFraction <= 1,
    s"estimate-threshold-fraction must be between 0 and 1, was $estimateThresholdFraction")

  /** Largest serialized reply that still fits in one message once the transport adds its envelope. */
  val maxPayloadBytes: Long = maxMessageBytes - envelopeMarginBytes

  /** Replies with an estimated size below this are not measured. */
  val estimateThresholdBytes: Long = (maxMessageBytes * estimateThresholdFraction).toLong
}

/**
 * Stops query results that are too large for the transport's maximum message size from being sent.
 *
 * Runs just before a [[QueryResult]] is sent to a caller in another process. If the result, measured exactly as the
 * transport would send it, won't fit in one message, it is replaced, so the caller hears at once and with the reason:
 *  - by a [[QueryError]] carrying a [[QueryLimitException]], reported like any other query error, or
 *  - when the query allows partial results, by an empty partial result giving the reason.
 *
 * Replies delivered in-process have no size limit and are never checked. The cheap size estimate is only used to skip
 * measuring small results; the decision itself uses the measured size, so results that fit are unaffected.
 * See [[AkkaReplySizeGuard]] for the Akka remoting setup used by [[QueryActor]].
 *
 * @param settings   the message size limit and thresholds
 * @param measure    returns the size of a reply in bytes, as the transport would send it
 * @param onMeasured called after each measurement with the reply's size in bytes and the time measuring took in
 *                   nanoseconds, e.g. to record metrics
 */
final class ReplySizeGuard(val settings: ReplySizeGuardSettings,
                           measure: AnyRef => Try[Long],
                           onMeasured: (Long, Long) => Unit = (_, _) => ()) extends StrictLogging {

  /**
   * Returns the response to send: `response` itself, or a replacement if it is a [[QueryResult]] too large for one
   * message:
   *  - when the query allows partial results, an empty partial result whose reason says the result was too large;
   *  - otherwise a [[QueryError]] with a [[QueryLimitException]].
   *
   * @param destination         where the reply goes, when it leaves this process (used in the log line); None when it
   *                            is delivered in-process, which has no size limit, so it isn't checked
   * @param planName            used only in the log line, to say which plan produced the result
   * @param allowPartialResults the query's `plannerParams.allowPartialResults`
   */
  def check(response: QueryResponse, destination: Option[String], planName: String,
            allowPartialResults: Boolean = false): QueryResponse = response match {
    case qr: QueryResult if settings.enabled && destination.isDefined =>
      val estimate = estimatedBytes(qr)
      if (estimate.exists(_ < settings.estimateThresholdBytes)) qr
      else {
        val startNs = System.nanoTime()
        val measured = measure(qr)
        measured.foreach(bytes => onMeasured(bytes, System.nanoTime() - startNs))
        measured match {
          case Success(bytes) if bytes > settings.maxPayloadBytes =>
            oversized(qr, bytes, estimate, destination.get, planName, allowPartialResults)
          case Success(_) => qr
          case Failure(e) =>
            // Leave the reply alone: the transport will hit the same serialization error and handle it as today.
            logger.warn(s"Could not measure reply size for queryId=${qr.id} plan=$planName; sending it unchecked", e)
            qr
        }
      }
    case other => other
  }

  /**
   * A cheap estimate of the reply's serialized size, or None if some vector can't estimate its size (then the reply
   * is measured). It never walks rows:
   *  - for a SerializedRangeVector, it adds the bytes of its record containers, each container counted once (vectors
   *    built together share containers, and Kryo writes a shared container once), plus the vector's key;
   *  - other vectors (scalars, Arrow) use their own estimate.
   * It stops as soon as the total reaches the measuring threshold, since the reply will be measured anyway; the result
   * is then a lower bound.
   */
  private[coordinator] def estimatedBytes(qr: QueryResult): Option[Long] = {
    val seen = java.util.Collections.newSetFromMap(new java.util.IdentityHashMap[RecordContainer, java.lang.Boolean]())
    var total = 0L
    var estimable = true
    val it = qr.result.iterator
    while (estimable && it.hasNext && total < settings.estimateThresholdBytes) {
      it.next() match {
        case srv: SerializedRangeVector =>
          srv.containersIterator.foreach { c => if (seen.add(c)) total += c.numBytes }
          total += srv.key.keySize
        case other: SerializableRangeVector => total += other.estimatedSerializedBytes
        case _                              => estimable = false
      }
    }
    if (estimable) Some(total) else None
  }

  private def oversized(qr: QueryResult, bytes: Long, estimate: Option[Long], destination: String,
                        planName: String, allowPartialResults: Boolean): QueryResponse = {
    val tooLarge = s"The query result ($bytes bytes) is larger than the ${settings.maxMessageBytes}-byte limit for " +
      "results sent between FiloDB nodes, so it can't be returned."
    logger.warn(s"Reply too large for one message: queryId=${qr.id} plan=$planName replyTo=$destination " +
      s"bytes=$bytes estimatedBytes=${estimate.getOrElse(-1L)} maxMessageBytes=${settings.maxMessageBytes} " +
      s"rangeVectors=${qr.result.size} allowPartialResults=$allowPartialResults. Replying with " +
      s"${if (allowPartialResults) "an empty partial result" else "a QueryLimitException"} instead.")
    if (allowPartialResults) {
      // Same shape as ActorPlanDispatcher's result for a child that timed out, with the actual reason
      QueryResult(qr.id, ResultSchema.empty, Nil, qr.queryStats, qr.warnings, mayBePartial = true,
                  partialResultReason = Some(s"Result may be partial: $tooLarge"))
    } else {
      QueryError(qr.id, qr.queryStats, QueryLimitException(
        s"$tooLarge Try to apply more filters, reduce the time range, and/or increase the step size.", qr.id))
    }
  }
}
