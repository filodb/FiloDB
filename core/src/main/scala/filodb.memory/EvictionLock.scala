package filodb.memory

import java.util.concurrent.{ConcurrentHashMap, TimeUnit}

import com.typesafe.scalalogging.StrictLogging

import filodb.core.metrics.FilodbMetrics
import filodb.memory.EvictionLock.sharedLockAcquireLatency

object EvictionLock {
  val maxTimeoutMillis = 2048
  /**
   * Longest a single attempt to acquire the exclusive lock waits. While it waits, new queries can't
   * get the shared lock, so this bounds how long eviction delays a new query on each attempt.
   */
  val maxAttemptWaitMillis = 256
  /**
   * This timeout must be greater than query timeout.
   * At the same time, we don't want it too high to avoid blocking ingestion
   * for too long - otherwise, alerting queries can return incomplete data.
   */
  val direCircumstanceMaxTimeoutMillis = 90000

  val sharedLockAcquireLatency = FilodbMetrics.timeHistogram("eviction-lock-shared-acquisition", TimeUnit.NANOSECONDS)
}

/**
 * This lock protects memory regions accessed by queries and prevents them from
 * being evicted.
 */
class EvictionLock(trackQueriesHoldingEvictionLock: Boolean = false,
                   debugInfo: String = "none") extends StrictLogging {
  // Acquired when reclaiming on demand. Acquire shared lock to prevent block reclamation.
  private final val reclaimLock = new Latch
  private final val runningQueries = new ConcurrentHashMap[String, String]()

  /**
   * Try to acquire the lock exclusively, retrying until finalTimeoutMillis has elapsed in total.
   *
   * Run only on ingestion thread.
   *
   * @param finalTimeoutMillis total time to keep trying for the lock before giving up
   * @param betweenAttempts work to run between attempts, while the lock isn't queued for. Lets the
   *                        caller's thread do work that queries holding the shared lock wait on,
   *                        so they can finish and release it.
   * @return if the lock was acquired
   */
  def tryExclusiveReclaimLock(finalTimeoutMillis: Int, betweenAttempts: () => Unit = () => ()): Boolean = {
    // Attempting to acquire the exclusive lock must wait for concurrent queries to finish, but
    // while this thread is queued for it, all new shared requests must wait their turn behind it.
    // So no single attempt waits longer than maxAttemptWaitMillis: when an attempt times out, the
    // queries queued behind it get the shared lock. Attempts start at 1ms and double up to that
    // cap. The risk is that a continuous stream of overlapping queries longer than the cap starves
    // the exclusive lock, in which case callers give up or force eviction after the total timeout.
    // That is better than stalling every new query on the shard for tens of seconds per attempt.
    val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(finalTimeoutMillis)
    var timeout = 1L
    while (true) {
      val remainingMillis = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime())
      val attemptMillis = Math.max(1L, Math.min(timeout, remainingMillis))
      if (reclaimLock.tryAcquireExclusiveNanos(TimeUnit.MILLISECONDS.toNanos(attemptMillis))) {
        return true
      }
      if (System.nanoTime() - deadline >= 0) {
        if (finalTimeoutMillis > 10000) {
          logger.error(s"Could not acquire exclusive access to eviction lock $debugInfo " +
            s"with finalTimeoutMillis=$finalTimeoutMillis $this")
        }
        return false
      }
      betweenAttempts()
      Thread.`yield`()
      timeout = Math.min(EvictionLock.maxAttemptWaitMillis, timeout << 1)
    }
    false // never reached, but scala compiler complains otherwise
  }

  def releaseExclusive(): Unit = reclaimLock.releaseExclusive()

  def acquireSharedLock(timeoutMs: Long, holderId: String, promQL: String): Boolean = {
    val start = System.nanoTime()
    val acquired = reclaimLock.tryAcquireSharedNanos(TimeUnit.MILLISECONDS.toNanos(timeoutMs))
    if (trackQueriesHoldingEvictionLock && acquired) runningQueries.put(holderId, promQL)
    sharedLockAcquireLatency.record(System.nanoTime() - start)
    acquired
  }

  def releaseSharedLock(holderId: String): Unit = {
    reclaimLock.unlock()
    if (trackQueriesHoldingEvictionLock) runningQueries.remove(holderId)
  }

  override def toString: String = s"debugInfo=$debugInfo lockState: ${reclaimLock} " +
    s"RunningQueries: ${if (trackQueriesHoldingEvictionLock) runningQueries else "NotTracked"}"
}
