package filodb.query.exec

import java.util.concurrent.TimeUnit

import monix.eval.Task
import monix.execution.Scheduler
import monix.reactive.Observable

import filodb.core.{GlobalConfig, QueryTimeoutException}
import filodb.core.metrics.FilodbMetrics
import filodb.core.store.ChunkSource
import filodb.query.{QueryError, QueryResponse, QueryResult, StreamQueryResponse}

object PlanDispatcher {
  val streamingResultsEnabled = GlobalConfig.systemConfig.getBoolean("filodb.query.streaming-query-results-enabled")

  /**
   * Client-side latency of a remote plan dispatch, from dispatch() until the response is available to the caller.
   * Shared by all remote dispatchers and tagged by dispatcher, so transports can be compared for the same workload.
   */
  private val planDispatchLatency = FilodbMetrics.timeHistogram("plan-dispatch-latency", TimeUnit.NANOSECONDS)

  // Outcome tag values for plan-dispatch-latency. Every dispatch must be recorded with exactly one of these,
  // including failed and timed-out ones, otherwise the slowest requests drop out of the distribution.
  val OutcomeResult = "result"
  val OutcomePartial = "partial"
  val OutcomeError = "error"
  val OutcomeTimeout = "timeout"

  def outcomeOf(resp: QueryResponse): String = resp match {
    case r: QueryResult if r.mayBePartial           => OutcomePartial
    case _: QueryResult                             => OutcomeResult
    case QueryError(_, _, _: QueryTimeoutException) => OutcomeTimeout
    case _                                          => OutcomeError
  }

  def outcomeOf(ex: Throwable): String = ex match {
    case _: QueryTimeoutException => OutcomeTimeout
    case _                        => OutcomeError
  }

  /**
   * Records the dispatch latency.
   * @param dispatcher short transport name used as the metric tag, e.g. "actor" or "flight"
   * @param outcome one of the Outcome* values above
   */
  def recordDispatchLatency(dispatcher: String, outcome: String, nanos: Long): Unit =
    planDispatchLatency.record(nanos, Map("dispatcher" -> dispatcher, "response" -> outcome))
}

/**
  * This trait externalizes distributed query execution strategy
  * from the ExecPlan.
  */
trait PlanDispatcher extends java.io.Serializable {
  def clusterName: String
  def dispatch(plan: ExecPlanWithClientParams, source: ChunkSource)
              (implicit sched: Scheduler): Task[QueryResponse]

  def dispatchStreaming(plan: ExecPlanWithClientParams, source: ChunkSource)
                       (implicit sched: Scheduler): Observable[StreamQueryResponse]
  def isLocalCall: Boolean
}
