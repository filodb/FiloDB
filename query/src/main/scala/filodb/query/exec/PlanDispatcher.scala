package filodb.query.exec

import java.util.concurrent.TimeUnit

import monix.eval.Task
import monix.execution.Scheduler
import monix.reactive.Observable

import filodb.core.GlobalConfig
import filodb.core.metrics.FilodbMetrics
import filodb.core.store.ChunkSource
import filodb.query.{QueryResponse, QueryResult, StreamQueryResponse}

object PlanDispatcher {
  val streamingResultsEnabled = GlobalConfig.systemConfig.getBoolean("filodb.query.streaming-query-results-enabled")

  /**
   * Client-side latency of a remote plan dispatch, from dispatch() until the response is available to the caller.
   * Shared by all remote dispatchers and tagged by dispatcher, so transports can be compared for the same workload.
   */
  private val planDispatchLatency = FilodbMetrics.timeHistogram("plan-dispatch-latency", TimeUnit.NANOSECONDS)

  /**
   * Records the dispatch latency and returns resp unchanged.
   * @param dispatcher short transport name used as the metric tag, e.g. "actor" or "flight"
   */
  def recordDispatchLatency(dispatcher: String, resp: QueryResponse, nanos: Long): QueryResponse = {
    val result = resp match {
      case _: QueryResult => "result"
      case _              => "error"
    }
    planDispatchLatency.record(nanos, Map("dispatcher" -> dispatcher, "response" -> result))
    resp
  }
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
