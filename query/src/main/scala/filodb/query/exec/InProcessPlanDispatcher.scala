package filodb.query.exec

import java.net.InetAddress

import scala.concurrent.TimeoutException
import scala.concurrent.duration.DurationLong

import kamon.Kamon
import monix.eval.Task
import monix.execution.Scheduler
import monix.reactive.Observable

import filodb.core.{DatasetRef, Types}
import filodb.core.memstore.PartLookupResult
import filodb.core.memstore.ratelimit.CardinalityRecord
import filodb.core.metadata.Schemas
import filodb.core.query._
import filodb.core.store._
import filodb.query.{Query, QueryResponse, QueryResult, StreamQueryResponse}
import filodb.query.Query.qLogger

/**
  * Executes an ExecPlan on the current thread.
  */
case class InProcessPlanDispatcher(queryConfig: QueryConfig) extends PlanDispatcher {

  import InProcessPlanDispatcher._

  val clusterName = InetAddress.getLocalHost().getHostName()
  lazy val partition = extractPartition(clusterName)

  override def dispatch(plan: ExecPlanWithClientParams,
                        source: ChunkSource)(implicit sched: Scheduler): Task[QueryResponse] = {
    lazy val emptyPartialResult = QueryResult(plan.execPlan.queryContext.queryId, ResultSchema.empty, Nil,
      QueryStats(), QueryWarnings(), true, Some("Result may be partial since query on some shards timed out"))

    // Please note that the following needs to be wrapped inside `runWithSpan` so that the context will be propagated
    // across threads. Note that task/observable will not run on the thread where span is present since
    // kamon uses thread-locals.
    // Dont finish span since this code didnt create it
    Kamon.runWithSpan(Kamon.currentSpan(), false) {
      // translate implicit ExecutionContext to monix.Scheduler
      val querySession = QuerySession(plan.execPlan.queryContext, queryConfig,
                              streamingDispatch = PlanDispatcher.streamingResultsEnabled,
                              catchMultipleLockSetErrors = true,
                              flightAllocator = plan.querySession.flightAllocator,
                              preventRangeVectorSerialization = plan.clientParams.preventRangeVectorSerialization)
      executeWithinDeadline(plan, source, querySession)
        // skip closing flight allocator since it is owned by caller and simply passed down
        .guarantee(Task.eval {
          if (querySession.preventRangeVectorSerialization) {
            // The result RVs were not serialized: they are lazy and read block memory when the caller
            // iterates them (e.g. in the parent's compose), which happens after this task completes.
            // Hand the eviction locks to the caller's session so they stay held until it closes.
            querySession.closeAndTransferLocks(plan.querySession, skipAllocatorClose = true)
          } else {
            querySession.close(skipAllocatorClose = true)
          }
        })
        .onErrorRecoverWith {
        case e: TimeoutException =>
         qLogger.error(s"TimeoutException for query id: ${plan.execPlan.queryContext.queryId}: ${e.getMessage}")
          Query.timeOutCounter
            .increment(1, Map(
              "dispatcher" -> "in-process",
              "dataset" -> plan.execPlan.dataset.dataset,
              "cluster" -> clusterName,
              "query_type" -> plan.execPlan.getClass.getSimpleName,
              "partition" -> partition))
         if (plan.execPlan.queryContext.plannerParams.allowPartialResults) {
           qLogger.warn(s"Swallowed TimeoutException for query id: ${plan.execPlan.queryContext.queryId} " +
             s"since partial result was enabled: ${e.getMessage}")
           Task.now(emptyPartialResult)
          } else {
           Task.raiseError(e)
         }
      }
    }
  }

  /**
   * Runs the plan bounded by the time left since submitTime, like ActorPlanDispatcher, rather than a full deadline
   * counted from when this task starts, which would give every in-process level a fresh timeout.
   * An already expired deadline raises the same TimeoutException as .timeout, so callers handle both alike.
   */
  private def executeWithinDeadline(plan: ExecPlanWithClientParams, source: ChunkSource, querySession: QuerySession)
                                   (implicit sched: Scheduler): Task[QueryResponse] = Task.defer {
    val elapsed = System.currentTimeMillis() - plan.execPlan.queryContext.submitTime
    val remaining = plan.clientParams.deadlineMs - elapsed
    if (remaining < 1) Task.raiseError(new TimeoutException(s"No time left to run after $elapsed ms"))
    else plan.execPlan.execute(source, querySession).timeout(remaining.milliseconds)
  }

  private def extractPartition(hostname: String): String = {

    hostname match {
      case partitionPattern(partition) => partition
      case _ => hostname
    }
  }

  override def isLocalCall: Boolean = true

  override def dispatchStreaming(plan: ExecPlanWithClientParams,
                                 source: ChunkSource)
                                (implicit sched: Scheduler): Observable[StreamQueryResponse] = ???
}

object InProcessPlanDispatcher {
  private val partitionPattern = """.*?(tsdb\d+).*""".r
}

/**
  * No-op chunk source which does nothing and throws exception for all functions.
  */
case class UnsupportedChunkSource() extends ChunkSource {
  def scanPartitions(ref: DatasetRef,
                     iter: PartLookupResult,
                     colIds: Seq[Types.ColumnId],
                     querySession: QuerySession): Observable[ReadablePartition] =
    throw new UnsupportedOperationException("This operation is not supported")

  def lookupPartitions(ref: DatasetRef,
                       partMethod: PartitionScanMethod,
                       chunkMethod: ChunkScanMethod,
                       querySession: QuerySession): PartLookupResult =
    throw new UnsupportedOperationException("This operation is not supported")

  override def groupsInDataset(dataset: DatasetRef): Int =
    throw new UnsupportedOperationException("This operation is not supported")

  def schemas(ref: DatasetRef): Option[Schemas] = None

  override def stats: ChunkSourceStats =
    throw new UnsupportedOperationException("This operation is not supported")

  override def getScanSplits(dataset: DatasetRef, splitsPerNode: Int): Seq[ScanSplit] =
    throw new UnsupportedOperationException("This operation is not supported")

  override def readRawPartitions(ref: DatasetRef, maxChunkTime: Long,
                                 partMethod: PartitionScanMethod,
                                 chunkMethod: ChunkScanMethod): Observable[RawPartData] =
    throw new UnsupportedOperationException("This operation is not supported")

  override def isDownsampleStore: Boolean = false

  override def scanTsCardinalities(queryContext: QueryContext, ref: DatasetRef, shards: Seq[Int],
                                   shardKeyPrefix: Seq[String], depth: Int): scala.Seq[CardinalityRecord] =
    throw new UnsupportedOperationException("This operation is not supported")

  override def acquireSharedLock(ref: DatasetRef, shardNum: Int, querySession: QuerySession): Unit =
    throw new UnsupportedOperationException("This operation is not supported")

  override def checkReadyForQuery(ref: DatasetRef, shard: Int, querySession: QuerySession): Unit =
    throw new UnsupportedOperationException("This operation is not supported")
}

