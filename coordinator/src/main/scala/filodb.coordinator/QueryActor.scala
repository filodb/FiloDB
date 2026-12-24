package filodb.coordinator

import java.util.concurrent.TimeUnit

import scala.collection.mutable
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.util.{Failure, Success}
import scala.util.control.NonFatal

import akka.actor.{ActorRef, Props}
import akka.pattern.AskTimeoutException
import kamon.Kamon
import monix.catnap.CircuitBreaker
import monix.eval.Task
import monix.execution.exceptions.ExecutionRejectedException
import net.ceedubs.ficus.Ficus._
import net.ceedubs.ficus.readers.ValueReader

import filodb.coordinator.queryplanner.SingleClusterPlanner
import filodb.core._
import filodb.core.memstore.{FiloSchedulers, TermInfo, TimeSeriesStore}
import filodb.core.memstore.ratelimit.CardinalityRecord
import filodb.core.metadata.{Dataset, Schemas}
import filodb.core.metrics.FilodbMetrics
import filodb.core.query.QueryConfig
import filodb.core.query.QueryContext
import filodb.core.query.QueryLimitException
import filodb.core.query.QuerySession
import filodb.core.query.QueryStats
import filodb.core.query.SerializedRangeVector
import filodb.core.store.CorruptVectorException
import filodb.grpc.GrpcMultiPartitionQueryService.ExecPlanContainer
import filodb.query._
import filodb.query.exec.{ExecPlan, InProcessPlanDispatcher}

object QueryActor {
  final case class ThrowException(dataset: DatasetRef)

  def props(memStore: TimeSeriesStore, dataset: Dataset,
            schemas: Schemas, shardMapFunc: => ShardMapper,
            earliestRawTimestampFn: => Long): Props =
    Props(new QueryActor(memStore, dataset, schemas,
                         shardMapFunc, earliestRawTimestampFn))
}

/**
 * Translates external query API calls into internal ColumnStore calls.
 *
 * The actual reading of data structures and aggregation is performed asynchronously by Observables,
 * so it is probably fine for there to be just one QueryActor per dataset.
 */
final class QueryActor(memStore: TimeSeriesStore,
                       dataset: Dataset,
                       schemas: Schemas,
                       shardMapFunc: => ShardMapper,
                       earliestRawTimestampFn: => Long) extends BaseActor {
  import QueryActor._
  import client.QueryCommands._
  import filodb.core.memstore.FiloSchedulers._

  val config = context.system.settings.config
  val dsOptions = schemas.part.options
  val dsRef = dataset.ref

  var filodbSpreadMap = new collection.mutable.HashMap[collection.Map[String, String], Int]
  val applicationShardKeyNames = dsOptions.nonMetricShardColumns
  val defaultSpread = config.getInt("filodb.spread-default")

  implicit val spreadOverrideReader: ValueReader[SpreadAssignment] = ValueReader.relative { spreadAssignmentConfig =>
    SpreadAssignment(
    shardKeysMap = dsOptions.nonMetricShardColumns.map(x =>
      (x, spreadAssignmentConfig.getString(x))).toMap[String, String],
      spread = spreadAssignmentConfig.getInt("_spread_")
    )
  }
  val spreadAssignment : List[SpreadAssignment]= config.as[List[SpreadAssignment]]("filodb.spread-assignment")
  spreadAssignment.foreach{ x => filodbSpreadMap.put(x.shardKeysMap, x.spread)}

  val spreadFunc = QueryContext.simpleMapSpreadFunc(applicationShardKeyNames, filodbSpreadMap, defaultSpread)
  val functionalSpreadProvider = FunctionalSpreadProvider(spreadFunc)

  logger.info(s"Starting QueryActor and QueryEngine for ds=$dsRef schemas=$schemas")
  val queryConfig = QueryConfig(config.getConfig("filodb.query"))
  val queryPlanner = new SingleClusterPlanner(dataset, schemas, shardMapFunc,
                                              earliestRawTimestampFn, queryConfig, "raw",
                                              spreadProvider = functionalSpreadProvider)
  val queryScheduler = QueryScheduler.queryScheduler

  private val tags = Map("dataset" -> dsRef.toString)
  private val lpRequests = FilodbMetrics.counter("queryactor-logicalPlan-requests", tags)
  private val epRequests = FilodbMetrics.counter("queryactor-execplan-requests", tags)
  private val queryErrors = FilodbMetrics.counter("queryactor-query-errors", tags)
  private val numRejectedPlans = FilodbMetrics.counter("circuit-breaker-num-rejected-plans", tags)
  private val execPlanLatency = FilodbMetrics.timeHistogram("queryactor-execplan-latency", TimeUnit.NANOSECONDS, tags)
  // Replies to a remote caller too large for one Akka remoting message: size as sent (serialized and lz4-compressed)
  // over akka.remote.netty.tcp.maximum-frame-size minus filodb.query.reply-size-check.envelope-margin.
  private val oversizedReplies = FilodbMetrics.counter("queryactor-oversized-replies", tags)
  // Only replies estimated near the frame size are measured; these show how often that happens and what it costs
  private val replySizeCheckLatency =
    FilodbMetrics.timeHistogram("queryactor-reply-size-check-latency", TimeUnit.NANOSECONDS, tags)
  private val measuredReplyBytes = FilodbMetrics.histogram("queryactor-measured-reply-bytes", tags)

  // Fails results that are too large for one Akka remoting message, instead of letting Akka drop them silently
  private val replySizeGuard = AkkaReplySizeGuard(context.system, (bytes, nanos) => {
    replySizeCheckLatency.record(nanos)
    measuredReplyBytes.record(bytes)
  })

  /**
   * Returns what to send to `replyTo`: the response itself, or a replacement if it is a result too large for Akka
   * remoting to deliver (see [[ReplySizeGuard]]).
   */
  private def replyThatFits(response: QueryResponse, replyTo: ActorRef, plan: ExecPlan): QueryResponse = {
    val checked = replySizeGuard.check(response, AkkaReplySizeGuard.destination(replyTo), plan.getClass.getSimpleName,
                                       plan.queryContext.plannerParams.allowPartialResults)
    if (checked ne response) oversizedReplies.increment()
    checked
  }

  private val streamResultsEnabled = config.getBoolean("filodb.query.streaming-query-results-enabled")
  private val circuitBreakerEnabled = config.getBoolean("filodb.query.circuit-breaker.enabled")
  private val circuitBreakerNumFailures = config.getInt("filodb.query.circuit-breaker.open-when-num-failures")
  private val circuitBreakerResetTimeout = config.as[FiniteDuration]("filodb.query.circuit-breaker.reset-timeout")
  private val circuitBreakerExpBackOffFactor = config.getDouble("filodb.query.circuit-breaker.exp-backoff-factor")
  private val circuitBreakerMaxTimeout = config.as[FiniteDuration]("filodb.query.circuit-breaker.max-reset-timeout")
  private val circuitBreaker = CircuitBreaker[Task].unsafe(
    circuitBreakerNumFailures, circuitBreakerResetTimeout, circuitBreakerExpBackOffFactor, circuitBreakerMaxTimeout,
    onRejected = Task.eval(numRejectedPlans.increment()),
    onClosed = Task.eval(logger.info("Query CircuitBreaker closed")),
    onHalfOpen = Task.eval(logger.info("Query CircuitBreaker is now half-open")),
    onOpen = Task.eval(logger.info("Query CircuitBreaker is now open"))
  )

  // scalastyle:off method.length
  def execPhysicalPlan2(q: ExecPlan, replyTo: ActorRef): Unit = {
    logger.debug(s"Received request to run query $q")
    if (checkTimeoutBeforeQueryExec(q.queryContext, replyTo)) {
      epRequests.increment()
      val queryExecuteSpan = Kamon.spanBuilder(s"query-actor-exec-plan-execute-${q.getClass.getSimpleName}")
        .asChildOf(Kamon.currentSpan())
        .start()
      val startTime = System.nanoTime()
      // Dont finish span since we finish it asynchronously when response is received
      Kamon.runWithSpan(queryExecuteSpan, false) {
        queryExecuteSpan.tag("query", q.getClass.getSimpleName)
        queryExecuteSpan.tag("query-id", q.queryContext.queryId)
        val querySession = QuerySession(q.queryContext,
                                        queryConfig,
                                        streamingDispatch = streamResultsEnabled,
                                        catchMultipleLockSetErrors = true)
        queryExecuteSpan.mark("query-actor-received-execute-start")

        val execTask = if (querySession.streamingDispatch) {
          q.executeStreaming(memStore, querySession)(queryScheduler)
            .onErrorHandle { t =>
              StreamQueryError(q.queryContext.queryId, q.planId, querySession.queryStats, t)
            }.map { resp =>
              // Avoiding the assert when the InProcessPlanDispatcher is used. As it runs
              // the query on the current/Actor thread instead of the scheduler
              if (!q.dispatcher.isInstanceOf[InProcessPlanDispatcher]) {
                FiloSchedulers.assertThreadName(QuerySchedName)
              }
              replyTo ! resp
              resp match {
                case e: StreamQueryError =>
                  logQueryErrors(e.t)
                  queryErrors.increment()
                  queryExecuteSpan.fail(e.t.getMessage)
                  // rethrow so circuit beaker can block queries when there is a surge of such exceptions
                  if (e.t.isInstanceOf[QueryTimeoutException] || e.t.isInstanceOf[AskTimeoutException]) throw e.t
                case _ =>
              }
            }.guarantee(Task.eval {
              SerializedRangeVector.queryCpuTime.increment(querySession.queryStats.totalCpuNanos)
              querySession.close()
              queryExecuteSpan.finish()
              val timeTaken = System.nanoTime() - startTime
              execPlanLatency.record(timeTaken, Map("plan" -> q.getClass.getSimpleName))
            }).completedL
        } else { // TODO remove this block when query streaming is enabled and working well
          q.execute(memStore, querySession)(queryScheduler)
            .onErrorHandle { t =>
              QueryError(q.queryContext.queryId, querySession.queryStats, t)
            }.map { executed =>
              // Avoiding the assert when the InProcessPlanDispatcher is used. As it runs
              // the query on the current/Actor thread instead of the scheduler
              if (!q.dispatcher.isInstanceOf[InProcessPlanDispatcher]) {
                FiloSchedulers.assertThreadName(QuerySchedName)
              }
              val res = replyThatFits(executed, replyTo, q)
              replyTo ! res
              res match {
                case e: QueryError =>
                  logQueryErrors(e.t)
                  queryErrors.increment()
                  queryExecuteSpan.fail(e.t.getMessage)
                  // rethrow so circuit beaker can block queries when there is a surge of such exceptions
                  if (e.t.isInstanceOf[QueryTimeoutException] || e.t.isInstanceOf[AskTimeoutException]) throw e.t
                case _ =>
              }
            }.guarantee(Task.eval {
              SerializedRangeVector.queryCpuTime.increment(querySession.queryStats.totalCpuNanos)
              queryExecuteSpan.finish()
              querySession.close()
              val timeTaken = System.nanoTime() - startTime
              execPlanLatency.record(timeTaken, Map("plan" -> q.getClass.getSimpleName))
            })
        }

        val execTask2 = if (circuitBreakerEnabled) {
          circuitBreaker.protect(execTask)
            .onErrorRecover {
              case t: ExecutionRejectedException =>
                logQueryErrors(t)
                if (querySession.streamingDispatch)
                  replyTo ! StreamQueryError(q.queryContext.queryId, q.planId, querySession.queryStats, t)
                else
                  replyTo ! QueryError(q.queryContext.queryId, querySession.queryStats, t)
              case _ => // all other errors are already handled
            }
        } else execTask
        execTask2.runToFuture(queryScheduler)
      }
    }

    def logQueryErrors(t: Throwable): Unit = {
      // error logging
      t match {
        case _: BadQueryException => // dont log user errors
        case _: AskTimeoutException => // dont log ask timeouts. useless - let it simply flow up
        case _: QueryTimeoutException | _: ExecutionRejectedException => // log just message, no need for stacktrace
          logger.error(s"Query Error ${t.getClass.getSimpleName} queryId=${q.queryContext.queryId} " +
            s"${q.queryContext.origQueryParams} ${t.getMessage}")
        case _: QueryLimitException =>
          logger.warn(s"Query Limit Breached " +
            s"${q.queryContext.origQueryParams} ${t.getMessage}")
        case e: Throwable =>
          logger.error(s"Query Error queryId=${q.queryContext.queryId} " +
            s"${q.queryContext.origQueryParams}", e)
      }
      // debug logging
      t match {
        case cve: CorruptVectorException => memStore.analyzeAndLogCorruptPtr(dsRef, cve)
        case t: Throwable =>
      }
    }
  }

  private def processLogicalPlan2Query(q: LogicalPlan2Query, replyTo: ActorRef): Unit = {
    if (checkTimeoutBeforeQueryExec(q.qContext, replyTo)) {
      // This is for CLI use only. Always prefer clients to materialize logical plan
      lpRequests.increment()
      try {
        val execPlan = queryPlanner.materialize(q.logicalPlan, q.qContext)
        if (streamResultsEnabled) {
          val querySession = QuerySession(execPlan.queryContext,
            queryConfig,
            streamingDispatch = streamResultsEnabled,
            catchMultipleLockSetErrors = true)
          val res = queryPlanner.dispatchStreamingExecPlan(execPlan, querySession,
                                                           Kamon.currentSpan())(queryScheduler, 30.seconds)
          queryengine.Utils.streamToFatQueryResponse(q.qContext, res).runToFuture(queryScheduler).onComplete {
            case Success(resp) => replyTo ! replyThatFits(resp, replyTo, execPlan)
            case Failure(e) => replyTo ! QueryError(q.qContext.queryId, QueryStats(), e)
          }(queryScheduler)
        } else {
          self forward execPlan
        }
      } catch {
        case NonFatal(ex) =>
          if (!ex.isInstanceOf[BadQueryException]) // dont log user errors
            logger.error(s"Exception while materializing logical plan", ex)
          replyTo ! QueryError("unknown", QueryStats(), ex)
      }
    }
  }

  private def processExplainPlanQuery(q: ExplainPlan2Query, replyTo: ActorRef): Unit = {
    if (checkTimeoutBeforeQueryExec(q.qContext, replyTo)) {
      try {
        val execPlan = queryPlanner.materialize(q.logicalPlan, q.qContext)
        replyTo ! execPlan
      } catch {
        case NonFatal(ex) =>
          if (!ex.isInstanceOf[BadQueryException]) // dont log user errors
            logger.error(s"Exception while materializing logical plan", ex)
          replyTo ! QueryError("unknown", QueryStats(), ex)
      }
    }
  }

  private def processIndexValues(g: GetIndexValues, originator: ActorRef): Unit = {
    val localShards = memStore.activeShards(g.dataset)
    if (localShards contains g.shard) {
      originator ! memStore.labelValues(g.dataset, g.shard, g.indexName, g.limit)
                           .map { case TermInfo(term, freq) => (term.toString, freq) }
    } else {
      val destNode = shardMapFunc.coordForShard(g.shard)
      if (destNode != ActorRef.noSender) { destNode.forward(g) }
      else                               { originator ! BadArgument(s"Shard ${g.shard} is not assigned") }
    }
  }

  private def execTopkCardinalityQuery(q: GetTopkCardinality, sender: ActorRef): Unit = {
    implicit val ord = new Ordering[CardinalityRecord]() {
      override def compare(x: CardinalityRecord, y: CardinalityRecord): Int = {
        if (q.addInactive) if ((x.value.tsCount - y.value.tsCount) >= 0) 1 else -1
        else if ((x.value.activeTsCount - y.value.activeTsCount) >= 0) 1 else -1
      }
    }.reverse
    try {
      val cards = memStore.scanTsCardinalities(QueryContext(), q.dataset, q.shards, q.shardKeyPrefix, q.depth)
      val heap = mutable.PriorityQueue[CardinalityRecord]()
      cards.foreach { card =>
          heap.enqueue(card)
          if (heap.size > q.k) heap.dequeue()
        }
      sender ! TopkCardinalityResult(heap.toSeq)
    } catch { case e: Exception =>
      sender ! QueryError(s"Error Occurred", QueryStats(), e)
    }
  }

  def checkTimeoutBeforeQueryExec(queryContext: QueryContext, replyTo: ActorRef): Boolean = {
    val ex = queryContext.checkQueryTimeout(this.getClass.getName, false)
    ex match {
      case Some(qte) => replyTo ! QueryError(queryContext.queryId, QueryStats(), qte)
                        false
      case None =>      true
    }
  }

  def execProtoExecPlan(pep: ProtoExecPlan, replyTo: ActorRef): Unit = {
    import filodb.coordinator.ProtoConverters._
    val c = ExecPlanContainer.parseFrom(pep.serializedExecPlan)
    val queryContextProto =
      filodb.grpc.GrpcMultiPartitionQueryService.QueryContext.parseFrom(pep.serializedQueryContext)
    val queryContext = queryContextProto.fromProto
    val plan: ExecPlan = c.fromProto(queryContext)
    execPhysicalPlan2(plan, replyTo)
  }

  def receive: Receive = {
    case q: LogicalPlan2Query      => val replyTo = sender()
                                      processLogicalPlan2Query(q, replyTo)
    case q: ExplainPlan2Query      => val replyTo = sender()
                                      processExplainPlanQuery(q, replyTo)
    case q: ExecPlan               => execPhysicalPlan2(q, sender())
    case q: ProtoExecPlan          => execProtoExecPlan(q, sender())
    case q: GetTopkCardinality     => execTopkCardinalityQuery(q, sender())

    case GetIndexNames(ref, limit, _) =>
      sender() ! memStore.indexNames(ref, limit).map(_._1).toBuffer
    case g: GetIndexValues         => processIndexValues(g, sender())

    case ThrowException(dataset) =>
      logger.warn(s"Throwing exception for dataset $dataset. QueryActor will be killed")
      throw new RuntimeException
    case msg                     =>
      logger.error(s"Unhandled message $msg in QueryActor")
  }

}
