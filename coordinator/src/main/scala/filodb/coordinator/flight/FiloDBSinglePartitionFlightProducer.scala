package filodb.coordinator.flight

import java.net.InetAddress
import java.util.Collections
import java.util.concurrent.{Executors, ExecutorService, ForkJoinPool, ForkJoinWorkerThread}
import java.util.concurrent.atomic.AtomicInteger

import scala.annotation.nowarn

import akka.actor.ActorRef
import com.typesafe.config.Config
import com.typesafe.scalalogging.StrictLogging
import io.grpc.{BindableService, Server}
import io.grpc.netty.NettyServerBuilder
import monix.eval.Task
import org.apache.arrow.flight._
import org.apache.arrow.flight.FlightProducer.ServerStreamListener
import org.apache.arrow.flight.auth.ServerAuthHandler
import org.apache.arrow.memory.BufferAllocator

import filodb.core.memstore.TimeSeriesStore
import filodb.core.metrics.FilodbMetrics
import filodb.core.query._
import filodb.query.{QueryError, QueryResponse}
import filodb.query.exec.ExecPlan


/**
 * FiloDB Flight Producer for single-partition queries - serves Flight RPCs for FiloDB single-partition queries
 * It extends FlightQueryExecutor to execute query plans and stream results back to client using Flight.
 * @param memStore memstore to execute queries against
 * @param serverAllocator allocator for Flight buffers
 * @param location location advertised to clients for where to connect for flight RPCs. Not used during invocation now.
 * @param sysConfig system config
 */
class FiloDBSinglePartitionFlightProducer(
            val memStore: TimeSeriesStore,
            val serverAllocator: BufferAllocator,
            val location: Location,
            val sysConfig: Config) extends NoOpFlightProducer with FlightQueryResultStreaming {

  override def listActions(context: FlightProducer.CallContext,
                           listener: FlightProducer.StreamListener[ActionType]): Unit = {
    // empty for now since this is only for reads, no updates or actions supported
    listener.onCompleted()
  }

  override def listFlights(context: FlightProducer.CallContext, criteria: Criteria,
                           listener: FlightProducer.StreamListener[FlightInfo]): Unit = {
    // empty for now - we dont support listing flights since we only support Command FlightDescriptors
    listener.onCompleted()
  }

  override def getFlightInfo(context: FlightProducer.CallContext, descriptor: FlightDescriptor): FlightInfo = {
    if (!descriptor.isCommand) {
      throw new UnsupportedOperationException("Only Command FlightDescriptors are supported")
    } else {
      val flightEndpoint = new FlightEndpoint(new Ticket(descriptor.getCommand), location)
      new FlightInfo(ArrowSerializedRangeVectorOps.arrowSrvSchema,
        descriptor, Collections.singletonList(flightEndpoint), -1, -1)
    }
  }

  def executePlan(q: ExecPlan, querySession: QuerySession): Task[QueryResponse] = {
    q.execute(memStore, querySession)(queryScheduler)
      .executeOn(queryScheduler)
      .onErrorHandle { t =>
        QueryError(q.queryContext.queryId, querySession.queryStats, t)
      }
  }

  /**
   * Handle doGet requests - execute query plan and stream results
   */
  // scalastyle:off method.length
  override def getStream(context: FlightProducer.CallContext,
                         ticket: Ticket,
                         listener: ServerStreamListener): Unit = {
    try {
        FlightKryoSerDeser.deserialize(ticket.getBytes) match {
          case execPlan: ExecPlan =>
            executePhysicalPlanAndRespond(context, execPlan, listener)
          case other =>
            val errMsg = s"Invalid ticket type ${other.getClass.getName}, expected ExecPlan"
            logger.error(errMsg)
            listener.error(new IllegalArgumentException(errMsg))
        }
    } catch {
      case ex: Throwable =>
        logger.error("Error executing plan", ex)
        listener.error(ex)
    }
  }
}

object FiloDBSinglePartitionFlightProducer extends StrictLogging {

  def akkaPortToFlightPort(akkaPort: Int): Int = akkaPort + 5000

  /**
   * Executor for the Flight server's gRPC callbacks, sized by filodb.flight.server.executor-threads:
   *  - -1: None, i.e. no executor is set and gRPC uses its process-wide shared default
   *        (an unbounded cached pool, "grpc-default-executor-N"). This was the behavior before this setting existed.
   *  - 0: ForkJoinPool with one thread per available processor
   *  - n > 0: ForkJoinPool with n threads
   * ForkJoinPool (async mode) keeps a stable set of warm threads with low hand-off latency. It is bounded, so
   * only non-blocking work may run on it; never pass it to FlightGrpcUtils.createFlightService.
   */
  private[flight] def createGrpcCallbackExecutor(allConfig: Config): Option[ExecutorService] = {
    val configured = allConfig.getInt("filodb.flight.server.executor-threads")
    logger.info(s"Flight server gRPC callback executor configured with executor-threads=$configured")
    if (configured < 0) {
      None
    } else {
      val numThreads = if (configured == 0) Runtime.getRuntime.availableProcessors() else configured
      val threadNum = new AtomicInteger(0)
      val factory = new ForkJoinPool.ForkJoinWorkerThreadFactory {
        override def newThread(pool: ForkJoinPool): ForkJoinWorkerThread = {
          val t = ForkJoinPool.defaultForkJoinWorkerThreadFactory.newThread(pool)
          t.setName(s"flight-server-exec-${threadNum.incrementAndGet()}")
          t.setDaemon(true)
          t
        }
      }
      // scalastyle:off null
      val ex = new ForkJoinPool(numThreads, factory, null, true)
      // scalastyle:on null
      Some(FilodbMetrics.instrumentExecutor(ex, "flight-server-grpc-executor"))
    }
  }

  def akkaActorToFlightLocation(actor: ActorRef): Location = {
    val host = actor.path.address.host.get
    val port = akkaPortToFlightPort(actor.path.address.port.get)
    Location.forGrpcInsecure(host, port)
  }

  def start(memStore: TimeSeriesStore, allConfig: Config): Server = {

    val compressionEnabled = allConfig.getBoolean("filodb.flight.compression-enabled")
    val host = {
      val h = allConfig.getString("akka.remote.netty.tcp.hostname") // for now, use akka hostname
      if (h.isEmpty) InetAddress.getLocalHost.getHostAddress else h
    }
    val port = akkaPortToFlightPort(allConfig.getInt("akka.remote.netty.tcp.port"))
    val location = Location.forGrpcInsecure(host, port)
    // Arrow's FlightService runs blocking work on this executor: DoPut/DoExchange read client uploads with
    // blocking FlightStream.next(), and Handshake busy-waits on client messages. It needs an unbounded pool so
    // that long uploads/handshakes can never starve anything else, hence it is separate from grpcExecutor.
    // (Our producers don't implement DoPut/DoExchange and use a no-op auth handler, so today these return at once.)
    val flightServiceExecutor = Executors.newCachedThreadPool()
    @nowarn
    val svc: BindableService = FlightGrpcUtils.createFlightService(FlightAllocator.serverAllocator,
      new FiloDBSinglePartitionFlightProducer(memStore, FlightAllocator.serverAllocator, location, allConfig),
      ServerAuthHandler.NO_OP,
      flightServiceExecutor)

    // gRPC callbacks only, which never block: request parsing, getStream (ticket deserialization and query setup
    // before execution hops onto the query scheduler), the trivial listActions/listFlights/getFlightInfo, and
    // onReady/onCancel handlers. Without .executor(...), gRPC uses its process-wide shared cached thread pool,
    // which spawns new threads during bursts.
    val server0 = NettyServerBuilder.forPort(port)
    val server1 = createGrpcCallbackExecutor(allConfig).fold(server0)(server0.executor)
    val server2 = if (compressionEnabled) {
      server1.intercept(ZstdServerInterceptor)
        .compressorRegistry(ZstdCodecs.compressorRegistry)
        .decompressorRegistry(ZstdCodecs.decompressorRegistry)
    } else server1
    val server3 = server2.addService(svc).build()
    logger.info(s"Starting FiloDB Flight server on $host:$port with compression = $compressionEnabled")
    server3.start()
    server3
  }
}
