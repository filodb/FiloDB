package filodb.coordinator.flight

import com.typesafe.config.ConfigFactory
import io.grpc.{CallOptions, Channel, ClientCall, ClientInterceptor, Metadata, MethodDescriptor}
import io.grpc.ForwardingClientCall.SimpleForwardingClientCall
import io.grpc.ForwardingClientCallListener.SimpleForwardingClientCallListener
import io.grpc.netty.NettyChannelBuilder
import org.apache.arrow.flight.{FlightGrpcUtils, Location, Ticket}
import org.scalatest.{BeforeAndAfter, BeforeAndAfterAll}
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}

import filodb.core.MachineMetricsData.records
import filodb.core.MetricsTestData.{timeSeriesData, timeseriesDatasetWithMetric}
import filodb.core.TestData
import filodb.core.memstore.TimeSeriesMemStore
import filodb.core.metadata.Schemas
import filodb.core.query._
import filodb.core.store.{InMemoryMetaStore, NullColumnStore, TimeRangeChunkScan}
import filodb.memory.format.ZeroCopyUTF8String.StringToUTF8
import filodb.query.AggregationOperator.Count
import filodb.query.exec._
import filodb.query.{BinaryOperator, Cardinality, QueryError, QueryResult}

class FiloDBSinglePartitionFlightProducerSpec extends AnyFunSpec with Matchers with BeforeAndAfter
                                                  with BeforeAndAfterAll with ScalaFutures {
  System.setProperty("arrow.memory.debug.allocator", "true") // allows debugging of memory leaks - look into logs
  implicit val s: monix.execution.Scheduler = monix.execution.Scheduler.Implicits.global
  val config = ConfigFactory.parseString("""
                                           |filodb.memstore.max-partitions-on-heap-per-shard = 1100
                                           |filodb.memstore.ensure-block-memory-headroom-percent = 10
                                           |filodb.memstore.ensure-tsp-count-headroom-percent = 10
                                           |filodb.memstore.ensure-native-memory-headroom-percent = 10
                                           |filodb.memstore.index-updates-publishing-enabled = true
                                           |akka.remote.netty.tcp.port=33815
                                           |  """.stripMargin)
    .withFallback(ConfigFactory.load("application_test.conf")).resolve()

  private val memStore = new TimeSeriesMemStore(config.getConfig("filodb"), new NullColumnStore, new NullColumnStore, new InMemoryMetaStore())
  implicit override val patienceConfig: PatienceConfig = PatienceConfig(timeout = Span(10, Seconds), interval = Span(50, Millis))

  private val allocator = FlightAllocator.newChildAllocatorForTesting("FlightQueryProducerSpec", 0, 3000000)
  private var querySession: QuerySession = _
  private val location = Location.forGrpcInsecure("localhost", 38815)

  memStore.setup(timeseriesDatasetWithMetric.ref, Schemas(timeseriesDatasetWithMetric.schema), 0, TestData.storeConf, 1)
  private val rawData = timeSeriesData(Map("host".utf8 -> s"host1".utf8, "region".utf8 -> s"region1".utf8)).take(1000) ++
    timeSeriesData(Map("host".utf8 -> s"host2".utf8, "region".utf8 -> s"region1".utf8)).take(1000)
  private val data = records(timeseriesDatasetWithMetric, rawData)
  memStore.ingest(timeseriesDatasetWithMetric.ref, 0, data)
  memStore.refreshIndexForTesting(timeseriesDatasetWithMetric.ref)

  private val server = FiloDBSinglePartitionFlightProducer.start(memStore, config)

  before {
    querySession = QuerySession(QueryContext(), QueryConfig.unitTestingQueryConfig, flightAllocator = Some(new FlightAllocator(allocator)))
  }

  after {
    querySession.close()
    allocator.close()
  }

  override def afterAll(): Unit = {
    memStore.shutdown()
    server.shutdown()
    // dont close these since there can be other tests using it, but enabling them will help find leaks within this test
//    FlightClientManager.global.shutdown()
//    FlightAllocator.rootAllocator.close()
  }

  describe("Execution of queries") {

    val chunkScanMethod = TimeRangeChunkScan(0, 100000)

    val filters = Seq(ColumnFilter("region", Filter.Equals("region1")))
    val mspe1 = MultiSchemaPartitionsExec(
      QueryContext(),
      FlightPlanDispatcher(location, "test"),
      timeseriesDatasetWithMetric.ref,
      0,
      filters,
      chunkScanMethod, timeseriesDatasetWithMetric.schema.partition.options.metricColumn)
    mspe1.addRangeVectorTransformer(PeriodicSamplesMapper(0, 1000, 100000, None, None))

    val mspe2 = MultiSchemaPartitionsExec(
      QueryContext(),
      FlightPlanDispatcher(location, "test"),
      timeseriesDatasetWithMetric.ref,
      0,
      filters,
      chunkScanMethod, timeseriesDatasetWithMetric.schema.partition.options.metricColumn)
    mspe2.addRangeVectorTransformer(PeriodicSamplesMapper(0, 1000, 100000, None, None))

    val bje = BinaryJoinExec(
      QueryContext(),
      FlightPlanDispatcher(location, "test"),
      Seq(mspe1),
      Seq(mspe2),
      BinaryOperator.ADD,
      Cardinality.OneToOne,
      on = None,
      ignoring = Nil,
      include = Nil,
      metricColumn = "_metric_",
      Some(RvRange(0, 1000, 100000)))

    it("should be able to run a single MSPE query plan over flight server") {

      val allocatedMemBeforeQuery = allocator.getAllocatedMemory
      val qRes2 = mspe1.dispatcher.dispatch(ExecPlanWithClientParams(mspe1, ClientParams(60000), querySession),
        UnsupportedChunkSource()).runToFuture.futureValue.asInstanceOf[QueryResult]
      val rvRows2 = qRes2.result.map { rv =>
        val rows = rv.rows().map(r => (r.getLong(0))).toList
        rows
      }
      rvRows2 shouldEqual List((0 to 100000 by 1000).toList, (0 to 100000 by 1000).toList)

      qRes2.result.map(_.key.toString) shouldEqual
        List("/shard:/Map(_metric_ -> cpu_usage, host -> host1, region -> region1)",
             "/shard:/Map(_metric_ -> cpu_usage, host -> host2, region -> region1)")

      qRes2.result.head.asInstanceOf[ArrowSerializedRangeVector].vsrs.foreach(_.close())
      allocator.getAllocatedMemory shouldEqual allocatedMemBeforeQuery
    }

    it("should be able to run a LocalPartitionDistConcatExec query plan over flight server") {

      /*
      Construct the following query plan by hand.
      It is two mspe plans with two time series each joined with plus operator

      ---E~BinaryJoinExec(binaryOp=ADD, on=None, ignoring=List()) on SingleClusterFlightPlanDispatcher(Location{uri=grpc+tcp://localhost:8815},test)
      ----T~PeriodicSamplesMapper(start=0, step=1000, end=100000, window=None, functionId=None, rawSource=true, offsetMs=None)
      -----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=0, chunkMethod=TimeRangeChunkScan(0,100000), filters=List(ColumnFilter(region,Equals(region1))), colName=None, schema=None) on SingleClusterFlightPlanDispatcher(Location{uri=grpc+tcp://localhost:8815},test)
      ----T~PeriodicSamplesMapper(start=0, step=1000, end=100000, window=None, functionId=None, rawSource=true, offsetMs=None)
      -----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=0, chunkMethod=TimeRangeChunkScan(0,100000), filters=List(ColumnFilter(region,Equals(region1))), colName=None, schema=None) on SingleClusterFlightPlanDispatcher(Location{uri=grpc+tcp://localhost:8815},test)
      */

      val dce = LocalPartitionDistConcatExec(
        QueryContext(),
        FlightPlanDispatcher(location, "test"),
        Seq(mspe1, mspe2)
      )

      val allocatedMemBeforeQuery = allocator.getAllocatedMemory
      val qRes2 = dce.dispatcher.dispatch(ExecPlanWithClientParams(dce, ClientParams(60000), querySession),
        UnsupportedChunkSource()).runToFuture.futureValue.asInstanceOf[QueryResult]
      val rvRows2 = qRes2.result.map { rv =>
        val rows = rv.rows().map(r => (r.getLong(0))).toList
        rows
      }
      rvRows2 shouldEqual List((0 to 100000 by 1000).toList, (0 to 100000 by 1000).toList,
                               (0 to 100000 by 1000).toList, (0 to 100000 by 1000).toList)

      qRes2.result.map(_.key.toString) shouldEqual
        List("/shard:/Map(_metric_ -> cpu_usage, host -> host1, region -> region1)",
             "/shard:/Map(_metric_ -> cpu_usage, host -> host2, region -> region1)",
             "/shard:/Map(_metric_ -> cpu_usage, host -> host1, region -> region1)",
             "/shard:/Map(_metric_ -> cpu_usage, host -> host2, region -> region1)")

      qRes2.result.head.asInstanceOf[ArrowSerializedRangeVector].vsrs.foreach(_.close())
      allocator.getAllocatedMemory shouldEqual allocatedMemBeforeQuery
    }

    it("should be able to run a binary join query plan over flight server") {

      /*
      Construct the following query plan by hand.
      It is two mspe plans with two time series each joined with plus operator

      ---E~BinaryJoinExec(binaryOp=ADD, on=None, ignoring=List()) on SingleClusterFlightPlanDispatcher(Location{uri=grpc+tcp://localhost:8815},test)
      ----T~PeriodicSamplesMapper(start=0, step=1000, end=100000, window=None, functionId=None, rawSource=true, offsetMs=None)
      -----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=0, chunkMethod=TimeRangeChunkScan(0,100000), filters=List(ColumnFilter(region,Equals(region1))), colName=None, schema=None) on SingleClusterFlightPlanDispatcher(Location{uri=grpc+tcp://localhost:8815},test)
      ----T~PeriodicSamplesMapper(start=0, step=1000, end=100000, window=None, functionId=None, rawSource=true, offsetMs=None)
      -----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=0, chunkMethod=TimeRangeChunkScan(0,100000), filters=List(ColumnFilter(region,Equals(region1))), colName=None, schema=None) on SingleClusterFlightPlanDispatcher(Location{uri=grpc+tcp://localhost:8815},test)
      */

      val allocatedMemBeforeQuery = allocator.getAllocatedMemory
      val qRes2 = bje.dispatcher.dispatch(ExecPlanWithClientParams(bje, ClientParams(60000), querySession),
        UnsupportedChunkSource()).runToFuture.futureValue.asInstanceOf[QueryResult]
      val rvRows2 = qRes2.result.map { rv =>
        val rows = rv.rows().map(r => (r.getLong(0))).toList
        rows
      }
      rvRows2 shouldEqual List((0 to 100000 by 1000).toList, (0 to 100000 by 1000).toList)

      qRes2.result.map(_.key.toString) shouldEqual
        List("/shard:/Map(host -> host1, region -> region1)", "/shard:/Map(host -> host2, region -> region1)")

      qRes2.result.head.asInstanceOf[ArrowSerializedRangeVector].vsrs.foreach(_.close())
      allocator.getAllocatedMemory shouldEqual allocatedMemBeforeQuery
    }

    it("should be able to do aggregation on top of binary join query plan over flight server") {

      val allocatedMemBeforeQuery = allocator.getAllocatedMemory
      /*
      Add to the previous query plan with an aggregation on top.
      It is two mspe plans with two time series each joined with plus operator. Then a count aggregation on top.

      T~AggregatePresenter(aggrOp=Count, aggrParams=List(), rangeParams=RangeParams(0,1,100))
      -E~LocalPartitionReduceAggregateExec(aggrOp=Count, aggrParams=List()) on SingleClusterFlightPlanDispatcher(Location{uri=grpc+tcp://localhost:8815},test)
      --T~AggregateMapReduce(aggrOp=Count, aggrParams=List(), without=List(), by=List())
      ---E~BinaryJoinExec(binaryOp=ADD, on=None, ignoring=List()) on SingleClusterFlightPlanDispatcher(Location{uri=grpc+tcp://localhost:8815},test)
      ----T~PeriodicSamplesMapper(start=0, step=1000, end=100000, window=None, functionId=None, rawSource=true, offsetMs=None)
      -----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=0, chunkMethod=TimeRangeChunkScan(0,100000), filters=List(ColumnFilter(region,Equals(region1))), colName=None, schema=None) on SingleClusterFlightPlanDispatcher(Location{uri=grpc+tcp://localhost:8815},test)
      ----T~PeriodicSamplesMapper(start=0, step=1000, end=100000, window=None, functionId=None, rawSource=true, offsetMs=None)
      -----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=0, chunkMethod=TimeRangeChunkScan(0,100000), filters=List(ColumnFilter(region,Equals(region1))), colName=None, schema=None) on SingleClusterFlightPlanDispatcher(Location{uri=grpc+tcp://localhost:8815},test)
      */

      bje.addRangeVectorTransformer(AggregateMapReduce(Count, Nil, None, Nil))

      val agg = LocalPartitionReduceAggregateExec(
        QueryContext(),
        FlightPlanDispatcher(location, "test"),
        Seq(bje),
        Count,
        Nil)
      agg.addRangeVectorTransformer(AggregatePresenter(Count, Nil, RangeParams(0, 1, 100), Nil))

      val qRes = agg.dispatcher.dispatch(ExecPlanWithClientParams(agg, ClientParams(60000), querySession),
        UnsupportedChunkSource()).runToFuture.futureValue.asInstanceOf[QueryResult]
      val rvRows = qRes.result.map { rv =>
        val rows = rv.rows().map(r => (r.getLong(0), r.getDouble(1))).toList
        rows
      }
      rvRows shouldEqual List((0 to 100000 by 1000).map(_ -> 2).toList)

      qRes.result.map(_.key.toString) shouldEqual
        List("/shard:/Map()")

      qRes.result.head.asInstanceOf[ArrowSerializedRangeVector].vsrs.foreach(_.close())
      allocator.getAllocatedMemory shouldEqual allocatedMemBeforeQuery
    }

    it("should be able to do label values queries") {
      val allocatedMemBeforeQuery = allocator.getAllocatedMemory
      val lve = LabelValuesExec(
        QueryContext(),
        FlightPlanDispatcher(location, "test"),
        timeseriesDatasetWithMetric.ref,
        0,
        filters,
        Seq("host"),
        0, 100000)

      val lvdce = LabelValuesDistConcatExec(
        QueryContext(),
        FlightPlanDispatcher(location, "test"),
        Seq(lve)
      )

      val qRes3 = lvdce.dispatcher.dispatch(ExecPlanWithClientParams(lvdce, ClientParams(60000), querySession),
        UnsupportedChunkSource()).runToFuture.futureValue.asInstanceOf[QueryResult]

      val rvRows3 = qRes3.result.map { rv =>
        val rows = rv.rows().map(_.getString(0)).toList
        rows
      }
      // The order of label values is not defined, so sort before the comparison.
      rvRows3.map(_.sorted) shouldEqual List(List("host1", "host2"))

      qRes3.result.head.asInstanceOf[ArrowSerializedRangeVector].vsrs.foreach(_.close())
//      println(allocator.toVerboseString)
      allocator.getAllocatedMemory shouldEqual allocatedMemBeforeQuery
    }

    it("should be able to do part keys queries") {
      val allocatedMemBeforeQuery = allocator.getAllocatedMemory
      val pke = PartKeysExec(
        QueryContext(),
        FlightPlanDispatcher(location, "test"),
        timeseriesDatasetWithMetric.ref,
        0,
        filters,
        false,
        0, 100000)

      val pkdce = PartKeysDistConcatExec(
        QueryContext(),
        FlightPlanDispatcher(location, "test"),
        Seq(pke)
      )

      val qRes4 = pkdce.dispatcher.dispatch(ExecPlanWithClientParams(pkdce, ClientParams(60000), querySession),
        UnsupportedChunkSource()).runToFuture.futureValue.asInstanceOf[QueryResult]

      val rvRows4 = qRes4.result.map { rv =>
        val rows = rv.rows().map(_.getAny(0).asInstanceOf[Map[String, String]]).toList
        rows
      }
      rvRows4 shouldEqual List(List(
        Map("_metric_" -> "cpu_usage", "_type_" -> "schemaID:60110", "host" -> "host2", "region" -> "region1"),
        Map("_metric_" -> "cpu_usage", "_type_" -> "schemaID:60110", "host" -> "host1", "region" -> "region1")))

      qRes4.result.head.asInstanceOf[ArrowSerializedRangeVector].vsrs.foreach(_.close())
      // println(allocator.toVerboseString)
      allocator.getAllocatedMemory shouldEqual allocatedMemBeforeQuery
    }

    it("should use zstd encoding on the wire when compression-enabled is true") {
      val encodingKey = Metadata.Key.of("grpc-encoding", Metadata.ASCII_STRING_MARSHALLER)
      @volatile var capturedEncoding: Option[String] = None

      val headerCapture = new ClientInterceptor {
        override def interceptCall[ReqT, RespT](method: MethodDescriptor[ReqT, RespT],
                                                callOptions: CallOptions,
                                                next: Channel): ClientCall[ReqT, RespT] =
          new SimpleForwardingClientCall[ReqT, RespT](next.newCall(method, callOptions)) {
            override def start(responseListener: ClientCall.Listener[RespT], headers: Metadata): Unit =
              super.start(new SimpleForwardingClientCallListener[RespT](responseListener) {
                override def onHeaders(responseHeaders: Metadata): Unit = {
                  capturedEncoding = Option(responseHeaders.get(encodingKey))
                  super.onHeaders(responseHeaders)
                }
              }, headers)
          }
      }

      val testAllocator = FlightAllocator.newChildAllocatorForTesting("CompressionTest", 0, 1000000)
      val channel = NettyChannelBuilder
        .forAddress("localhost", 38815)
        .usePlaintext()
        .intercept(ZstdClientInterceptor)
        .intercept(headerCapture)
        .compressorRegistry(ZstdCodecs.compressorRegistry)
        .decompressorRegistry(ZstdCodecs.decompressorRegistry)
        .build()
      val testClient = FlightGrpcUtils.createFlightClient(testAllocator, channel)
      try {
        val stream = testClient.getStream(new Ticket(FlightKryoSerDeser.serializeToBytes(mspe1)))
        try { while (stream.next()) {} } finally { stream.close() }
      } finally {
        testClient.close()
        testAllocator.close()
      }

      capturedEncoding shouldEqual Some("zstd")
    }

    it("should not use zstd encoding when client does not advertise zstd in grpc-accept-encoding") {
      val encodingKey = Metadata.Key.of("grpc-encoding", Metadata.ASCII_STRING_MARSHALLER)
      @volatile var capturedEncoding: Option[String] = None

      val headerCapture = new ClientInterceptor {
        override def interceptCall[ReqT, RespT](method: MethodDescriptor[ReqT, RespT],
                                                callOptions: CallOptions,
                                                next: Channel): ClientCall[ReqT, RespT] =
          new SimpleForwardingClientCall[ReqT, RespT](next.newCall(method, callOptions)) {
            override def start(responseListener: ClientCall.Listener[RespT], headers: Metadata): Unit =
              super.start(new SimpleForwardingClientCallListener[RespT](responseListener) {
                override def onHeaders(responseHeaders: Metadata): Unit = {
                  capturedEncoding = Option(responseHeaders.get(encodingKey))
                  super.onHeaders(responseHeaders)
                }
              }, headers)
          }
      }

      val testAllocator = FlightAllocator.newChildAllocatorForTesting("NoZstdAcceptTest", 0, 1000000)
      // No ZstdClientInterceptor — grpc-accept-encoding: zstd is never sent
      val channel = NettyChannelBuilder
        .forAddress("localhost", 38815)
        .usePlaintext()
        .intercept(headerCapture)
        .build()
      val testClient = FlightGrpcUtils.createFlightClient(testAllocator, channel)
      try {
        val stream = testClient.getStream(new Ticket(FlightKryoSerDeser.serializeToBytes(mspe1)))
        try { while (stream.next()) {} } finally { stream.close() }
      } finally {
        testClient.close()
        testAllocator.close()
      }

      capturedEncoding should not equal Some("zstd")
    }

    // ---- memory-safety tests for query-limit exceptions ----

    it("should return QueryError and not leak Arrow memory when checkResultBytes throws QueryLimitException") {
      // Enforce a tiny result-bytes limit (1 byte) so that the very first VSR drained inside
      // drainFinishedVsrs triggers checkResultBytes → QueryLimitException.  The bracket must
      // close every in-flight VSR even when the exception fires mid-drain.
      //
      // Use a dedicated child allocator so this test is fully self-contained and does not
      // interfere with the shared `allocator` managed by before/after.
      val testAllocator = FlightAllocator.newChildAllocatorForTesting("ResultBytesLimitTest", 0, 3000000)
      val tinyBytesLimit = PlannerParams(
        enforcedLimits = PerQueryLimits(execPlanResultBytes = 1L),
        warnLimits     = PerQueryLimits(execPlanResultBytes = 1L))
      val limitedContext = QueryContext(plannerParams = tinyBytesLimit)
      val limitedSession = QuerySession(limitedContext,
        QueryConfig.unitTestingQueryConfig.copy(enforceResultByteLimit = true),
        flightAllocator = Some(new FlightAllocator(testAllocator)))

      val allocatedMemBeforeQuery = testAllocator.getAllocatedMemory

      val mspe = MultiSchemaPartitionsExec(
        limitedContext,
        FlightPlanDispatcher(location, "test"),
        timeseriesDatasetWithMetric.ref,
        0,
        filters,
        chunkScanMethod, timeseriesDatasetWithMetric.schema.partition.options.metricColumn)
      mspe.addRangeVectorTransformer(PeriodicSamplesMapper(0, 1000, 100000, None, None))

      val qRes = mspe.dispatcher.dispatch(
        ExecPlanWithClientParams(mspe, ClientParams(60000), limitedSession),
        UnsupportedChunkSource()).runToFuture.futureValue

      // The query should fail with QueryLimitException delivered as a QueryError footer
      qRes shouldBe a[QueryError]
      qRes.asInstanceOf[QueryError].t shouldBe a[QueryLimitException]

      // Crucial: the bracket must have closed all in-flight VSRs — no Arrow memory should remain
      limitedSession.close()
      testAllocator.getAllocatedMemory shouldEqual allocatedMemBeforeQuery
      testAllocator.close()
    }

    it("should return QueryError and not leak Arrow memory when checkSamplesLimit throws QueryLimitException") {
      // Enforce a tiny samples limit (1 sample) so that checkSamplesLimit fires as soon as the
      // first range-vector's sample count is tallied, before any VSR is fully drained.
      // The bracket must still close all VSRs even though streaming aborted partway through.
      val testAllocator = FlightAllocator.newChildAllocatorForTesting("SamplesLimitTest", 0, 3000000)
      val tinySamplesLimit = PlannerParams(
        enforcedLimits = PerQueryLimits(execPlanSamples = 1),
        warnLimits     = PerQueryLimits(execPlanSamples = 1))
      val limitedContext = QueryContext(plannerParams = tinySamplesLimit)
      val limitedSession = QuerySession(limitedContext, QueryConfig.unitTestingQueryConfig,
        flightAllocator = Some(new FlightAllocator(testAllocator)))

      val allocatedMemBeforeQuery = testAllocator.getAllocatedMemory

      val mspe = MultiSchemaPartitionsExec(
        limitedContext,
        FlightPlanDispatcher(location, "test"),
        timeseriesDatasetWithMetric.ref,
        0,
        filters,
        chunkScanMethod, timeseriesDatasetWithMetric.schema.partition.options.metricColumn)
      mspe.addRangeVectorTransformer(PeriodicSamplesMapper(0, 1000, 100000, None, None))

      val qRes = mspe.dispatcher.dispatch(
        ExecPlanWithClientParams(mspe, ClientParams(60000), limitedSession),
        UnsupportedChunkSource()).runToFuture.futureValue

      // The query should fail with QueryLimitException delivered as a QueryError footer
      qRes shouldBe a[QueryError]
      qRes.asInstanceOf[QueryError].t shouldBe a[QueryLimitException]

      // Crucial: the bracket must have closed all in-flight VSRs — no Arrow memory should remain
      limitedSession.close()
      testAllocator.getAllocatedMemory shouldEqual allocatedMemBeforeQuery
      testAllocator.close()
    }

    it("should return QueryError and not leak Arrow memory when checkResultBytes throws on the second VSR") {
      // This test exercises the specific code path where:
      //   1. VSR1 is fully drained (putNext succeeds, VSR1 moved to freeVsrs)
      //   2. VSR2 is taken from finishedVsrs (ownership transferred),
      //      checkResultBytes fires, drainFinishedVsrs closes VSR2 inline before re-throwing
      //   3. The bracket release closes VSR3 (currentVsr) and VSR1 (in freeVsrs)
      //
      // Two full VSRs are produced by using step=1ms over 0..100000ms, giving 100001 periodic
      // samples per series.  Each binary record is ~20 bytes, so the first VSR fills at ~maxVecLen / 20
      // rows.  The two series together produce at least 2 full VSRs before the limit is breached.
      //
      // Limit: maxVecLen * 2.  Each full VSR body is ~1.25 * maxVecLen (data + offset/validity
      // overhead), so VSR1 passes but VSR1+VSR2 (~2.5 * maxVecLen) exceeds the limit.
      //
      // After the query errors, the client holds one registered VSR copy (VSR1).
      // limitedSession.close() releases it, returning testAllocator to allocatedMemBeforeQuery.
      val testAllocator = FlightAllocator.newChildAllocatorForTesting("ResultBytesSecondVsrTest", 0, 10000000)
      val limitBetweenTwoVsrs = ArrowSerializedRangeVectorOps.maxVecLen * 2L
      val twoVsrBytesLimit = PlannerParams(
        enforcedLimits = PerQueryLimits(execPlanResultBytes = limitBetweenTwoVsrs),
        warnLimits     = PerQueryLimits(execPlanResultBytes = limitBetweenTwoVsrs))
      val limitedContext = QueryContext(plannerParams = twoVsrBytesLimit)
      val limitedSession = QuerySession(limitedContext,
        QueryConfig.unitTestingQueryConfig.copy(enforceResultByteLimit = true),
        flightAllocator = Some(new FlightAllocator(testAllocator)))

      val allocatedMemBeforeQuery = testAllocator.getAllocatedMemory

      val mspe = MultiSchemaPartitionsExec(
        limitedContext,
        FlightPlanDispatcher(location, "test"),
        timeseriesDatasetWithMetric.ref, 0, filters, chunkScanMethod,
        timeseriesDatasetWithMetric.schema.partition.options.metricColumn)
      // step=1ms produces 100001 samples per series, overflowing the first VSR
      mspe.addRangeVectorTransformer(PeriodicSamplesMapper(0, 1, 100000, None, None))

      val qRes = mspe.dispatcher.dispatch(
        ExecPlanWithClientParams(mspe, ClientParams(60000), limitedSession),
        UnsupportedChunkSource()).runToFuture.futureValue

      qRes shouldBe a[QueryError]
      qRes.asInstanceOf[QueryError].t shouldBe a[QueryLimitException]

      // limitedSession.close() releases the client-side VSR1 copy registered in flightAllocator
      limitedSession.close()
      testAllocator.getAllocatedMemory shouldEqual allocatedMemBeforeQuery
      testAllocator.close()
    }

    it("should fail gracefully with a clean QueryError (no hang) and leak no memory when the server " +
       "per-request allocator throws a genuine Arrow OutOfMemoryException") {
      // Unlike the QueryLimitException tests above (which exercise the *soft* app-level
      // checkResultBytes/checkSamplesLimit guards), this test forces a *hard* Arrow allocator
      // failure: org.apache.arrow.memory.OutOfMemoryException thrown directly by
      // BufferAllocator.buffer() because even the response header can't fit. This reproduces the
      // scenario where the per-request child allocator (or, under concurrent load, the shared
      // server/root allocator) is exhausted mid-request, and exercises both:
      //   1. the header-send OOM being rethrown so the circuit breaker can see it, and
      //   2. the footer-send fallback in sendRespFooterAndComplete, since the footer
      //      (which also carries the full exception stack trace) will *also* overflow the
      //      same tiny allocator - the exact "double OOM" scenario that previously left the
      //      client blocked in a blocking stream.next() call with no response at all.
      //
      // A dedicated Flight server is started with an absurdly small
      // filodb.flight.server.per-request-allocator-limit so the very first allocation inside
      // executePhysicalPlanAndRespond (the response header ArrowBuf) always overflows it.
      val tinyAkkaPort = 33817
      val tinyFlightPort = FiloDBSinglePartitionFlightProducer.akkaPortToFlightPort(tinyAkkaPort)
      val tinyPerReqConfig = ConfigFactory.parseString(
        s"""filodb.flight.server.per-request-allocator-limit = 100000
           |akka.remote.netty.tcp.port = $tinyAkkaPort
           |""".stripMargin).withFallback(config).resolve()
      val tinyLocation = Location.forGrpcInsecure("localhost", tinyFlightPort)
      val tinyServer = FiloDBSinglePartitionFlightProducer.start(memStore, tinyPerReqConfig)

      val clientAllocator = FlightAllocator.newChildAllocatorForTesting("OomClientTest", 0, 3000000)
      val clientSession = QuerySession(QueryContext(), QueryConfig.unitTestingQueryConfig,
        flightAllocator = Some(new FlightAllocator(clientAllocator)))
      val allocatedMemBeforeQuery = clientAllocator.getAllocatedMemory
      val serverAllocBeforeQuery = FlightAllocator.serverAllocator.getAllocatedMemory

      try {
        val oomMspe = MultiSchemaPartitionsExec(
          QueryContext(),
          FlightPlanDispatcher(tinyLocation, "test"),
          timeseriesDatasetWithMetric.ref,
          0,
          filters,
          chunkScanMethod, timeseriesDatasetWithMetric.schema.partition.options.metricColumn)
        oomMspe.addRangeVectorTransformer(PeriodicSamplesMapper(0, 100, 100000, None, None))

        // futureValue is bounded by patienceConfig (5s) - if the server ever left the client
        // blocked in the blocking stream.next() call instead of sending a clean error, this
        // call fails the test with a timeout instead of hanging the test run.
        val qRes = oomMspe.dispatcher.dispatch(
          ExecPlanWithClientParams(oomMspe, ClientParams(60000), clientSession),
          UnsupportedChunkSource()).runToFuture.futureValue

        qRes shouldBe a[QueryError]

        // Client-side: no VSR was ever received, so closing the session must return the
        // client allocator to its pre-query baseline.
        clientSession.close()
        clientAllocator.getAllocatedMemory shouldEqual allocatedMemBeforeQuery

        // Server-side: the per-request allocator (a child of the shared serverAllocator) must
        // be fully reclaimed by the guaranteed querySession.close(), even though two
        // allocations (header, then footer) failed in a row. Poll briefly since the server's
        // cleanup runs asynchronously relative to the client observing the stream error.
        val deadline = System.currentTimeMillis() + 5000
        while (FlightAllocator.serverAllocator.getAllocatedMemory != serverAllocBeforeQuery &&
               System.currentTimeMillis() < deadline) {
          Thread.sleep(50)
        }
        FlightAllocator.serverAllocator.getAllocatedMemory shouldEqual serverAllocBeforeQuery

        // Prove the shared allocator hierarchy is still healthy afterwards: a normal query
        // against the main (non-tiny) server, sharing the same root/server allocator, must
        // still succeed - i.e. memory freed up by the failed request is usable by later ones.
        val allocatedMemBeforeFollowup = allocator.getAllocatedMemory
        val followupRes = mspe1.dispatcher.dispatch(
          ExecPlanWithClientParams(mspe1, ClientParams(60000), querySession),
          UnsupportedChunkSource()).runToFuture.futureValue.asInstanceOf[QueryResult]
        followupRes.result.head.asInstanceOf[ArrowSerializedRangeVector].vsrs.foreach(_.close())
        allocator.getAllocatedMemory shouldEqual allocatedMemBeforeFollowup
      } finally {
        tinyServer.shutdown()
        clientAllocator.close()
      }
    }

    /**
     * Runs `n` queries against a dedicated Flight server whose per-request allocator is too small for
     * any query, so each one fails with an Arrow OutOfMemoryException -- an error the circuit breaker
     * counts. The breaker opens after 2 such failures if it is enabled. Returns each query's error text.
     */
    def errorsFromAlwaysFailingServer(akkaPort: Int, breakerEnabled: Boolean, n: Int): Seq[String] = {
      val serverConfig = ConfigFactory.parseString(
        s"""filodb.flight.server.per-request-allocator-limit = 100000
           |filodb.query.circuit-breaker.enabled = $breakerEnabled
           |filodb.query.circuit-breaker.open-when-num-failures = 2
           |akka.remote.netty.tcp.port = $akkaPort
           |""".stripMargin).withFallback(config).resolve()
      val serverLocation = Location.forGrpcInsecure("localhost",
        FiloDBSinglePartitionFlightProducer.akkaPortToFlightPort(akkaPort))
      val failingServer = FiloDBSinglePartitionFlightProducer.start(memStore, serverConfig)
      val clientAllocator = FlightAllocator.newChildAllocatorForTesting(s"BreakerTest$akkaPort", 0, 3000000)
      try {
        (1 to n).map { _ =>
          val clientSession = QuerySession(QueryContext(), QueryConfig.unitTestingQueryConfig,
            flightAllocator = Some(new FlightAllocator(clientAllocator)))
          try {
            val plan = MultiSchemaPartitionsExec(QueryContext(), FlightPlanDispatcher(serverLocation, "test"),
              timeseriesDatasetWithMetric.ref, 0, filters, chunkScanMethod,
              timeseriesDatasetWithMetric.schema.partition.options.metricColumn)
            plan.addRangeVectorTransformer(PeriodicSamplesMapper(0, 100, 100000, None, None))
            plan.dispatcher.dispatch(ExecPlanWithClientParams(plan, ClientParams(60000), clientSession),
              UnsupportedChunkSource()).runToFuture.futureValue match {
              case QueryError(_, _, t) => s"${t.getClass.getName}: ${t.getMessage}"
              case other => fail(s"expected a QueryError from the failing server, got $other")
            }
          } finally {
            clientSession.close()
          }
        }
      } finally {
        failingServer.shutdown()
        clientAllocator.close()
      }
    }

    // A breaker rejection reaches the client as the ExecutionRejectedException in the response footer,
    // which names the CircuitBreaker. The OOM itself reaches it only as gRPC's generic
    // "There was an error servicing your request".
    def rejectedByBreaker(error: String): Boolean = error.contains("CircuitBreaker")

    it("should not reject queries with the circuit breaker when filodb.query.circuit-breaker.enabled is false") {
      // Disabled is the default. The Flight path used to protect every query with the breaker
      // regardless, so after 2 failures the following queries were rejected without running.
      val errors = errorsFromAlwaysFailingServer(33819, breakerEnabled = false, n = 4)
      withClue(errors.mkString("errors:\n", "\n", "\n")) {
        errors.size shouldEqual 4
        errors.filter(rejectedByBreaker) shouldBe empty
      }
    }

    it("should reject queries with the circuit breaker once it opens when filodb.query.circuit-breaker.enabled") {
      val errors = errorsFromAlwaysFailingServer(33821, breakerEnabled = true, n = 4)
      withClue(errors.mkString("errors:\n", "\n", "\n")) {
        errors.take(2).filter(rejectedByBreaker) shouldBe empty
        errors.drop(2).exists(rejectedByBreaker) shouldBe true
      }
    }
  }
}
