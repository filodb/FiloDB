package filodb.coordinator.queryplanner

import akka.actor.ActorSystem
import akka.testkit.TestProbe
import com.typesafe.config.ConfigFactory
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import filodb.coordinator.ShardMapper
import filodb.coordinator.client.QueryCommands.StaticSpreadProvider
import filodb.coordinator.flight.PromQLFlightRemoteExec
import filodb.core.{MetricsTestData, SpreadChange}
import filodb.core.metadata.Schemas
import filodb.core.query.Filter.{Equals, EqualsRegex}
import filodb.core.query.{ColumnFilter, PlannerParams, PromQlQueryParams, QueryConfig, QueryContext, RangeParams, RoutingConfig, RvRange}
import filodb.prometheus.ast.TimeStepParams
import filodb.prometheus.parse.Parser
import filodb.query.BinaryOperator.ADD
import filodb.query.InstantFunctionId.Ln
import filodb.query.{LabelAudit, LabelCardinality, LogicalPlan, PlanValidationSpec, SeriesKeysByFilters,
  TsCardinalities}
import filodb.query.exec._


class MultiPartitionPlannerSpec extends AnyFunSpec with Matchers with PlanValidationSpec{
  private implicit val system: ActorSystem = ActorSystem()
  private val node = TestProbe().ref

  private val mapper = new ShardMapper(32)
  for { i <- 0 until 32 } mapper.registerNode(Seq(i), node)

  private def mapperRef = mapper

  private val dataset = MetricsTestData.timeseriesDataset
  private val schemas = Schemas(dataset.schema)

  private val routingConfigString = "routing {\n  remote {\n    http {\n      timeout = 10000\n    }\n  }\n}"
  private val routingConfig = ConfigFactory.parseString(routingConfigString)

  private val config = ConfigFactory.load("application_test.conf")
    .getConfig("filodb.query").withFallback(routingConfig).resolve()
  private val queryConfig = QueryConfig(config)
    .copy(plannerSelector = Some("plannerSelector"),
      routingConfig = RoutingConfig(supportRemoteRawExport = true))

  val localPlanner = new SingleClusterPlanner(dataset, schemas, mapperRef, earliestRetainedTimestampFn = 0,
    queryConfig, "raw", spreadProvider = StaticSpreadProvider(SpreadChange(0, 1)))

  val startSeconds = 1000
  val endSeconds = 10000
  val localPartitionStart = 3000
  val lookbackMs = 300000
  val step = 100

  def partitions(timeRange: TimeRange): List[PartitionAssignment] = List(PartitionAssignment("local", "local-url",
    TimeRange(timeRange.startMs, timeRange.endMs), workUnit = "testWorkUnit"))

  def partitionsV2SinglePartition(timeRange: TimeRange): List[PartitionAssignmentV2] = List(
    PartitionAssignmentV2(Map("local" -> PartitionDetails("local", "local-url", None, 1.0f, "testWorkUnit")),
      TimeRange(timeRange.startMs, timeRange.endMs)))
  def partitionsV2MultiPartition(timeRange: TimeRange): List[PartitionAssignmentV2] = List(
    PartitionAssignmentV2(Map("local" -> PartitionDetails("local", "local-url", None, .5f, "testWorkUnit"),
      "remote" -> PartitionDetails("remote", "remote-url", None, .5f, "testWorkUnit")), TimeRange(timeRange.startMs, timeRange.endMs)))

  def partitionsV2MultiPartitionAssignments(timeRange: TimeRange): List[PartitionAssignmentV2] = List(
    PartitionAssignmentV2(Map("local" -> PartitionDetails("local", "local-url", None, .5f, "testWorkUnit"),
      "remote1" -> PartitionDetails("remote1", "remote-url", None, .5f, "testWorkUnit")),
      TimeRange(timeRange.startMs, timeRange.startMs + (timeRange.endMs - timeRange.startMs) / 2)),
    PartitionAssignmentV2(Map("local" -> PartitionDetails("local", "local-url", None, .5f, "testWorkUnit"),
      "remote2" -> PartitionDetails("remote2", "remote-url", None, .5f, "testWorkUnit")),
      TimeRange(timeRange.startMs + (timeRange.endMs - timeRange.startMs) / 2 + 1, timeRange.endMs)))

  def partitionsV2MultiPartitionAssignmentsOnlyWeightChange(timeRange: TimeRange): List[PartitionAssignmentV2] = List(
    PartitionAssignmentV2(Map("local" -> PartitionDetails("local", "local-url", None, .5f, "testWorkUnit"),
      "remote" -> PartitionDetails("remote1", "remote-url", None, .5f, "testWorkUnit")),
      TimeRange(timeRange.startMs, timeRange.startMs + (timeRange.endMs - timeRange.startMs) / 2)),
    PartitionAssignmentV2(Map("local" -> PartitionDetails("local", "local-url", None, .2f, "testWorkUnit"),
      "remote" -> PartitionDetails("remote2", "remote-url", None, .8f, "testWorkUnit")),
      TimeRange(timeRange.startMs + (timeRange.endMs - timeRange.startMs) / 2 + 1, timeRange.endMs)))

  it ("should not generate PromQlExec plan when partitions are local") {
    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] =
        List(PartitionAssignment("local", "local-url", TimeRange(timeRange.startMs, timeRange.endMs), workUnit = "testWorkUnit"))

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] =
        List(PartitionAssignment("local", "local-url", TimeRange(timeRange.startMs, timeRange.endMs), workUnit = "testWorkUnit"))
    }

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan("test{job = \"app\"}", TimeStepParams(1000, 100, 2000))

    val promQlQueryParams = PromQlQueryParams("test{job = \"app\"}", 1000, 100, 2000)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams,  plannerParams =
      PlannerParams(processMultiPartition = true)))

    execPlan.isInstanceOf[LocalPartitionDistConcatExec] shouldEqual (true)
    execPlan.children.length shouldEqual 2
    execPlan.children.head.isInstanceOf[MultiSchemaPartitionsExec] shouldEqual true
    execPlan.children.head.rangeVectorTransformers.head.isInstanceOf[PeriodicSamplesMapper] shouldEqual true
  }

  // this test case is NOT supported yet as we do not support partitions split
  // across time. MultiPartitionPlanner has the API and some preliminary logic written but the plans
  // generated are not correct. This test demonstrates this behavior and shows that the execution plans have
  // a hole in them, ie the data returned will be incomplete
  it ("should generate all PromQlRemoteExec plan") {

    def twoPartitions(timeRange: TimeRange): List[PartitionAssignment] = List(
      PartitionAssignment("remote", "remote-url", TimeRange(startSeconds * 1000 - lookbackMs,
        localPartitionStart * 1000 - 1), workUnit = "testWorkUnit"), PartitionAssignment("remote2", "remote-url2",
        TimeRange(localPartitionStart * 1000, endSeconds * 1000), workUnit = "testWorkUnit"))

    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = {
        if (routingKey.equals(Map("job" -> "app"))) twoPartitions(timeRange)
        else Nil
      }

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] = twoPartitions(timeRange)

    }
    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan("test{job = \"app\"}", TimeStepParams(startSeconds, step, endSeconds))

    val promQlQueryParams = PromQlQueryParams("test{job = \"app\"}", startSeconds, step, endSeconds)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams, plannerParams =
      PlannerParams(processMultiPartition = true)))
    val expectedPlanTree = s"""E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
                              |-E~PromQlRemoteExec(PromQlQueryParams(test{job="app"},1000,100,2999,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
                              |-T~PeriodicSamplesMapper(start=3000000, step=100000, end=3599000, window=None, functionId=None, rawSource=false, offsetMs=None)
                              |--E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
                              |---E~PromQlRemoteExec(PromQlQueryParams(test{job="app"}[900s],3599,1,3599,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
                              |---E~PromQlRemoteExec(PromQlQueryParams(test{job="app"}[900s],3599,1,3599,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url2, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
                              |-E~PromQlRemoteExec(PromQlQueryParams(test{job="app"},3600,100,10000,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url2, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))""".stripMargin

    validatePlan(execPlan, expectedPlanTree)
  }

  it("should generate correct plan for multi-partition absent_over_time") {
    // Setup: Use PartitionAssignmentV2 with multiple partitions covering the same time range
    // This tests the scenario where data is distributed across partitions but not split across time
    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = Nil

      override def getPartitionsTrait(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignmentTrait] = {
        if (routingKey.equals(Map("job" -> "app1"))) {
          List(PartitionAssignmentV2(
            Map(
              "local" -> PartitionDetails("local", "local-url", None, 0.5f, "testWorkUnit"),
              "remote" -> PartitionDetails("remote", "remote-url", None, 0.5f, "testWorkUnit")
            ),
            TimeRange(1000 * 1000, 10000 * 1000)
          ))
        } else Nil
      }

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] = Nil
    }

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan("""absent_over_time(test{job = "app1"}[10m])""",
      TimeStepParams(1000, 100, 10000))

    val promQlQueryParams = PromQlQueryParams("""absent_over_time(test{job = "app1"}[10m])""", 1000, 100, 10000)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams, plannerParams =
      PlannerParams(processMultiPartition = true)))

    // With PartitionAssignmentV2 (multiple partitions, same time range), the plan structure should be:
    // LocalPartitionReduceAggregateExec (aggregates results from multiple partitions)
    //   |- Children: one exec plan per partition (local + remote)
    // The absent_over_time is converted to Last + Sum + AbsentFunctionMapper

    // Top level should be LocalPartitionReduceAggregateExec with AbsentFunctionMapper
    execPlan.isInstanceOf[LocalPartitionReduceAggregateExec] shouldEqual true
    execPlan.rangeVectorTransformers.nonEmpty shouldBe true

    // AbsentFunctionMapper should include the column filters from the query
    val expectedFilters = List(
      ColumnFilter("job", Equals("app1")),
      ColumnFilter("__name__", Equals("test"))
    )
    execPlan.rangeVectorTransformers.head shouldBe AbsentFunctionMapper(
      expectedFilters,
      RangeParams(1000, 100, 10000),
      "__name__"
    )

    // Should have children for both local and remote partitions
    val reduceExec = execPlan.asInstanceOf[LocalPartitionReduceAggregateExec]
    reduceExec.children.nonEmpty shouldBe true

    // The structure is:
    // LocalPartitionReduceAggregateExec (Sum aggregation)
    //   |- MultiPartitionDistConcatExec (wraps local partition execution)
    //   |- PromQlRemoteExec (remote partition with converted query)

    // Find the PromQlRemoteExec child (may be nested)
    def findRemoteExec(plan: ExecPlan): Option[PromQlRemoteExec] = {
      plan match {
        case remote: PromQlRemoteExec => Some(remote)
        case parent if parent.children.nonEmpty => parent.children.flatMap(findRemoteExec).headOption
        case _ => None
      }
    }

    val remoteExec = findRemoteExec(reduceExec)
    remoteExec shouldBe defined

    // Verify the query sent to remote partition uses "last" instead of "absent_over_time"
    val remoteQuery = remoteExec.get.queryContext.origQueryParams.asInstanceOf[PromQlQueryParams].promQl
    remoteQuery should include("last")
    remoteQuery should not include "absent_over_time"
  }

  it("should generate correct plan for multi-partition absent_over_time with the plan") {
    // Setup: Use PartitionAssignmentV2 with multiple partitions covering the same time range
    // This tests the scenario where data is distributed across partitions but not split across time
    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = Nil

      override def getPartitionsTrait(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignmentTrait] = {
        if (routingKey.equals(Map("job" -> "app1"))) {
          List(PartitionAssignmentV2(
            Map(
              "local" -> PartitionDetails("local", "local-url", None, 0.5f, "testWorkUnit"),
              "remote" -> PartitionDetails("remote", "remote-url", None, 0.5f, "testWorkUnit")
            ),
            TimeRange(1000 * 1000, 10000 * 1000)
          ))
        } else Nil
      }

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] = Nil
    }

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan("""absent_over_time(test{job = "app1"}[10m])""",
      TimeStepParams(1000, 100, 10000))

    val promQlQueryParams = PromQlQueryParams("""absent_over_time(test{job = "app1"}[10m])""", 1000, 100, 10000)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams, plannerParams =
      PlannerParams(processMultiPartition = true)))
    val expectedPlanTree =
      s"""T~AbsentFunctionMapper(columnFilter=List(ColumnFilter(job,Equals(app1)), ColumnFilter(__name__,Equals(test))) rangeParams=RangeParams(1000,100,10000) metricColumn=__name__)
         |-E~LocalPartitionReduceAggregateExec(aggrOp=Sum, aggrParams=List()) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
         |--T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
         |---E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
         |----E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#639576252],raw)
         |-----T~PeriodicSamplesMapper(start=1000000, step=100000, end=10000000, window=Some(600000), functionId=Some(Last), rawSource=true, offsetMs=None)
         |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=7, chunkMethod=TimeRangeChunkScan(400000,10000000), filters=List(ColumnFilter(job,Equals(app1)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#639576252],raw)
         |-----T~PeriodicSamplesMapper(start=1000000, step=100000, end=10000000, window=Some(600000), functionId=Some(Last), rawSource=true, offsetMs=None)
         |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=23, chunkMethod=TimeRangeChunkScan(400000,10000000), filters=List(ColumnFilter(job,Equals(app1)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#639576252],raw)
         |----E~PromQlRemoteExec(PromQlQueryParams(last(test{job="app1"}[600s]),1000,100,10000,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))""".stripMargin
    validatePlan(execPlan, expectedPlanTree)
  }

  it ("should generate simple plan for one local partition for TopLevelSubquery") {
    val p1StartSecs = 1000
    val p1EndSecs = 12000
    val stepSecs = 100
    val queryStartSecs = 12000
    val subqueryLookbackSecs = 9000
    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] =
        List(PartitionAssignment("local", "local-url", TimeRange(timeRange.startMs, timeRange.endMs), workUnit = "testWorkUnit"))

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] =
        List(PartitionAssignment("local", "local-url", TimeRange(timeRange.startMs, timeRange.endMs), workUnit = "testWorkUnit"))
    }
    val engine = new MultiPartitionPlanner(
      partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false
    )
    val lp = Parser.queryRangeToLogicalPlan(
      """test{job = "app"}[9000s:100s]""", TimeStepParams(queryStartSecs, 0, queryStartSecs)
    )
    val promQlQueryParams = PromQlQueryParams("""test{job = "app"}[9000s:100s]""", queryStartSecs, 0, queryStartSecs)
    val execPlan = engine.materialize(
      lp,
      QueryContext(origQueryParams = promQlQueryParams, plannerParams = PlannerParams(processMultiPartition = true))
    )
    val expectedPlan =
      """E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#1820520048],raw)
        |-T~PeriodicSamplesMapper(start=3000000, step=100000, end=12000000, window=None, functionId=None, rawSource=true, offsetMs=None)
        |--E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(2700000,12000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#1820520048],raw)
        |-T~PeriodicSamplesMapper(start=3000000, step=100000, end=12000000, window=None, functionId=None, rawSource=true, offsetMs=None)
        |--E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(2700000,12000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#1820520048],raw)""".stripMargin
    validatePlan(execPlan, expectedPlan)
  }

  // not supported in production
  // returns incomplete results
  // 12/07/21
  //  it ("should generate time split PromQlRemoteExec plans for TopLevelSubquery") {
  //    val p1StartSecs = 1000
  //    val p1EndSecs = 6999
  //    val p2StartSecs = 7000
  //    val p2EndSecs = 15000
  //    val stepSecs = 100
  //    val queryStartSecs = 12000
  //    val subqueryLookbackSecs = 9000
  //
  //    def twoPartitions(): List[PartitionAssignment] = List(
  //      PartitionAssignment("remote", "remote-url", TimeRange(p1StartSecs * 1000, p1EndSecs * 1000), workUnit = "testWorkUnit"),
  //      PartitionAssignment("remote2", "remote-url2", TimeRange(p2StartSecs * 1000, p2EndSecs * 1000), workUnit = "testWorkUnit")
  //    )
  //
  //    val partitionLocationProvider = new PartitionLocationProvider {
  //      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = {
  //        if (routingKey.equals(Map("job" -> "app"))) twoPartitions().filter(
  //          (p: PartitionAssignment) => {
  //            val startWithinPartition = (p.timeRange.startMs <= timeRange.startMs) && (p.timeRange.endMs > timeRange.startMs)
  //            val endWithinPartition = (p.timeRange.startMs <= timeRange.endMs) && (p.timeRange.endMs > timeRange.endMs)
  //            val partitionWithinInterval = (p.timeRange.startMs >= timeRange.startMs) && (p.timeRange.endMs < timeRange.endMs)
  //            startWithinPartition || endWithinPartition || partitionWithinInterval
  //          })
  //        else Nil
  //      }
  //      override def getAuthorizedPartitions(timeRange: TimeRange): List[PartitionAssignment] = twoPartitions()
  //    }
  //    val engine = new MultiPartitionPlanner(
  //      partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false
  //    )
  //    val lp = Parser.queryRangeToLogicalPlan(
  //      """test{job = "app"}[9000s:100s]""", TimeStepParams(queryStartSecs, 0, queryStartSecs)
  //    )
  //    val promQlQueryParams = PromQlQueryParams("""test{job = "app"}[9000s:100s]""", queryStartSecs, 0, queryStartSecs)
  //    val execPlan = engine.materialize(
  //      lp,
  //      QueryContext(origQueryParams = promQlQueryParams, plannerParams = PlannerParams(processMultiPartition = true))
  //    )
  //    // note that start of the second partition is 7400, not 7000 that we would logically expect
  //    // this comes  from the logic in MultiPartitionPlannerSpec.materializePeriodicAndRawSeries()
  //    // val numStepsInPrevPartition = (p.timeRange.startMs - prevPartitionStart + lookBackMs) / stepMs
  //    // (7000 - 3000 +300) / 100 = 43
  //    // val lastPartitionInstant = prevPartitionStart + numStepsInPrevPartition * stepMs
  //    //  3000 + 43*100 = 7300
  //    // val start = lastPartitionInstant + stepMs
  //    // 7300+100=7400
  //    // overall the above is broken, in this particular query, we don't even have a lookback technically, it
  //    // comes from the stalesness interval that is infused into the periodic series logical plan in the
  //    // constructor when we create PeriodicSeries in Vector.
  //    // Even if we did not have stale interval baked in the PeriodicSeries, it would be added by method
  //    // LogicalPlanUtils.getLookBackMillis()
  //    // ie if logical plan does not return lookback, default stale interval would be used instead
  //    val expectedPlan =
  //      """E~StitchRvsExec() on InProcessPlanDispatcher(filodb.core.query.QueryConfig@5ae1c281)
  //      |-E~PromQlRemoteExec(PromQlQueryParams(test{job="app"},3000,100,6999,None,false), PlannerParams(filodb,None,None,None,None,30000,1000000,100000,100000,18000000,None,None,None,false,86400000,86400000,false,true,false,false), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(filodb.core.query.QueryConfig@5ae1c281)
  //      |-E~PromQlRemoteExec(PromQlQueryParams(test{job="app"},7400,100,15000,None,false), PlannerParams(filodb,None,None,None,None,30000,1000000,100000,100000,18000000,None,None,None,false,86400000,86400000,false,true,false,false), queryEndpoint=remote-url2, requestTimeoutMs=10000) on InProcessPlanDispatcher(filodb.core.query.QueryConfig@5ae1c281)""".stripMargin
  //    validatePlan(execPlan, expectedPlan)
  //  }

  // not supported in production
  // currently returns incomplete results
  // 12/07/21
  //  it ("should generate timesplit local and PromQlRemoteExec plan for TopLevelSubquery") {
  //    val p1StartSecs = 1000
  //    val p1EndSecs = 6999
  //    val p2StartSecs = 7000
  //    val p2EndSecs = 15000
  //    val stepSecs = 100
  //    val queryStartSecs = 12000
  //    val subqueryLookbackSecs = 9000
  //
  //    def twoPartitions(): List[PartitionAssignment] = List(
  //      PartitionAssignment("remote", "remote-url", TimeRange(p1StartSecs * 1000, p1EndSecs * 1000), workUnit = "testWorkUnit"),
  //      PartitionAssignment("local", "local-url", TimeRange(p2StartSecs * 1000, p2EndSecs * 1000), workUnit = "testWorkUnit")
  //    )
  //
  //    val partitionLocationProvider = new PartitionLocationProvider {
  //      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = {
  //        if (routingKey.equals(Map("job" -> "app"))) twoPartitions().filter(
  //          (p: PartitionAssignment) => {
  //            val startWithinPartition = (p.timeRange.startMs <= timeRange.startMs) && (p.timeRange.endMs > timeRange.startMs)
  //            val endWithinPartition = (p.timeRange.startMs <= timeRange.endMs) && (p.timeRange.endMs > timeRange.endMs)
  //            val partitionWithinInterval = (p.timeRange.startMs >= timeRange.startMs) && (p.timeRange.endMs < timeRange.endMs)
  //            startWithinPartition || endWithinPartition || partitionWithinInterval
  //          })
  //        else Nil
  //      }
  //      override def getAuthorizedPartitions(timeRange: TimeRange): List[PartitionAssignment] = twoPartitions()
  //    }
  //    val engine = new MultiPartitionPlanner(
  //      partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false
  //    )
  //    val lp = Parser.queryRangeToLogicalPlan(
  //      """test{job = "app"}[9000s:100s]""", TimeStepParams(queryStartSecs, 0, queryStartSecs)
  //    )
  //    val promQlQueryParams = PromQlQueryParams("""test{job = "app"}[9000s:100s]""", queryStartSecs, 0, queryStartSecs)
  //    val execPlan = engine.materialize(
  //      lp,
  //      QueryContext(origQueryParams = promQlQueryParams, plannerParams = PlannerParams(processMultiPartition = true))
  //    )
  //    // same as in "should generate timesplit PromQlRemoteExec plans for TopLevelSubquery"
  //    // start  of 7400 does not make sense, instead we should have done:
  //    // E~StitchRvsExec
  //    // |-T~PeriodicSamplesMapper
  //    // |--E~MultiSchemaParitionsExec //essentially raw data
  //    // |--E~PromQLRemoteExec //essentially raw data
  //    // if extracting raw data to some node above is too expensive
  //    // we could have extracted raw data only for the overlap though it's going to be considerably more complex
  //    val expectedPlan =
  //      """E~StitchRvsExec() on InProcessPlanDispatcher(filodb.core.query.QueryConfig@62b57479)
  //         |-E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-2031724201],raw)
  //         |--T~PeriodicSamplesMapper(start=7400000, step=100000, end=15000000, window=None, functionId=None, rawSource=true, offsetMs=None)
  //         |---E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(7100000,15000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-2031724201],raw)
  //         |--T~PeriodicSamplesMapper(start=7400000, step=100000, end=15000000, window=None, functionId=None, rawSource=true, offsetMs=None)
  //         |---E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(7100000,15000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-2031724201],raw)
  //         |-E~PromQlRemoteExec(PromQlQueryParams(test{job="app"},3000,100,6999,None,false), PlannerParams(filodb,None,None,None,None,30000,1000000,100000,100000,18000000,None,None,None,false,86400000,86400000,false,true,false,false), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(filodb.core.query.QueryConfig@62b57479)""".stripMargin
  //    validatePlan(execPlan, expectedPlan)
  //  }

  // the only way we might hit two partitions that are not time split is if we have a binary join, ie one time series
  // lives in one partition, and another one lives in another.
  it ("should generate plan over remote and local partitions which are NOT time split for TopLevelSubquery") {
    val stepSecs = 100
    val queryStartSecs = 12000
    val subqueryLookbackSecs = 9000

    def partitions(timeRange: TimeRange): List[PartitionAssignment] = List(PartitionAssignment("remote", "remote-url",
      TimeRange(timeRange.startMs, timeRange.endMs), workUnit = "testWorkUnit"))

    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = {
        if (routingKey.equals(Map("job" -> "app1")))
          List(PartitionAssignment("remote", "remote-url", TimeRange(timeRange.startMs,timeRange.endMs), workUnit = "testWorkUnit"))
        else
          List(PartitionAssignment("local", "local-url", TimeRange(timeRange.startMs,timeRange.endMs), workUnit = "testWorkUnit"))
      }

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)
    }

    val engine = new MultiPartitionPlanner(
      partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false
    )
    val query = """(test{job = "app1"} + test{job = "app2"})[9000s:100s]"""
    val lp = Parser.queryRangeToLogicalPlan(
      query,
      TimeStepParams(queryStartSecs, step, queryStartSecs),
      Parser.Antlr
    )
    val promQlQueryParams = PromQlQueryParams(query, queryStartSecs, step, queryStartSecs)
    val execPlan = engine.materialize(
      lp, QueryContext(
        origQueryParams = promQlQueryParams,  plannerParams = PlannerParams(processMultiPartition = true)
      )
    )
    val expectedPlan =
      """E~BinaryJoinExec(binaryOp=ADD, on=None, ignoring=List()) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
        |-E~PromQlRemoteExec(PromQlQueryParams(test{job="app1"},3000,100,12000,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
        |-E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-763739679],raw)
        |--T~PeriodicSamplesMapper(start=3000000, step=100000, end=12000000, window=None, functionId=None, rawSource=true, offsetMs=None)
        |---E~MultiSchemaPartitionsExec(dataset=timeseries, shard=15, chunkMethod=TimeRangeChunkScan(2700000,12000000), filters=List(ColumnFilter(job,Equals(app2)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-763739679],raw)
        |--T~PeriodicSamplesMapper(start=3000000, step=100000, end=12000000, window=None, functionId=None, rawSource=true, offsetMs=None)
        |---E~MultiSchemaPartitionsExec(dataset=timeseries, shard=31, chunkMethod=TimeRangeChunkScan(2700000,12000000), filters=List(ColumnFilter(job,Equals(app2)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-763739679],raw)""".stripMargin
    validatePlan(execPlan, expectedPlan)
  }

  // the only way we might hit two partitions that are not time split is if we have a binary join, ie one time series
  // lives in one partition, and another one lives in another.
  it ("should generate plan over two remote partitions which are NOT time split for TopLevelSubquery") {
    val stepSecs = 100
    val queryStartSecs = 12000
    val subqueryLookbackSecs = 9000

    def partitions(timeRange: TimeRange): List[PartitionAssignment] = List(PartitionAssignment("remote", "remote-url",
      TimeRange(timeRange.startMs, timeRange.endMs), workUnit = "testWorkUnit"))

    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = {
        if (routingKey.equals(Map("job" -> "app1")))
          List(PartitionAssignment("remote1", "remote-url1", TimeRange(timeRange.startMs,timeRange.endMs), workUnit = "testWorkUnit"))
        else
          List(PartitionAssignment("remote2", "remote-url2", TimeRange(timeRange.startMs,timeRange.endMs), workUnit = "testWorkUnit"))
      }

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)
    }

    val engine = new MultiPartitionPlanner(
      partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false
    )
    val query = """(test{job = "app1"} + test{job = "app2"})[9000s:100s]"""
    val lp = Parser.queryRangeToLogicalPlan(
      query,
      TimeStepParams(queryStartSecs, step, queryStartSecs),
      Parser.Antlr
    )
    val promQlQueryParams = PromQlQueryParams(query, queryStartSecs, step, queryStartSecs)
    val execPlan = engine.materialize(
      lp, QueryContext(
        origQueryParams = promQlQueryParams,  plannerParams = PlannerParams(processMultiPartition = true)
      )
    )
    execPlan.printTree()
    val expectedPlan = {
      """E~BinaryJoinExec(binaryOp=ADD, on=None, ignoring=List()) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
        |-E~PromQlRemoteExec(PromQlQueryParams(test{job="app1"},3000,100,12000,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url1, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
        |-E~PromQlRemoteExec(PromQlQueryParams(test{job="app2"},3000,100,12000,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url2, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))""".stripMargin
    }
    validatePlan(execPlan, expectedPlan)
  }

  // the only way we might hit two partitions that are not time split is if we have a binary join, ie one time series
  // lives in one partition, and another one lives in another.
  it ("should generate plan over remote and local partitions which are NOT time split for TopLevelSubquery /w func") {
    val stepSecs = 100
    val queryStartSecs = 12000
    val subqueryLookbackSecs = 9000

    def partitions(timeRange: TimeRange): List[PartitionAssignment] = List(PartitionAssignment("remote", "remote-url",
      TimeRange(timeRange.startMs, timeRange.endMs), workUnit = "testWorkUnit"))

    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = {
        if (routingKey.equals(Map("job" -> "app1")))
          List(PartitionAssignment("remote", "remote-url", TimeRange(timeRange.startMs,timeRange.endMs), workUnit = "testWorkUnit"))
        else
          List(PartitionAssignment("local", "local-url", TimeRange(timeRange.startMs,timeRange.endMs), workUnit = "testWorkUnit"))
      }

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)
    }

    val engine = new MultiPartitionPlanner(
      partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false
    )
    val query = """sum((test{job = "app1"} + test{job = "app2"}))[9000s:100s]"""
    val lp = Parser.queryRangeToLogicalPlan(
      query,
      TimeStepParams(queryStartSecs, step, queryStartSecs),
      Parser.Antlr
    )
    val promQlQueryParams = PromQlQueryParams(query, queryStartSecs, step, queryStartSecs)
    val execPlan = engine.materialize(
      lp, QueryContext(
        origQueryParams = promQlQueryParams,  plannerParams = PlannerParams(processMultiPartition = true)
      )
    )
    val expectedPlan =
      """T~AggregatePresenter(aggrOp=Sum, aggrParams=List(), rangeParams=RangeParams(12000,100,12000))
        |-E~MultiPartitionReduceAggregateExec(aggrOp=Sum, aggrParams=List()) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
        |--E~LocalPartitionReduceAggregateExec(aggrOp=Sum, aggrParams=List()) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-3#887456173],raw)
        |---T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
        |----E~BinaryJoinExec(binaryOp=ADD, on=None, ignoring=List()) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-3#887456173],raw)
        |-----T~PeriodicSamplesMapper(start=3000000, step=100000, end=12000000, window=None, functionId=None, rawSource=true, offsetMs=None)
        |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=7, chunkMethod=TimeRangeChunkScan(2700000,12000000), filters=List(ColumnFilter(job,Equals(app1)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-3#887456173],raw)
        |-----T~PeriodicSamplesMapper(start=3000000, step=100000, end=12000000, window=None, functionId=None, rawSource=true, offsetMs=None)
        |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=23, chunkMethod=TimeRangeChunkScan(2700000,12000000), filters=List(ColumnFilter(job,Equals(app1)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-3#887456173],raw)
        |-----T~PeriodicSamplesMapper(start=3000000, step=100000, end=12000000, window=None, functionId=None, rawSource=true, offsetMs=None)
        |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=15, chunkMethod=TimeRangeChunkScan(2700000,12000000), filters=List(ColumnFilter(job,Equals(app2)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-3#887456173],raw)
        |-----T~PeriodicSamplesMapper(start=3000000, step=100000, end=12000000, window=None, functionId=None, rawSource=true, offsetMs=None)
        |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=31, chunkMethod=TimeRangeChunkScan(2700000,12000000), filters=List(ColumnFilter(job,Equals(app2)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-3#887456173],raw)
        |--E~PromQlRemoteExec(PromQlQueryParams(sum((test{job="app1"} + test{job="app2"})),12000,100,12000,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,true,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))""".stripMargin
    validatePlan(execPlan, expectedPlan)
  }


  it ("one remote partition should work for SubqueryWithWindowing") {
    val stepSecs = 120
    val queryStartSecs = 1200
    val queryEndSecs = 1800
    def onePartition(timeRange: TimeRange): List[PartitionAssignment] = List(
      PartitionAssignment(
        "remote", "remote-url", TimeRange(startSeconds * 1000 - lookbackMs, endSeconds * 1000),
        workUnit = "testWorkUnit"
      )
    )
    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = {
        if (routingKey.equals(Map("job" -> "app"))) onePartition(timeRange)
        else Nil
      }
      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] = onePartition(timeRange)
    }
    val query = "avg_over_time(test{job = \"app\"}[10m:1m])"
    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan(query, TimeStepParams(queryStartSecs, step, queryEndSecs), Parser.Antlr)
    val promQlQueryParams = PromQlQueryParams(query, queryStartSecs, step, queryEndSecs)
    val execPlan = engine.materialize(
      lp,
      QueryContext(origQueryParams = promQlQueryParams, plannerParams = PlannerParams(processMultiPartition = true))
    )
    val expectedPlan =
      """E~PromQlRemoteExec(PromQlQueryParams(avg_over_time(test{job="app"}[600s:60s]),1200,100,1800,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))"""

    validatePlan(execPlan, expectedPlan)
  }

  it ("one local partition should work for SubqueryWithWindowing") {
    val stepSecs = 120
    val queryStartSecs = 1200
    val queryEndSecs = 1800
    val p1StartSecs = 600
    val p1EndSecs = 1800

    def onePartition(timeRange: TimeRange): List[PartitionAssignment] = List(
      PartitionAssignment(
        "local", "local-url", TimeRange(p1StartSecs * 1000, p1EndSecs * 1000),
        workUnit = "testWorkUnit"
      )
    )
    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = {
        if (routingKey.equals(Map("job" -> "app"))) onePartition(timeRange)
        else Nil
      }
      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] = onePartition(timeRange)
    }
    val query = "avg_over_time(test{job = \"app\"}[10m:1m])"
    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan(query, TimeStepParams(queryStartSecs, stepSecs, queryEndSecs), Parser.Antlr)
    val promQlQueryParams = PromQlQueryParams(query, queryStartSecs, stepSecs, queryEndSecs)
    val execPlan = engine.materialize(
      lp,
      QueryContext(origQueryParams = promQlQueryParams, plannerParams = PlannerParams(processMultiPartition = true))
    )
    val expectedPlan = {
      """E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#64113238],raw)
        |-T~PeriodicSamplesMapper(start=1200000, step=120000, end=1800000, window=Some(600000), functionId=Some(AvgOverTime), rawSource=false, offsetMs=None)
        |--T~PeriodicSamplesMapper(start=600000, step=60000, end=1800000, window=None, functionId=None, rawSource=true, offsetMs=None)
        |---E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(300000,1800000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#64113238],raw)
        |-T~PeriodicSamplesMapper(start=1200000, step=120000, end=1800000, window=Some(600000), functionId=Some(AvgOverTime), rawSource=false, offsetMs=None)
        |--T~PeriodicSamplesMapper(start=600000, step=60000, end=1800000, window=None, functionId=None, rawSource=true, offsetMs=None)
        |---E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(300000,1800000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#64113238],raw)""".stripMargin
    }
    validatePlan(execPlan, expectedPlan)
  }

  it ("local and remote partition should work for SubqueryWithWindowing") {
    val stepSecs = 120
    val queryStartSecs = 1200
    val queryEndSecs = 1800
    val pStartSecs = 600
    val pEndSecs = 1800


    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = {
        if (routingKey.equals(Map("job" -> "app1")))
          List(PartitionAssignment("remote", "remote-url", TimeRange(pStartSecs * 1000, pEndSecs * 1000), workUnit = "testWorkUnit"))
        else
          List(PartitionAssignment("local", "local-url", TimeRange(pStartSecs * 1000, pEndSecs * 1000), workUnit = "testWorkUnit"))
      }

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)
    }

    val query = """avg_over_time((test{job = "app1"} + test{job = "app2"})[10m:1m])"""
    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan(query, TimeStepParams(queryStartSecs, stepSecs, queryEndSecs), Parser.Antlr)
    val promQlQueryParams = PromQlQueryParams(query, queryStartSecs, stepSecs, queryEndSecs)
    val execPlan = engine.materialize(
      lp,
      QueryContext(origQueryParams = promQlQueryParams, plannerParams = PlannerParams(processMultiPartition = true))
    )
    val expectedPlan =
      """T~PeriodicSamplesMapper(start=1200000, step=120000, end=1800000, window=Some(600000), functionId=Some(AvgOverTime), rawSource=false, offsetMs=None)
        |-E~BinaryJoinExec(binaryOp=ADD, on=None, ignoring=List()) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
        |--E~PromQlRemoteExec(PromQlQueryParams(test{job="app1"},600,60,1800,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
        |--E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-763739679],raw)
        |---T~PeriodicSamplesMapper(start=600000, step=60000, end=1800000, window=None, functionId=None, rawSource=true, offsetMs=None)
        |----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=15, chunkMethod=TimeRangeChunkScan(300000,1800000), filters=List(ColumnFilter(job,Equals(app2)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-763739679],raw)
        |---T~PeriodicSamplesMapper(start=600000, step=60000, end=1800000, window=None, functionId=None, rawSource=true, offsetMs=None)
        |----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=31, chunkMethod=TimeRangeChunkScan(300000,1800000), filters=List(ColumnFilter(job,Equals(app2)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-763739679],raw)""".stripMargin
    validatePlan(execPlan, expectedPlan)
  }

  it ("local and remote partition should work for SubqueryWithWindowing with nested subqueries") {
    val stepSecs = 120
    val queryStartSecs = 1200
    val queryEndSecs = 1800
    val pStartSecs = 600
    val pEndSecs = 1800


    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = {
        if (routingKey.equals(Map("job" -> "app1")))
          List(PartitionAssignment("remote", "remote-url", TimeRange(pStartSecs * 1000, pEndSecs * 1000), workUnit = "testWorkUnit"))
        else
          List(PartitionAssignment("local", "local-url", TimeRange(pStartSecs * 1000, pEndSecs * 1000), workUnit = "testWorkUnit"))
      }

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)
    }

    val query = """min_over_time((sum_over_time(sum(test{job = "app1"})[10m:1m]) + sum_over_time(sum(test{job = "app2"})[10m:1m]))[10m:1m])"""
    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan(query, TimeStepParams(queryStartSecs, stepSecs, queryEndSecs), Parser.Antlr)
    val promQlQueryParams = PromQlQueryParams(query, queryStartSecs, stepSecs, queryEndSecs)
    val execPlan = engine.materialize(
      lp,
      QueryContext(origQueryParams = promQlQueryParams, plannerParams = PlannerParams(processMultiPartition = true))
    )
    val expectedPlan =
      """T~PeriodicSamplesMapper(start=1200000, step=120000, end=1800000, window=Some(600000), functionId=Some(MinOverTime), rawSource=false, offsetMs=None)
        |-E~BinaryJoinExec(binaryOp=ADD, on=None, ignoring=List()) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
        |--E~PromQlRemoteExec(PromQlQueryParams(sum_over_time(sum(test{job="app1"})[600s:60s]),600,60,1800,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
        |--T~PeriodicSamplesMapper(start=600000, step=60000, end=1800000, window=Some(600000), functionId=Some(SumOverTime), rawSource=false, offsetMs=None)
        |---T~AggregatePresenter(aggrOp=Sum, aggrParams=List(), rangeParams=RangeParams(0,60,1800))
        |----E~LocalPartitionReduceAggregateExec(aggrOp=Sum, aggrParams=List()) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-763739679],raw)
        |-----T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
        |------T~PeriodicSamplesMapper(start=0, step=60000, end=1800000, window=None, functionId=None, rawSource=true, offsetMs=None)
        |-------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=15, chunkMethod=TimeRangeChunkScan(-300000,1800000), filters=List(ColumnFilter(job,Equals(app2)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-763739679],raw)
        |-----T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
        |------T~PeriodicSamplesMapper(start=0, step=60000, end=1800000, window=None, functionId=None, rawSource=true, offsetMs=None)
        |-------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=31, chunkMethod=TimeRangeChunkScan(-300000,1800000), filters=List(ColumnFilter(job,Equals(app2)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-763739679],raw)""".stripMargin
    validatePlan(execPlan, expectedPlan)
  }

  it ("should generate only local exec for fixed scalar queries") {
    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)
    }

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan("time()", TimeStepParams(1000, 100, 2000))

    val promQlQueryParams = PromQlQueryParams("time()", 1000, 100, 2000)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams, plannerParams =
      PlannerParams(processMultiPartition = true)))

    execPlan.isInstanceOf[TimeScalarGeneratorExec] shouldEqual (true)
  }

  it ("should generate BinaryJoinExec plan when lhs and rhs are in local partition") {
    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)
    }

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan("test1{job = \"app\"} + test2{job = \"app\"}",
      TimeStepParams(1000, 100, 2000))

    val promQlQueryParams = PromQlQueryParams("test1{job = \"app\"} + test2{job = \"app\"}", 1000, 100, 2000)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams,  plannerParams =
      PlannerParams(processMultiPartition = true)))

    execPlan.isInstanceOf[BinaryJoinExec] shouldEqual (true)
  }

  it("single-partition namespace with V2 assignment should work well") {
    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitionsTrait(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignmentTrait] =
        partitionsV2SinglePartition(timeRange)

      override def getMetadataPartitionsTrait(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignmentTrait] =
        partitionsV2SinglePartition(timeRange)

      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = ???

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] = ???
    }

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan("test1{job = \"app\"} + test2{job = \"app\"}",
      TimeStepParams(1000, 100, 2000))

    val promQlQueryParams = PromQlQueryParams("test1{job = \"app\"} + test2{job = \"app\"}", 1000, 100, 2000)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams, plannerParams =
      PlannerParams(processMultiPartition = true)))

    execPlan.isInstanceOf[BinaryJoinExec] shouldEqual (true)
    execPlan.children.forall(plan => plan.isInstanceOf[MultiPartitionDistConcatExec]) shouldEqual (false)
  }

  it("multi-partition namespace with V2 assignment should work well") {
    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitionsTrait(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignmentTrait] =
        partitionsV2MultiPartition(timeRange)

      override def getMetadataPartitionsTrait(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignmentTrait] =
        partitionsV2MultiPartition(timeRange)

      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = ???

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] = ???
    }

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan("test1{job = \"app\"} + test2{job = \"app\"}",
      TimeStepParams(1000, 100, 2000))

    val promQlQueryParams = PromQlQueryParams("test1{job = \"app\"} + test2{job = \"app\"}", 1000, 100, 2000)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams, plannerParams =
      PlannerParams(processMultiPartition = true)))

    execPlan.isInstanceOf[BinaryJoinExec] shouldEqual (true)
    execPlan.children.forall(plan => plan.isInstanceOf[MultiPartitionDistConcatExec]) shouldEqual (true)
  }

  it("multi-partition namespace with V2 assignment with partition assignment changes should work well BinaryJoin") {
    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitionsTrait(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignmentTrait] =
        partitionsV2MultiPartitionAssignments(timeRange)

      override def getMetadataPartitionsTrait(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignmentTrait] =
        partitionsV2MultiPartitionAssignments(timeRange)

      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = ???

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] = ???
    }

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan("test1{job = \"app\"} + test2{job = \"app\"}",
      TimeStepParams(1000, 100, 2000))

    val promQlQueryParams = PromQlQueryParams("test1{job = \"app\"} + test2{job = \"app\"}", 1000, 100, 2000)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams, plannerParams =
      PlannerParams(processMultiPartition = true)))
    println(execPlan.printTree())

    execPlan.isInstanceOf[StitchRvsExec] shouldEqual (true)
    // Should have 3 BinaryJoinExec for before and after assignment change.
    execPlan.children.count(plan => plan.isInstanceOf[BinaryJoinExec]) shouldEqual 3
  }

  it("multi-partition namespace with V2 assignment with partition assignment changes should work well") {
    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitionsTrait(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignmentTrait] =
        partitionsV2MultiPartitionAssignments(timeRange)

      override def getMetadataPartitionsTrait(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignmentTrait] =
        partitionsV2MultiPartitionAssignments(timeRange)

      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = ???

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] = ???
    }

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan("test1{job = \"app\"} ",
      TimeStepParams(1000, 100, 2000))

    val promQlQueryParams = PromQlQueryParams("test1{job = \"app\"}", 1000, 100, 2000)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams, plannerParams =
      PlannerParams(processMultiPartition = true)))
    execPlan.isInstanceOf[StitchRvsExec] shouldEqual (true)

    // Should have two MultiPartitionDistConcatExec for before and after assignment change.
    execPlan.children.count(plan => plan.isInstanceOf[MultiPartitionDistConcatExec]) shouldEqual 2
    // Should have 1 PromQlRemoteExec and 1 LocalPartitionDistConcatExec.
    execPlan.children.head.children.count(plan => plan.isInstanceOf[PromQlRemoteExec]) shouldEqual 1
    execPlan.children.head.children.count(plan => plan.isInstanceOf[LocalPartitionDistConcatExec]) shouldEqual 1
  }

  it("multi-partition namespace with V2 assignment with partition assignment weight changes should work well") {
    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitionsTrait(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignmentTrait] =
        partitionsV2MultiPartitionAssignmentsOnlyWeightChange(timeRange)

      override def getMetadataPartitionsTrait(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignmentTrait] =
        partitionsV2MultiPartitionAssignmentsOnlyWeightChange(timeRange)

      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = ???

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] = ???
    }

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan("test1{job = \"app\"}",
      TimeStepParams(1000, 100, 2000))

    val promQlQueryParams = PromQlQueryParams("test1{job = \"app\"}", 1000, 100, 2000)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams, plannerParams =
      PlannerParams(processMultiPartition = true)))

    execPlan.isInstanceOf[StitchRvsExec] shouldEqual (true)
    // Should have two MultiPartitionDistConcatExec for before and after assignment change.
    execPlan.children.count(plan => plan.isInstanceOf[MultiPartitionDistConcatExec]) shouldEqual 2
    // Should have 1 PromQlRemoteExec and 1 LocalPartitionDistConcatExec.
    execPlan.children.head.children.count(plan => plan.isInstanceOf[PromQlRemoteExec]) shouldEqual 1
    execPlan.children.head.children.count(plan => plan.isInstanceOf[LocalPartitionDistConcatExec]) shouldEqual 1
  }

  it("should generate StitchRvsExec for absent_over_time with V2 assignment partition changes") {
    // This test uses partitionsV2MultiPartitionAssignments which has partition changes over time
    // This should generate StitchRvsExec to combine results from different time periods
    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitionsTrait(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignmentTrait] =
        partitionsV2MultiPartitionAssignments(timeRange)

      override def getMetadataPartitionsTrait(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignmentTrait] =
        partitionsV2MultiPartitionAssignments(timeRange)

      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = ???

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] = ???
    }

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan("""absent_over_time(test{job = "app"}[10m])""",
      TimeStepParams(1000, 100, 2000))

    val promQlQueryParams = PromQlQueryParams("""absent_over_time(test{job = "app"}[10m])""", 1000, 100, 2000)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams, plannerParams =
      PlannerParams(processMultiPartition = true)))

    val expectedPlan = """E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                         |-T~AbsentFunctionMapper(columnFilter=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))) rangeParams=RangeParams(1000,100,1200) metricColumn=__name__)
                         |--E~MultiPartitionReduceAggregateExec(aggrOp=Sum, aggrParams=List()) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                         |---E~LocalPartitionReduceAggregateExec(aggrOp=Sum, aggrParams=List()) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#1527240629],raw)
                         |----T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
                         |-----T~PeriodicSamplesMapper(start=1000000, step=100000, end=1200000, window=Some(600000), functionId=Some(Last), rawSource=true, offsetMs=None)
                         |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(400000,1200000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#1527240629],raw)
                         |----T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
                         |-----T~PeriodicSamplesMapper(start=1000000, step=100000, end=1200000, window=Some(600000), functionId=Some(Last), rawSource=true, offsetMs=None)
                         |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(400000,1200000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#1527240629],raw)
                         |---T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
                         |----E~PromQlRemoteExec(PromQlQueryParams(sum(last(test{job="app"}[600s])),1000,100,1200,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,true,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                         |-T~AbsentFunctionMapper(columnFilter=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))) rangeParams=RangeParams(1300,100,2000) metricColumn=__name__)
                         |--E~LocalPartitionReduceAggregateExec(aggrOp=Sum, aggrParams=List()) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                         |---T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List(job))
                         |----T~PeriodicSamplesMapper(start=1300000, step=100000, end=2000000, window=Some(600000), functionId=Some(Last), rawSource=false, offsetMs=None)
                         |-----E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                         |------E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                         |-------E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#1527240629],raw)
                         |--------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(400000,2000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#1527240629],raw)
                         |--------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(400000,2000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#1527240629],raw)
                         |-------E~PromQlRemoteExec(PromQlQueryParams(test{job="app"}[1600s],2000,1,2000,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                         |------E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                         |-------E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#1527240629],raw)
                         |--------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(400000,2000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#1527240629],raw)
                         |--------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(400000,2000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#1527240629],raw)
                         |-------E~PromQlRemoteExec(PromQlQueryParams(test{job="app"}[1600s],2000,1,2000,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))""".stripMargin
    validatePlan(execPlan, expectedPlan)
  }

  it("should generate StitchRvsExec for sum(absent_over_time) + 1 with V2 assignment partition changes") {
    // This test uses partitionsV2MultiPartitionAssignments which has partition changes over time
    // This should generate StitchRvsExec to combine results from different time periods
    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitionsTrait(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignmentTrait] =
        partitionsV2MultiPartitionAssignments(timeRange)

      override def getMetadataPartitionsTrait(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignmentTrait] =
        partitionsV2MultiPartitionAssignments(timeRange)

      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = ???

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] = ???
    }

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan("""sum(absent_over_time(test{job = "app"}[10m])) + 1""",
      TimeStepParams(1000, 100, 2000))

    val promQlQueryParams = PromQlQueryParams("""sum(absent_over_time(test{job = "app"}[10m])) + 1""", 1000, 100, 2000)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams, plannerParams =
      PlannerParams(processMultiPartition = true)))

    val expectedPlan = """E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                         |-T~ScalarOperationMapper(operator=ADD, scalarOnLhs=false)
                         |--FA1~StaticFuncArgs(1.0,RangeParams(1000,100,2000))
                         |--T~AggregatePresenter(aggrOp=Sum, aggrParams=List(), rangeParams=RangeParams(1000,100,2000))
                         |---E~LocalPartitionReduceAggregateExec(aggrOp=Sum, aggrParams=List()) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                         |----T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
                         |-----T~AbsentFunctionMapper(columnFilter=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))) rangeParams=RangeParams(1000,100,1200) metricColumn=__name__)
                         |------E~MultiPartitionReduceAggregateExec(aggrOp=Sum, aggrParams=List()) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                         |-------E~LocalPartitionReduceAggregateExec(aggrOp=Sum, aggrParams=List()) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#412742127],raw)
                         |--------T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
                         |---------T~PeriodicSamplesMapper(start=1000000, step=100000, end=1200000, window=Some(600000), functionId=Some(Last), rawSource=true, offsetMs=None)
                         |----------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(400000,1200000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#412742127],raw)
                         |--------T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
                         |---------T~PeriodicSamplesMapper(start=1000000, step=100000, end=1200000, window=Some(600000), functionId=Some(Last), rawSource=true, offsetMs=None)
                         |----------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(400000,1200000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#412742127],raw)
                         |-------T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
                         |--------E~PromQlRemoteExec(PromQlQueryParams(sum(last(test{job="app"}[600s])),1000,100,1200,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,true,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                         |-T~ScalarOperationMapper(operator=ADD, scalarOnLhs=false)
                         |--FA1~StaticFuncArgs(1.0,RangeParams(1300,100,2000))
                         |--T~AggregatePresenter(aggrOp=Sum, aggrParams=List(), rangeParams=RangeParams(1300,100,2000))
                         |---E~LocalPartitionReduceAggregateExec(aggrOp=Sum, aggrParams=List()) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                         |----T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
                         |-----T~AbsentFunctionMapper(columnFilter=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))) rangeParams=RangeParams(1300,100,2000) metricColumn=__name__)
                         |------E~LocalPartitionReduceAggregateExec(aggrOp=Sum, aggrParams=List()) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                         |-------T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List(job))
                         |--------T~PeriodicSamplesMapper(start=1300000, step=100000, end=2000000, window=Some(600000), functionId=Some(Last), rawSource=false, offsetMs=None)
                         |---------E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                         |----------E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                         |-----------E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#412742127],raw)
                         |------------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(400000,2000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#412742127],raw)
                         |------------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(400000,2000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#412742127],raw)
                         |-----------E~PromQlRemoteExec(PromQlQueryParams(test{job="app"}[1600s],2000,1,2000,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                         |----------E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                         |-----------E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#412742127],raw)
                         |------------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(400000,2000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#412742127],raw)
                         |------------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(400000,2000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#412742127],raw)
                         |-----------E~PromQlRemoteExec(PromQlQueryParams(test{job="app"}[1600s],2000,1,2000,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))""".stripMargin
    validatePlan(execPlan, expectedPlan)
  }


  it("should generate StitchRvsExec for BinaryJoin with V2 assignment partition changes") {
    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitionsTrait(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignmentTrait] =
        partitionsV2MultiPartitionAssignments(timeRange)

      override def getMetadataPartitionsTrait(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignmentTrait] =
        partitionsV2MultiPartitionAssignments(timeRange)

      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = ???

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] = ???
    }

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan("""test1{job = "app"} + test2{job = "app"}""",
      TimeStepParams(1000, 100, 2000))

    val promQlQueryParams = PromQlQueryParams("""test1{job = "app"} + test2{job = "app"}""", 1000, 100, 2000)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams, plannerParams =
      PlannerParams(processMultiPartition = true)))

    val actualPlan = """E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-E~BinaryJoinExec(binaryOp=ADD, on=None, ignoring=List()) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |--E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |---E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-2036399103],raw)
                       |----T~PeriodicSamplesMapper(start=1000000, step=100000, end=1350000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |-----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=8, chunkMethod=TimeRangeChunkScan(700000,1350000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test1))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-2036399103],raw)
                       |----T~PeriodicSamplesMapper(start=1000000, step=100000, end=1350000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |-----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=24, chunkMethod=TimeRangeChunkScan(700000,1350000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test1))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-2036399103],raw)
                       |---E~PromQlRemoteExec(PromQlQueryParams(test1{job="app"},1000,100,1350,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |--E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |---E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-2036399103],raw)
                       |----T~PeriodicSamplesMapper(start=1000000, step=100000, end=1350000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |-----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=1, chunkMethod=TimeRangeChunkScan(700000,1350000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test2))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-2036399103],raw)
                       |----T~PeriodicSamplesMapper(start=1000000, step=100000, end=1350000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |-----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=17, chunkMethod=TimeRangeChunkScan(700000,1350000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test2))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-2036399103],raw)
                       |---E~PromQlRemoteExec(PromQlQueryParams(test2{job="app"},1000,100,1350,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-E~BinaryJoinExec(binaryOp=ADD, on=None, ignoring=List()) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |--T~PeriodicSamplesMapper(start=1400000, step=100000, end=1999000, window=None, functionId=None, rawSource=false, offsetMs=None)
                       |---E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |----E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-----E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-2036399103],raw)
                       |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=8, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test1))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-2036399103],raw)
                       |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=24, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test1))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-2036399103],raw)
                       |-----E~PromQlRemoteExec(PromQlQueryParams(test1{job="app"}[949s],1999,1,1999,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |----E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-----E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-2036399103],raw)
                       |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=8, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test1))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-2036399103],raw)
                       |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=24, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test1))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-2036399103],raw)
                       |-----E~PromQlRemoteExec(PromQlQueryParams(test1{job="app"}[949s],1999,1,1999,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |--T~PeriodicSamplesMapper(start=1400000, step=100000, end=1999000, window=None, functionId=None, rawSource=false, offsetMs=None)
                       |---E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |----E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-----E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-2036399103],raw)
                       |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=1, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test2))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-2036399103],raw)
                       |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=17, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test2))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-2036399103],raw)
                       |-----E~PromQlRemoteExec(PromQlQueryParams(test2{job="app"}[949s],1999,1,1999,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |----E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-----E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-2036399103],raw)
                       |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=1, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test2))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-2036399103],raw)
                       |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=17, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test2))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-2036399103],raw)
                       |-----E~PromQlRemoteExec(PromQlQueryParams(test2{job="app"}[949s],1999,1,1999,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-E~BinaryJoinExec(binaryOp=ADD, on=None, ignoring=List()) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |--E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |---E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-2036399103],raw)
                       |----T~PeriodicSamplesMapper(start=2000000, step=100000, end=2000000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |-----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=8, chunkMethod=TimeRangeChunkScan(1700000,2000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test1))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-2036399103],raw)
                       |----T~PeriodicSamplesMapper(start=2000000, step=100000, end=2000000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |-----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=24, chunkMethod=TimeRangeChunkScan(1700000,2000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test1))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-2036399103],raw)
                       |---E~PromQlRemoteExec(PromQlQueryParams(test1{job="app"},2000,100,2000,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |--E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |---E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-2036399103],raw)
                       |----T~PeriodicSamplesMapper(start=2000000, step=100000, end=2000000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |-----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=1, chunkMethod=TimeRangeChunkScan(1700000,2000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test2))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-2036399103],raw)
                       |----T~PeriodicSamplesMapper(start=2000000, step=100000, end=2000000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |-----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=17, chunkMethod=TimeRangeChunkScan(1700000,2000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test2))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-2036399103],raw)
                       |---E~PromQlRemoteExec(PromQlQueryParams(test2{job="app"},2000,100,2000,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))""".stripMargin
    validatePlan(execPlan, actualPlan)
  }

  it("should generate StitchRvsExec for ScalarBinaryOperation with V2 assignment partition changes") {
    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitionsTrait(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignmentTrait] =
        partitionsV2MultiPartitionAssignments(timeRange)

      override def getMetadataPartitionsTrait(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignmentTrait] =
        partitionsV2MultiPartitionAssignments(timeRange)

      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = ???

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] = ???
    }

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan("""scalar(test{job = "app"}) + 5""",
      TimeStepParams(1000, 100, 2000))

    val promQlQueryParams = PromQlQueryParams("""scalar(test{job = "app"}) + 5""", 1000, 100, 2000)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams, plannerParams =
      PlannerParams(processMultiPartition = true)))
    val actualPlan = """E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-T~ScalarOperationMapper(operator=ADD, scalarOnLhs=false)
                       |--FA1~StaticFuncArgs(5.0,RangeParams(1000,100,2000))
                       |--T~ScalarFunctionMapper(function=Scalar, funcParams=List())
                       |---E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |----E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#209663367],raw)
                       |-----T~PeriodicSamplesMapper(start=1000000, step=100000, end=1350000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(700000,1350000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#209663367],raw)
                       |-----T~PeriodicSamplesMapper(start=1000000, step=100000, end=1350000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(700000,1350000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#209663367],raw)
                       |----E~PromQlRemoteExec(PromQlQueryParams(test{job="app"},1000,100,1350,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-T~ScalarOperationMapper(operator=ADD, scalarOnLhs=false)
                       |--FA1~StaticFuncArgs(5.0,RangeParams(1400,100,1999))
                       |--T~ScalarFunctionMapper(function=Scalar, funcParams=List())
                       |---T~PeriodicSamplesMapper(start=1400000, step=100000, end=1999000, window=None, functionId=None, rawSource=false, offsetMs=None)
                       |----E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-----E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |------E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#209663367],raw)
                       |-------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#209663367],raw)
                       |-------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#209663367],raw)
                       |------E~PromQlRemoteExec(PromQlQueryParams(test{job="app"}[949s],1999,1,1999,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-----E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |------E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#209663367],raw)
                       |-------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#209663367],raw)
                       |-------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#209663367],raw)
                       |------E~PromQlRemoteExec(PromQlQueryParams(test{job="app"}[949s],1999,1,1999,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-T~ScalarOperationMapper(operator=ADD, scalarOnLhs=false)
                       |--FA1~StaticFuncArgs(5.0,RangeParams(1000,100,2000))
                       |--T~ScalarFunctionMapper(function=Scalar, funcParams=List())
                       |---E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |----E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#209663367],raw)
                       |-----T~PeriodicSamplesMapper(start=2000000, step=100000, end=2000000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(1700000,2000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#209663367],raw)
                       |-----T~PeriodicSamplesMapper(start=2000000, step=100000, end=2000000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(1700000,2000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#209663367],raw)
                       |----E~PromQlRemoteExec(PromQlQueryParams(test{job="app"},2000,100,2000,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))""".stripMargin
    validatePlan(execPlan, actualPlan)
  }

  it("should generate StitchRvsExec for ScalarVectorBinaryOperation with V2 assignment partition changes") {
    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitionsTrait(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignmentTrait] =
        partitionsV2MultiPartitionAssignments(timeRange)

      override def getMetadataPartitionsTrait(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignmentTrait] =
        partitionsV2MultiPartitionAssignments(timeRange)

      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = ???

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] = ???
    }

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan("""5 + test{job = "app"}""",
      TimeStepParams(1000, 100, 2000))

    val promQlQueryParams = PromQlQueryParams("""5 + test{job = "app"}""", 1000, 100, 2000)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams, plannerParams =
      PlannerParams(processMultiPartition = true)))

    val actualPlan = """E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-T~ScalarOperationMapper(operator=ADD, scalarOnLhs=true)
                       |--FA1~StaticFuncArgs(5.0,RangeParams(1000,100,2000))
                       |--E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |---E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-375203203],raw)
                       |----T~PeriodicSamplesMapper(start=1000000, step=100000, end=1350000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |-----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(700000,1350000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-375203203],raw)
                       |----T~PeriodicSamplesMapper(start=1000000, step=100000, end=1350000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |-----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(700000,1350000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-375203203],raw)
                       |---E~PromQlRemoteExec(PromQlQueryParams(test{job="app"},1000,100,1350,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-T~ScalarOperationMapper(operator=ADD, scalarOnLhs=true)
                       |--FA1~StaticFuncArgs(5.0,RangeParams(1400,100,1999))
                       |--T~PeriodicSamplesMapper(start=1400000, step=100000, end=1999000, window=None, functionId=None, rawSource=false, offsetMs=None)
                       |---E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |----E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-----E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-375203203],raw)
                       |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-375203203],raw)
                       |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-375203203],raw)
                       |-----E~PromQlRemoteExec(PromQlQueryParams(test{job="app"}[949s],1999,1,1999,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |----E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-----E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-375203203],raw)
                       |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-375203203],raw)
                       |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-375203203],raw)
                       |-----E~PromQlRemoteExec(PromQlQueryParams(test{job="app"}[949s],1999,1,1999,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-T~ScalarOperationMapper(operator=ADD, scalarOnLhs=true)
                       |--FA1~StaticFuncArgs(5.0,RangeParams(1000,100,2000))
                       |--E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |---E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-375203203],raw)
                       |----T~PeriodicSamplesMapper(start=2000000, step=100000, end=2000000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |-----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(1700000,2000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-375203203],raw)
                       |----T~PeriodicSamplesMapper(start=2000000, step=100000, end=2000000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |-----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(1700000,2000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-375203203],raw)
                       |---E~PromQlRemoteExec(PromQlQueryParams(test{job="app"},2000,100,2000,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))""".stripMargin
    validatePlan(execPlan, actualPlan)
  }

  it("should materialize scalar() function args with RangeParams in seconds with V2 assignment partition changes") {
    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitionsTrait(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignmentTrait] =
        partitionsV2MultiPartitionAssignments(timeRange)

      override def getMetadataPartitionsTrait(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignmentTrait] =
        partitionsV2MultiPartitionAssignments(timeRange)

      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = ???

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] = ???
    }

    def execPlanFuncArgs(ep: ExecPlan): Seq[ExecPlanFuncArgs] =
      ep.rangeVectorTransformers.toSeq.flatMap {
        case s: ScalarOperationMapper => s.funcParams.collect { case e: ExecPlanFuncArgs => e }
        case _                        => Nil
      } ++ ep.children.flatMap(execPlanFuncArgs)

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val query = """scalar(test2{job = "app"}) + test{job = "app"}"""
    val lp = Parser.queryRangeToLogicalPlan(query, TimeStepParams(1000, 100, 2000))
    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = PromQlQueryParams(query, 1000, 100, 2000),
      plannerParams = PlannerParams(processMultiPartition = true)))

    val funcArgs = execPlanFuncArgs(execPlan)
    funcArgs should not be empty
    funcArgs.foreach { f =>
      f.timeStepParams.stepSecs shouldEqual 100
      f.timeStepParams.startSecs should (be >= 1000L and be <= 2000L)
      f.timeStepParams.endSecs should (be >= 1000L and be <= 2000L)
    }
  }

  it("should generate StitchRvsExec for VectorPlan with V2 assignment partition changes") {
    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitionsTrait(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignmentTrait] =
        partitionsV2MultiPartitionAssignments(timeRange)

      override def getMetadataPartitionsTrait(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignmentTrait] =
        partitionsV2MultiPartitionAssignments(timeRange)

      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = ???

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] = ???
    }

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan("""sum(test{job = "app"}) or vector(5)""",
      TimeStepParams(1000, 100, 2000))

    val promQlQueryParams = PromQlQueryParams("""sum(test{job = "app"}) or vector(5)""", 1000, 100, 2000)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams, plannerParams =
      PlannerParams(processMultiPartition = true)))

    val actualPlan = """E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-E~SetOperatorExec(binaryOp=LOR, on=None, ignoring=List()) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |--T~AggregatePresenter(aggrOp=Sum, aggrParams=List(), rangeParams=RangeParams(1000,100,2000))
                       |---E~MultiPartitionReduceAggregateExec(aggrOp=Sum, aggrParams=List()) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |----E~LocalPartitionReduceAggregateExec(aggrOp=Sum, aggrParams=List()) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#611828007],raw)
                       |-----T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
                       |------T~PeriodicSamplesMapper(start=1000000, step=100000, end=1350000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |-------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(700000,1350000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#611828007],raw)
                       |-----T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
                       |------T~PeriodicSamplesMapper(start=1000000, step=100000, end=1350000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |-------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(700000,1350000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#611828007],raw)
                       |----T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
                       |-----E~PromQlRemoteExec(PromQlQueryParams(sum(test{job="app"}),1000,100,1350,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,true,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |--T~VectorFunctionMapper(funcParams=List())
                       |---E~ScalarFixedDoubleExec(params = RangeParams(1000,100,2000), value = 5.0) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-E~SetOperatorExec(binaryOp=LOR, on=None, ignoring=List()) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |--T~AggregatePresenter(aggrOp=Sum, aggrParams=List(), rangeParams=RangeParams(1400,100,1999))
                       |---E~LocalPartitionReduceAggregateExec(aggrOp=Sum, aggrParams=List()) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |----T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
                       |-----T~PeriodicSamplesMapper(start=1400000, step=100000, end=1999000, window=None, functionId=None, rawSource=false, offsetMs=None)
                       |------E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-------E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |--------E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#611828007],raw)
                       |---------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#611828007],raw)
                       |---------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#611828007],raw)
                       |--------E~PromQlRemoteExec(PromQlQueryParams(test{job="app"}[949s],1999,1,1999,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-------E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |--------E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#611828007],raw)
                       |---------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#611828007],raw)
                       |---------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#611828007],raw)
                       |--------E~PromQlRemoteExec(PromQlQueryParams(test{job="app"}[949s],1999,1,1999,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |--T~VectorFunctionMapper(funcParams=List())
                       |---E~ScalarFixedDoubleExec(params = RangeParams(1400,100,1999), value = 5.0) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-E~SetOperatorExec(binaryOp=LOR, on=None, ignoring=List()) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |--T~AggregatePresenter(aggrOp=Sum, aggrParams=List(), rangeParams=RangeParams(1000,100,2000))
                       |---E~MultiPartitionReduceAggregateExec(aggrOp=Sum, aggrParams=List()) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |----E~LocalPartitionReduceAggregateExec(aggrOp=Sum, aggrParams=List()) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#611828007],raw)
                       |-----T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
                       |------T~PeriodicSamplesMapper(start=2000000, step=100000, end=2000000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |-------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(1700000,2000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#611828007],raw)
                       |-----T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
                       |------T~PeriodicSamplesMapper(start=2000000, step=100000, end=2000000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |-------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(1700000,2000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#611828007],raw)
                       |----T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
                       |-----E~PromQlRemoteExec(PromQlQueryParams(sum(test{job="app"}),2000,100,2000,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,true,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |--T~VectorFunctionMapper(funcParams=List())
                       |---E~ScalarFixedDoubleExec(params = RangeParams(1000,100,2000), value = 5.0) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))""".stripMargin
    validatePlan(execPlan, actualPlan)
  }

  it("should generate StitchRvsExec for ApplyInstantFunction with V2 assignment partition changes") {
    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitionsTrait(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignmentTrait] =
        partitionsV2MultiPartitionAssignments(timeRange)

      override def getMetadataPartitionsTrait(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignmentTrait] =
        partitionsV2MultiPartitionAssignments(timeRange)

      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = ???

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] = ???
    }

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan("""abs(test{job = "app"})""",
      TimeStepParams(1000, 100, 2000))

    val promQlQueryParams = PromQlQueryParams("""abs(test{job = "app"})""", 1000, 100, 2000)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams, plannerParams =
      PlannerParams(processMultiPartition = true)))

    val actualPlan = """E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-T~InstantVectorFunctionMapper(function=Abs)
                       |--E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |---E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-943089927],raw)
                       |----T~PeriodicSamplesMapper(start=1000000, step=100000, end=1350000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |-----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(700000,1350000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-943089927],raw)
                       |----T~PeriodicSamplesMapper(start=1000000, step=100000, end=1350000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |-----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(700000,1350000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-943089927],raw)
                       |---E~PromQlRemoteExec(PromQlQueryParams(test{job="app"},1000,100,1350,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-T~InstantVectorFunctionMapper(function=Abs)
                       |--T~PeriodicSamplesMapper(start=1400000, step=100000, end=1999000, window=None, functionId=None, rawSource=false, offsetMs=None)
                       |---E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |----E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-----E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-943089927],raw)
                       |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-943089927],raw)
                       |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-943089927],raw)
                       |-----E~PromQlRemoteExec(PromQlQueryParams(test{job="app"}[949s],1999,1,1999,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |----E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-----E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-943089927],raw)
                       |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-943089927],raw)
                       |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-943089927],raw)
                       |-----E~PromQlRemoteExec(PromQlQueryParams(test{job="app"}[949s],1999,1,1999,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-T~InstantVectorFunctionMapper(function=Abs)
                       |--E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |---E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-943089927],raw)
                       |----T~PeriodicSamplesMapper(start=2000000, step=100000, end=2000000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |-----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(1700000,2000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-943089927],raw)
                       |----T~PeriodicSamplesMapper(start=2000000, step=100000, end=2000000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |-----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(1700000,2000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-943089927],raw)
                       |---E~PromQlRemoteExec(PromQlQueryParams(test{job="app"},2000,100,2000,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))""".stripMargin
    validatePlan(execPlan, actualPlan)
  }

  it("should generate StitchRvsExec for ApplyInstantFunctionRaw with V2 assignment partition changes") {
    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitionsTrait(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignmentTrait] =
        partitionsV2MultiPartitionAssignments(timeRange)

      override def getMetadataPartitionsTrait(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignmentTrait] =
        partitionsV2MultiPartitionAssignments(timeRange)

      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = ???

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] = ???
    }

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan("""histogram_quantile(0.9, test{job = "app"})""",
      TimeStepParams(1000, 100, 2000))

    val promQlQueryParams = PromQlQueryParams("""histogram_quantile(0.9, test{job = "app"})""", 1000, 100, 2000)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams, plannerParams =
      PlannerParams(processMultiPartition = true)))

    val actualPlan = """E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-T~InstantVectorFunctionMapper(function=HistogramQuantile)
                       |--FA1~StaticFuncArgs(0.9,RangeParams(1000,100,2000))
                       |--E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |---E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#1030667299],raw)
                       |----T~PeriodicSamplesMapper(start=1000000, step=100000, end=1350000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |-----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(700000,1350000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#1030667299],raw)
                       |----T~PeriodicSamplesMapper(start=1000000, step=100000, end=1350000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |-----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(700000,1350000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#1030667299],raw)
                       |---E~PromQlRemoteExec(PromQlQueryParams(test{job="app"},1000,100,1350,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-T~InstantVectorFunctionMapper(function=HistogramQuantile)
                       |--FA1~StaticFuncArgs(0.9,RangeParams(1400,100,1999))
                       |--T~PeriodicSamplesMapper(start=1400000, step=100000, end=1999000, window=None, functionId=None, rawSource=false, offsetMs=None)
                       |---E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |----E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-----E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#1030667299],raw)
                       |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#1030667299],raw)
                       |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#1030667299],raw)
                       |-----E~PromQlRemoteExec(PromQlQueryParams(test{job="app"}[949s],1999,1,1999,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |----E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-----E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#1030667299],raw)
                       |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#1030667299],raw)
                       |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#1030667299],raw)
                       |-----E~PromQlRemoteExec(PromQlQueryParams(test{job="app"}[949s],1999,1,1999,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-T~InstantVectorFunctionMapper(function=HistogramQuantile)
                       |--FA1~StaticFuncArgs(0.9,RangeParams(1000,100,2000))
                       |--E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |---E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#1030667299],raw)
                       |----T~PeriodicSamplesMapper(start=2000000, step=100000, end=2000000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |-----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(1700000,2000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#1030667299],raw)
                       |----T~PeriodicSamplesMapper(start=2000000, step=100000, end=2000000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |-----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(1700000,2000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#1030667299],raw)
                       |---E~PromQlRemoteExec(PromQlQueryParams(test{job="app"},2000,100,2000,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))""".stripMargin
    validatePlan(execPlan, actualPlan)
  }

  it("should generate StitchRvsExec for ApplySortFunction with V2 assignment partition changes") {
    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitionsTrait(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignmentTrait] =
        partitionsV2MultiPartitionAssignments(timeRange)

      override def getMetadataPartitionsTrait(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignmentTrait] =
        partitionsV2MultiPartitionAssignments(timeRange)

      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = ???

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] = ???
    }

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan("""sort(test{job = "app"})""",
      TimeStepParams(1000, 100, 2000))

    val promQlQueryParams = PromQlQueryParams("""sort(test{job = "app"})""", 1000, 100, 2000)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams, plannerParams =
      PlannerParams(processMultiPartition = true)))

    val actualPlan = """T~SortFunctionMapper(function=Sort)
                       |-E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |--E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |---E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#360021522],raw)
                       |----T~PeriodicSamplesMapper(start=1000000, step=100000, end=1350000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |-----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(700000,1350000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#360021522],raw)
                       |----T~PeriodicSamplesMapper(start=1000000, step=100000, end=1350000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |-----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(700000,1350000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#360021522],raw)
                       |---E~PromQlRemoteExec(PromQlQueryParams(test{job="app"},1000,100,1350,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |--T~PeriodicSamplesMapper(start=1400000, step=100000, end=1999000, window=None, functionId=None, rawSource=false, offsetMs=None)
                       |---E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |----E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-----E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#360021522],raw)
                       |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#360021522],raw)
                       |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#360021522],raw)
                       |-----E~PromQlRemoteExec(PromQlQueryParams(test{job="app"}[949s],1999,1,1999,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |----E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |-----E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#360021522],raw)
                       |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#360021522],raw)
                       |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(1050000,1999000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#360021522],raw)
                       |-----E~PromQlRemoteExec(PromQlQueryParams(test{job="app"}[949s],1999,1,1999,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |--E~MultiPartitionDistConcatExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                       |---E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#360021522],raw)
                       |----T~PeriodicSamplesMapper(start=2000000, step=100000, end=2000000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |-----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(1700000,2000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#360021522],raw)
                       |----T~PeriodicSamplesMapper(start=2000000, step=100000, end=2000000, window=None, functionId=None, rawSource=true, offsetMs=None)
                       |-----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(1700000,2000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#360021522],raw)
                       |---E~PromQlRemoteExec(PromQlQueryParams(test{job="app"},2000,100,2000,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))""".stripMargin
    validatePlan(execPlan, actualPlan)
  }

  it ("should have equal hashcode for identical getColumnFilterGroup") {

    val lp1 = Parser.queryRangeToLogicalPlan("test1{inst = \"inst-001\", job = \"app\", host = \"localhost\"}",
      TimeStepParams(1000, 100, 2000))

    val lp2 = Parser.queryRangeToLogicalPlan("test1{job = \"app\", host = \"localhost\", inst = \"inst-001\"}",
      TimeStepParams(3000, 100, 5000))

    val res1 = LogicalPlan.getColumnFilterGroup(lp1)
    val res2 = LogicalPlan.getColumnFilterGroup(lp2)

    res1.size.shouldEqual(1)
    res1(0).size.shouldEqual(4)
    res2.size.shouldEqual(1)
    res2(0).size.shouldEqual(4)

    res1(0).hashCode() shouldEqual res2(0).hashCode()

  }

  it ("should generate PromQlRemoteExec plan for BinaryJoin when lhs and rhs are in same remote partition") {
    def partitions(timeRange: TimeRange): List[PartitionAssignment] = List(PartitionAssignment("remote", "remote-url",
      TimeRange(timeRange.startMs, timeRange.endMs), workUnit = "testWorkUnit"))

    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)
    }

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan("test1{job = \"app\"} + test2{job = \"app\"}",
      TimeStepParams(1000, 100, 10000))

    val promQlQueryParams = PromQlQueryParams("test1{job = \"app\"} + test2{job = \"app\"}", 1000, 100, 10000)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams,  plannerParams =
      PlannerParams(processMultiPartition = true)))

    execPlan.isInstanceOf[PromQlRemoteExec] shouldEqual (true)
    val queryParams = execPlan.asInstanceOf[PromQlRemoteExec].queryContext.origQueryParams.
      asInstanceOf[PromQlQueryParams]
    queryParams.startSecs shouldEqual 1000
    queryParams.endSecs shouldEqual 10000
  }

  it ("should generate PromQLGrpcRemote plan for BinaryJoin when lhs and rhs are in same remote partition and grpc is enabled") {
    def partitions(timeRange: TimeRange): List[PartitionAssignment] = List(PartitionAssignment("remote", "remote-url",
      TimeRange(timeRange.startMs, timeRange.endMs), grpcEndPoint = Some("grpcEndpoint"), workUnit = "testWorkUnit"))

    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)
    }

    val queryConfigRegularGrpc = queryConfig.copy(flightPartitionsDenyList = Set("*"))
    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfigRegularGrpc, false)
    val lp = Parser.queryRangeToLogicalPlan("test1{job = \"app\"} + test2{job = \"app\"}",
      TimeStepParams(1000, 100, 10000))

    val promQlQueryParams = PromQlQueryParams("test1{job = \"app\"} + test2{job = \"app\"}", 1000, 100, 10000)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams,  plannerParams =
      PlannerParams(processMultiPartition = true)))

    execPlan.isInstanceOf[PromQLGrpcRemoteExec] shouldEqual (true)
    val queryParams = execPlan.asInstanceOf[PromQLGrpcRemoteExec].queryContext.origQueryParams.
      asInstanceOf[PromQlQueryParams]
    queryParams.startSecs shouldEqual 1000
    queryParams.endSecs shouldEqual 10000
    execPlan.asInstanceOf[PromQLGrpcRemoteExec].plannerSelector shouldEqual "plannerSelector"
  }

  it ("should generate PromQLFlightRemoteExec plan for BinaryJoin when lhs and rhs are in same remote partition and flight-grpc is enabled") {
    def partitions(timeRange: TimeRange): List[PartitionAssignment] = List(PartitionAssignment("remote", "remote-url",
      TimeRange(timeRange.startMs, timeRange.endMs), grpcEndPoint = Some("grpcEndpoint"), workUnit = "testWorkUnit"))

    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)
    }

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan("test1{job = \"app\"} + test2{job = \"app\"}",
      TimeStepParams(1000, 100, 10000))

    val promQlQueryParams = PromQlQueryParams("test1{job = \"app\"} + test2{job = \"app\"}", 1000, 100, 10000)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams,  plannerParams =
      PlannerParams(processMultiPartition = true)))

    execPlan.isInstanceOf[PromQLFlightRemoteExec] shouldEqual (true)
    val queryParams = execPlan.asInstanceOf[PromQLFlightRemoteExec].queryContext.origQueryParams.
      asInstanceOf[PromQlQueryParams]
    queryParams.startSecs shouldEqual 1000
    queryParams.endSecs shouldEqual 10000
    execPlan.asInstanceOf[PromQLFlightRemoteExec].plannerSelector shouldEqual "plannerSelector"
  }

  it ("should use flight only for allow-listed partitions when flight deny list is *") {
    def partitions(timeRange: TimeRange): List[PartitionAssignment] = List(PartitionAssignment("remote", "remote-url",
      TimeRange(timeRange.startMs, timeRange.endMs), grpcEndPoint = Some("grpcEndpoint"), workUnit = "testWorkUnit"))

    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)
    }

    val query = "test1{job = \"app\"} + test2{job = \"app\"}"
    def materialize(qc: QueryConfig): ExecPlan = {
      val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, qc, false)
      val lp = Parser.queryRangeToLogicalPlan(query, TimeStepParams(1000, 100, 10000))
      engine.materialize(lp, QueryContext(origQueryParams = PromQlQueryParams(query, 1000, 100, 10000),
        plannerParams = PlannerParams(processMultiPartition = true)))
    }

    // partition is allow-listed (allow list is lower-cased at parse time, partition name matched case insensitively)
    materialize(queryConfig.copy(flightPartitionsDenyList = Set("*"), flightPartitionsAllowList = Set("remote")))
      .isInstanceOf[PromQLFlightRemoteExec] shouldEqual true
    // allow list also overrides an explicit deny by name
    materialize(queryConfig.copy(flightPartitionsDenyList = Set("remote"), flightPartitionsAllowList = Set("remote")))
      .isInstanceOf[PromQLFlightRemoteExec] shouldEqual true
    // partition not allow-listed falls back to gRPC
    materialize(queryConfig.copy(flightPartitionsDenyList = Set("*"), flightPartitionsAllowList = Set("other")))
      .isInstanceOf[PromQLGrpcRemoteExec] shouldEqual true
  }


  it ("should generate Exec plan for Metadata query without shardkey") {
    def partitions(timeRange: TimeRange): List[PartitionAssignment] =
      List(PartitionAssignment("remote", "remote-url",
        TimeRange(startSeconds * 1000, localPartitionStart * 1000 - 1), workUnit = "testWorkUnit"),
        PartitionAssignment("local", "local-url", TimeRange(localPartitionStart * 1000, endSeconds * 1000), workUnit = "testWorkUnit"))

    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)
    }

    val dataset = MetricsTestData.timeseriesDatasetMultipleShardKeys
    val schemas = Schemas(dataset.schema)
    val localPlanner = new SingleClusterPlanner(dataset, schemas, mapperRef, earliestRetainedTimestampFn = 0,
      queryConfig, "raw")
    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.metadataQueryToLogicalPlan("http_requests_total{method=\"GET\"}",
      TimeStepParams(startSeconds, step, endSeconds))

    val promQlQueryParams = PromQlQueryParams(
      "http_requests_total{method=\"GET\"}", startSeconds, step, endSeconds)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams,  plannerParams =
      PlannerParams(processMultiPartition = true)))

    execPlan.isInstanceOf[PartKeysDistConcatExec] shouldEqual (true)
    execPlan.children(0).isInstanceOf[PartKeysDistConcatExec] shouldEqual(true)
    execPlan.children(1).isInstanceOf[MetadataRemoteExec] shouldEqual(true)

    val queryParams = execPlan.children(1).asInstanceOf[MetadataRemoteExec].queryContext.origQueryParams.
      asInstanceOf[PromQlQueryParams]

    queryParams.startSecs shouldEqual(startSeconds)
    queryParams.endSecs shouldEqual(localPartitionStart - 1)
    execPlan.children(0).asInstanceOf[PartKeysDistConcatExec].children(0).asInstanceOf[PartKeysExec].start shouldEqual
      (localPartitionStart * 1000)
    execPlan.children(0).asInstanceOf[PartKeysDistConcatExec].children(0).asInstanceOf[PartKeysExec].end shouldEqual
      (endSeconds * 1000)
  }

  it ("should generate Exec plan for Metadata query with partial shardkey") {
    def partitions(timeRange: TimeRange): List[PartitionAssignment] =
      List(PartitionAssignment("remote", "remote-url",
        TimeRange(startSeconds * 1000, localPartitionStart * 1000 - 1), workUnit = "testWorkUnit"),
        PartitionAssignment("local", "local-url", TimeRange(localPartitionStart * 1000, endSeconds * 1000), workUnit = "testWorkUnit"))

    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)
    }

    val dataset = MetricsTestData.timeseriesDatasetMultipleShardKeys
    val schemas = Schemas(dataset.schema)
    val localPlanner = new SingleClusterPlanner(dataset, schemas, mapperRef, earliestRetainedTimestampFn = 0,
      queryConfig, "raw")
    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.metadataQueryToLogicalPlan("http_requests_total{_ws_=\"demo\", method=\"GET\"}",
      TimeStepParams(startSeconds, step, endSeconds))

    val promQlQueryParams = PromQlQueryParams(
      "http_requests_total{_ws_=\"demo\", method=\"GET\"}", startSeconds, step, endSeconds)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams,  plannerParams =
      PlannerParams(processMultiPartition = true)))

    execPlan.isInstanceOf[PartKeysDistConcatExec] shouldEqual (true)
    execPlan.children(0).isInstanceOf[PartKeysDistConcatExec] shouldEqual(true)
    execPlan.children(1).isInstanceOf[MetadataRemoteExec] shouldEqual(true)

    val queryParams = execPlan.children(1).asInstanceOf[MetadataRemoteExec].queryContext.origQueryParams.
      asInstanceOf[PromQlQueryParams]

    queryParams.startSecs shouldEqual(startSeconds)
    queryParams.endSecs shouldEqual(localPartitionStart - 1)
    execPlan.children(0).asInstanceOf[PartKeysDistConcatExec].children(0).asInstanceOf[PartKeysExec].start shouldEqual
      (localPartitionStart * 1000)
    execPlan.children(0).asInstanceOf[PartKeysDistConcatExec].children(0).asInstanceOf[PartKeysExec].end shouldEqual
      (endSeconds * 1000)
  }

  it ("should generate Exec plan for Metadata query") {
    def partitions(timeRange: TimeRange): List[PartitionAssignment] =
      List(PartitionAssignment("remote", "remote-url",
      TimeRange(startSeconds * 1000, localPartitionStart * 1000 - 1), workUnit = "testWorkUnit"),
      PartitionAssignment("local", "local-url", TimeRange(localPartitionStart * 1000, endSeconds * 1000), workUnit = "testWorkUnit"))

    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)
    }

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.metadataQueryToLogicalPlan("http_requests_total{job=\"prometheus\", method=\"GET\"}",
      TimeStepParams(startSeconds, step, endSeconds))

    val promQlQueryParams = PromQlQueryParams(
      "http_requests_total{job=\"prometheus\", method=\"GET\"}", startSeconds, step, endSeconds)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams,  plannerParams =
      PlannerParams(processMultiPartition = true)))

    execPlan.isInstanceOf[PartKeysDistConcatExec] shouldEqual (true)
    execPlan.children(0).isInstanceOf[PartKeysDistConcatExec] shouldEqual(true)
    execPlan.children(1).isInstanceOf[MetadataRemoteExec] shouldEqual(true)

    val queryParams = execPlan.children(1).asInstanceOf[MetadataRemoteExec].queryContext.origQueryParams.
      asInstanceOf[PromQlQueryParams]

    queryParams.startSecs shouldEqual(startSeconds)
    queryParams.endSecs shouldEqual(localPartitionStart - 1)
    execPlan.children(0).asInstanceOf[PartKeysDistConcatExec].children(0).asInstanceOf[PartKeysExec].start shouldEqual
      (localPartitionStart * 1000)
    execPlan.children(0).asInstanceOf[PartKeysDistConcatExec].children(0).asInstanceOf[PartKeysExec].end shouldEqual
      (endSeconds * 1000)
  }

  it ("should generate all PromQlRemoteExec from 3 assignments") {
    val startSeconds = 1000
    val endSeconds = 10000
    val secondPartitionStart = 4000
    val thirdPartitionStart = 7000
    val lookbackMs = 300000
    val step = 100
    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = {
        if (routingKey.equals(Map("job" -> "app")))
          List(PartitionAssignment("remote1", "remote-url1", TimeRange(startSeconds * 1000 - lookbackMs,
             secondPartitionStart * 1000 - 1), workUnit = "testWorkUnit"),
            PartitionAssignment("remote2", "remote-url2", TimeRange(secondPartitionStart * 1000,
              thirdPartitionStart * 1000 - 1), workUnit = "testWorkUnit"),
            PartitionAssignment("remote3", "remote-url3", TimeRange(thirdPartitionStart * 1000, endSeconds * 1000), workUnit = "testWorkUnit"))
        else Nil
      }
      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] =
        List(PartitionAssignment("remote1", "remote-url1", TimeRange(startSeconds * 1000 - lookbackMs,
          secondPartitionStart * 1000 - 1), workUnit = "testWorkUnit"),
          PartitionAssignment("remote2", "remote-url2", TimeRange(secondPartitionStart * 1000,
            thirdPartitionStart * 1000 - 1), workUnit = "testWorkUnit"),
          PartitionAssignment("local", "local-url", TimeRange(thirdPartitionStart * 1000, endSeconds * 1000), workUnit = "testWorkUnit"))
    }
    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan("test{job = \"app\"}", TimeStepParams(startSeconds, step, endSeconds))
    val promQlQueryParams = PromQlQueryParams("test{job = \"app\"}", startSeconds, step, endSeconds)
    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams,  plannerParams =
      PlannerParams(processMultiPartition = true)))
    // Even a three partition span works with stitch filling in the missing gaps
    val expectedRawPlan = s"""E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
                             |-E~PromQlRemoteExec(PromQlQueryParams(test{job="app"},1000,100,3999,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url1, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
                             |-T~PeriodicSamplesMapper(start=4000000, step=100000, end=4599000, window=None, functionId=None, rawSource=false, offsetMs=None)
                             |--E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
                             |---E~PromQlRemoteExec(PromQlQueryParams(test{job="app"}[900s],4599,1,4599,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url1, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
                             |---E~PromQlRemoteExec(PromQlQueryParams(test{job="app"}[900s],4599,1,4599,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url2, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
                             |---E~PromQlRemoteExec(PromQlQueryParams(test{job="app"}[900s],4599,1,4599,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url3, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
                             |-E~PromQlRemoteExec(PromQlQueryParams(test{job="app"},4600,100,6999,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url2, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
                             |-T~PeriodicSamplesMapper(start=7000000, step=100000, end=7599000, window=None, functionId=None, rawSource=false, offsetMs=None)
                             |--E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
                             |---E~PromQlRemoteExec(PromQlQueryParams(test{job="app"}[900s],7599,1,7599,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url1, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
                             |---E~PromQlRemoteExec(PromQlQueryParams(test{job="app"}[900s],7599,1,7599,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url2, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
                             |---E~PromQlRemoteExec(PromQlQueryParams(test{job="app"}[900s],7599,1,7599,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url3, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
                             |-E~PromQlRemoteExec(PromQlQueryParams(test{job="app"},7600,100,10000,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url3, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))""".stripMargin
    validatePlan(execPlan, expectedRawPlan)
  }

  it ("should generate all PromQlRemoteExec plan for instant queries") {
    val startSeconds = 1000
    val endSeconds = 1000
    val localPartitionStartSec= 950
    val lookbackMs = 100000
    val step = 1

    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = {
        if (routingKey.equals(Map("job" -> "app")))
          List(PartitionAssignment("remote1", "remote-url1", TimeRange(startSeconds * 1000 - lookbackMs,
            localPartitionStartSec * 1000 - 1), workUnit = "testWorkUnit"), PartitionAssignment("remote2", "remote-url2",
            TimeRange(localPartitionStartSec * 1000, endSeconds * 1000), workUnit = "testWorkUnit"))
        else Nil
      }

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] =
        List(PartitionAssignment("remote", "remote-url", TimeRange(startSeconds * 1000 - lookbackMs,
          localPartitionStartSec * 1000 - 1), workUnit = "testWorkUnit"), PartitionAssignment("local", "local-url",
          TimeRange(localPartitionStartSec * 1000, endSeconds * 1000), workUnit = "testWorkUnit"))
    }
    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan("test{job = \"app\"}[100s]", TimeStepParams(startSeconds, step, endSeconds))

    val promQlQueryParams = PromQlQueryParams("test{job = \"app\"}[100s]", startSeconds, step, endSeconds)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams,
      plannerParams = PlannerParams(processMultiPartition = true)))

    val expectedPlanString = s"""E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
                                |-E~PromQlRemoteExec(PromQlQueryParams(test{job="app"}[100s],1000,1,1000,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url1, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
                                |-E~PromQlRemoteExec(PromQlQueryParams(test{job="app"}[100s],1000,1,1000,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url2, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))""".stripMargin
    validatePlan(execPlan, expectedPlanString)

  }

  // TODO: The range query where the end time of a query is less than the lookback (5 mins default) of the partition
  //  start time of the next partition, the data is not stitched. Calling this out for a future fix and it is not
  //  a major concern for now, following is the pictorial representation of the scenario
  //
  //                           Partition movement-> |           |  <- lookback from partition assignment ends
  //     |------------------------------------------|-----------|----------------------------.....|
  //                                        ^             ^
  //                                   Query start    Query end
  //  it ("should generate second Exec with start and end time equal to query end time when query duration is less" +
  //    "than or equal to lookback ") {
  //
  //    val startSeconds = 1594309980L
  //    val endSeconds = 1594310280L
  //    val localPartitionStartMs: Long = 1594309980001L
  //    val step = 15L
  //
  //    val partitionLocationProvider = new PartitionLocationProvider {
  //      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = {
  //        if (routingKey.equals(Map("job" -> "app"))) List(
  //          PartitionAssignment("remote1", "remote-url", TimeRange(startSeconds * 1000 - lookbackMs,
  //            localPartitionStartMs - 1)), PartitionAssignment("remote2", "remote-url",
  //            TimeRange(localPartitionStartMs, endSeconds * 1000)))
  //        else Nil
  //      }
  //
  //      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] = List(
  //        PartitionAssignment("remote1", "remote-url", TimeRange(startSeconds * 1000 - lookbackMs,
  //          localPartitionStartMs - 1)), PartitionAssignment("remote2", "remote-url",
  //          TimeRange(localPartitionStartMs, endSeconds * 1000)))
  //
  //    }
  //    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
  //    val lp = Parser.queryRangeToLogicalPlan("test{job = \"app\"}", TimeStepParams(startSeconds, step, endSeconds))
  //
  //    val promQlQueryParams = PromQlQueryParams("test{job = \"app\"}", startSeconds, step, endSeconds)
  //
  //    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams, plannerParams =
  //      PlannerParams(processMultiPartition = true)))
  //    val stitchRvsExec = execPlan.asInstanceOf[StitchRvsExec]
  //    stitchRvsExec.children.size shouldEqual (2)
  //    stitchRvsExec.children(0).isInstanceOf[PromQlRemoteExec] shouldEqual (true)
  //    stitchRvsExec.children(1).isInstanceOf[PromQlRemoteExec] shouldEqual (true)
  //
  //
  //    val remoteExec = stitchRvsExec.children(0).asInstanceOf[PromQlRemoteExec]
  //    val queryParams = remoteExec.queryContext.origQueryParams.asInstanceOf[PromQlQueryParams]
  //    queryParams.startSecs shouldEqual startSeconds
  //    queryParams.endSecs shouldEqual (localPartitionStartMs - 1) / 1000
  //    queryParams.stepSecs shouldEqual step
  //    remoteExec.queryContext.plannerParams.processFailure shouldEqual true
  //    remoteExec.queryContext.plannerParams.processMultiPartition shouldEqual false
  //    remoteExec.queryEndpoint shouldEqual "remote-url"
  //
  //    val remoteExec2 = stitchRvsExec.children(1).asInstanceOf[PromQlRemoteExec]
  //    val queryParams2 = remoteExec2.queryContext.origQueryParams.asInstanceOf[PromQlQueryParams]
  //    queryParams2.startSecs shouldEqual endSeconds
  //    queryParams2.endSecs shouldEqual endSeconds
  //    queryParams2.stepSecs shouldEqual step
  //    remoteExec2.queryContext.plannerParams.processFailure shouldEqual true
  //    remoteExec2.queryContext.plannerParams.processMultiPartition shouldEqual false
  //    remoteExec2.queryEndpoint shouldEqual "remote-url"
  //
  //  }

  it ("should generate Exec plan for Metadata Label values query") {
    def partitions(timeRange: TimeRange): List[PartitionAssignment] =
      List(PartitionAssignment("remote", "remote-url",
        TimeRange(startSeconds * 1000, localPartitionStart * 1000 - 1), workUnit = "testWorkUnit"),
        PartitionAssignment("local", "local-url", TimeRange(localPartitionStart * 1000, endSeconds * 1000), workUnit = "testWorkUnit"))

    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)
    }

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)

    val lp = Parser.labelValuesQueryToLogicalPlan(Seq("""__metric__"""), Some("""_ws_="demo""""), TimeStepParams(startSeconds, step, endSeconds) )

    val promQlQueryParams = PromQlQueryParams("", startSeconds, step, endSeconds, Some("/api/v2/label/values"))

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams,  plannerParams =
      PlannerParams(processMultiPartition = true)))

    execPlan.isInstanceOf[LabelValuesDistConcatExec] shouldEqual (true)
    execPlan.children(0).isInstanceOf[LabelValuesDistConcatExec] shouldEqual(true)
    execPlan.children(1).isInstanceOf[MetadataRemoteExec] shouldEqual(true)

    val expectedUrlParams = Map("filter" -> """_ws_="demo"""", "labels" -> "__metric__")
    execPlan.children(1).asInstanceOf[MetadataRemoteExec].urlParams shouldEqual(expectedUrlParams) // Filter values
    // should have quotes
    execPlan.children(1).asInstanceOf[MetadataRemoteExec].queryContext.origQueryParams.asInstanceOf[PromQlQueryParams].
      endSecs shouldEqual(localPartitionStart - 1)
    execPlan.children(0).asInstanceOf[LabelValuesDistConcatExec].children(0).asInstanceOf[LabelValuesExec].startMs shouldEqual
      (localPartitionStart * 1000)
    execPlan.children(0).asInstanceOf[LabelValuesDistConcatExec].children(0).asInstanceOf[LabelValuesExec].endMs shouldEqual
      (endSeconds * 1000)
  }

  it("should generate correct ExecPlan for TsCardinalities query version 2") {
    def partitions(timeRange: TimeRange): List[PartitionAssignment] =
      List(PartitionAssignment("remote", "remote-url",
        TimeRange(startSeconds * 1000, localPartitionStart * 1000 - 1), workUnit = "testWorkUnit"),
        PartitionAssignment("local", "local-url", TimeRange(localPartitionStart * 1000, endSeconds * 1000), workUnit = "testWorkUnit"))

    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter],
                                         timeRange: TimeRange):List[PartitionAssignment] =
        partitions(timeRange)
    }

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local",
      dataset, queryConfig, false)
    val lp = TsCardinalities(Seq("a", "b"), 3, Seq("longtime-prometheus","recordingrules-prometheus_rules_1m")
      , "raw,recordingrules")
    val promQlQueryParams = PromQlQueryParams("", startSeconds, step, endSeconds,
      Some("/api/v2/metering/cardinality/timeseries"))
    val expectedUrlParams = Map("match[]" -> """{_ws_="a",_ns_="b"}""", "numGroupByFields" -> "3","verbose" -> "true",
      "datasets" -> "raw,recordingrules")

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams, plannerParams =
      PlannerParams(processMultiPartition = true)))

    execPlan.isInstanceOf[TsCardReduceExec] shouldEqual (true)
    execPlan.children(0).isInstanceOf[TsCardReduceExec] shouldEqual (true)
    execPlan.children(1).isInstanceOf[MetadataRemoteExec] shouldEqual (true)
    execPlan.children(1).asInstanceOf[MetadataRemoteExec].urlParams shouldEqual (expectedUrlParams)
  }

  it ("should generate multipartition BinaryJoin") {
    def partitions(timeRange: TimeRange): List[PartitionAssignment] = List(PartitionAssignment("remote", "remote-url",
      TimeRange(timeRange.startMs, timeRange.endMs), workUnit = "testWorkUnit"))

    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = {
        if (routingKey.equals(Map("job" -> "app1"))) List(
          PartitionAssignment("remote", "remote-url", TimeRange(timeRange.startMs,
            timeRange.endMs), workUnit = "testWorkUnit"))
        else List(
          PartitionAssignment("local", "local-url", TimeRange(timeRange.startMs,
            timeRange.endMs), workUnit = "testWorkUnit"))
      }

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)
    }

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan("""test1{job = "app1"} + test2{job = "app2"}""",
      TimeStepParams(1000, 100, 10000))

    val promQlQueryParams = PromQlQueryParams("""test1{job = "app1"} + test2{job = "app2"}""", 1000, 100, 10000)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams,  plannerParams =
      PlannerParams(processMultiPartition = true)))
    execPlan.isInstanceOf[BinaryJoinExec] shouldEqual (true)
    execPlan.asInstanceOf[BinaryJoinExec].lhs.head.isInstanceOf[PromQlRemoteExec] shouldEqual(true)
    execPlan.asInstanceOf[BinaryJoinExec].rhs.head.isInstanceOf[LocalPartitionDistConcatExec] shouldEqual(true)

    execPlan.asInstanceOf[BinaryJoinExec].lhs.head.asInstanceOf[PromQlRemoteExec].queryContext.origQueryParams.asInstanceOf
      [PromQlQueryParams].promQl shouldEqual("""test1{job="app1"}""")

    execPlan.asInstanceOf[BinaryJoinExec].rhs.head.asInstanceOf[LocalPartitionDistConcatExec].children.head.
      asInstanceOf[MultiSchemaPartitionsExec].filters.contains(ColumnFilter("job", Equals("app2"))) shouldEqual(true)

  }

  it ("should generate local Exec plan when partitions list is empty") {
    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] =
        List.empty

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] =
        List.empty
    }

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan("test{job = \"app\"}", TimeStepParams(1000, 100, 2000))

    val promQlQueryParams = PromQlQueryParams("test{job = \"app\"}", 1000, 100, 2000)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams,  plannerParams =
      PlannerParams(processMultiPartition = true)))

    execPlan.isInstanceOf[LocalPartitionDistConcatExec] shouldEqual (true)
    execPlan.children.length shouldEqual 2
    execPlan.children.head.isInstanceOf[MultiSchemaPartitionsExec] shouldEqual true
    execPlan.children.head.rangeVectorTransformers.head.isInstanceOf[PeriodicSamplesMapper] shouldEqual true
  }

  it ("should generate local Exec plan for Metadata Label values query when partitions list is empty") {

    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] =
        List.empty

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] =
        List.empty
    }

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)

    val lp = Parser.labelValuesQueryToLogicalPlan(Seq("""__metric__"""), Some("""_ws_="demo""""), TimeStepParams(startSeconds, step, endSeconds) )

    val promQlQueryParams = PromQlQueryParams("", startSeconds, step, endSeconds, Some("/api/v2/label/values"))

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams,  plannerParams =
      PlannerParams(processMultiPartition = true)))

    execPlan.isInstanceOf[LabelValuesDistConcatExec] shouldEqual (true)
  }

  it ("should generate local Exec plan for Metadata query when partitions list is empty") {
    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] =
        List.empty

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] = List.empty
    }

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.metadataQueryToLogicalPlan("http_requests_total{job=\"prometheus\", method=\"GET\"}",
      TimeStepParams(startSeconds, step, endSeconds))

    val promQlQueryParams = PromQlQueryParams(
      "http_requests_total{job=\"prometheus\", method=\"GET\"}", startSeconds, step, endSeconds)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams,  plannerParams =
      PlannerParams(processMultiPartition = true)))

    execPlan.isInstanceOf[PartKeysDistConcatExec] shouldEqual (true)
    execPlan.children(0).isInstanceOf[PartKeysExec] shouldEqual(true)
    execPlan.children(1).isInstanceOf[PartKeysExec] shouldEqual(true)
  }

  it ("should add config to InprocessDispatcher") {

    val startSeconds = 1594309980L
    val endSeconds = 1594310280L
    val localPartitionStartMs: Long = 1594309980001L
    val step = 15L

    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = {
        if (routingKey.equals(Map("job" -> "app"))) List(
          PartitionAssignment("remote", "remote-url", TimeRange(startSeconds * 1000 - lookbackMs,
            endSeconds * 1000), workUnit = "testWorkUnit"))
        else Nil
      }

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] = List(
        PartitionAssignment("remote", "remote-url", TimeRange(startSeconds * 1000 - lookbackMs,
          localPartitionStartMs - 1), workUnit = "testWorkUnit"), PartitionAssignment("remote", "remote-url",
          TimeRange(localPartitionStartMs, endSeconds * 1000), workUnit = "testWorkUnit"))

    }
    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan("test{job = \"app\"}", TimeStepParams(startSeconds, step, endSeconds))

    val promQlQueryParams = PromQlQueryParams("test{job = \"app\"}", startSeconds, step, endSeconds)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams, plannerParams =
      PlannerParams(processMultiPartition = true)))

    execPlan.isInstanceOf[PromQlRemoteExec] shouldEqual (true)
    val config = execPlan.dispatcher.asInstanceOf[InProcessPlanDispatcher].queryConfig
    config.fastReduceMaxWindows shouldEqual(queryConfig.fastReduceMaxWindows)
  }

  private def getPlannerForMetadataQueryTests = {
    def partitions(timeRange: TimeRange): List[PartitionAssignment] =
      List(PartitionAssignment("remote", "remote-url",
        TimeRange(startSeconds * 1000, localPartitionStart * 1000 - 1), workUnit = "testWorkUnit"),
        PartitionAssignment("local", "local-url", TimeRange(localPartitionStart * 1000, endSeconds * 1000), workUnit = "testWorkUnit"))

    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)
    }

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    (startSeconds, endSeconds, engine)
  }


  it("should materialize SeriesKeysByFilters query correctly") {
    val (startSeconds: Int, endSeconds: Int, engine: MultiPartitionPlanner) = getPlannerForMetadataQueryTests
    val lv = SeriesKeysByFilters(ColumnFilter("job", Equals("app"))::ColumnFilter("__name__", Equals("test"))::Nil,
      true, startSeconds * 1000 , endSeconds * 1000)
    val promQl = """{job="app",__name__="test"}"""
    val promQlQueryParams = PromQlQueryParams(promQl, startSeconds, step, endSeconds)
    val execPlan = engine.materialize(lv, QueryContext(origQueryParams = promQlQueryParams, plannerParams =
      PlannerParams(processMultiPartition = true)))

    execPlan.isInstanceOf[PartKeysDistConcatExec] shouldEqual true
    execPlan.children.size shouldEqual 2
    val expectedUrlParams = Map("match[]" -> promQl)
    execPlan.children(1).asInstanceOf[MetadataRemoteExec].urlParams shouldEqual(expectedUrlParams)
    execPlan.children(1).asInstanceOf[MetadataRemoteExec].queryContext.origQueryParams.asInstanceOf[PromQlQueryParams].
      endSecs shouldEqual(localPartitionStart - 1)
    execPlan.children(0).asInstanceOf[PartKeysDistConcatExec]
      .children(0).asInstanceOf[PartKeysExec].start shouldEqual (localPartitionStart * 1000)
    execPlan.children(0).asInstanceOf[PartKeysDistConcatExec]
      .children(0).asInstanceOf[PartKeysExec].end shouldEqual (endSeconds * 1000)
  }

  it("should materialize LabelNames query correctly") {
    val (startSeconds: Int, endSeconds: Int, engine: MultiPartitionPlanner) = getPlannerForMetadataQueryTests

    val promQl = """{job="app",__name__="test"}"""
    val lv = Parser.labelNamesQueryToLogicalPlan(promQl, TimeStepParams(startSeconds, step, endSeconds))

    val promQlQueryParams = PromQlQueryParams(promQl, startSeconds, step, endSeconds, Some("/api/v2/labels/name"))
    val execPlan = engine.materialize(lv, QueryContext(origQueryParams = promQlQueryParams, plannerParams =
      PlannerParams(processMultiPartition = true)))

    execPlan.isInstanceOf[LabelNamesDistConcatExec] shouldEqual true
    execPlan.children.size shouldEqual 2

    val expectedUrlParams = Map("match[]" -> promQl)
    execPlan.children(1).asInstanceOf[MetadataRemoteExec].urlParams shouldEqual(expectedUrlParams)
    execPlan.children(1).asInstanceOf[MetadataRemoteExec].queryContext.origQueryParams.asInstanceOf[PromQlQueryParams].
      endSecs shouldEqual(localPartitionStart - 1)
    execPlan.children(0).asInstanceOf[LabelNamesDistConcatExec]
      .children(0).asInstanceOf[LabelNamesExec].startMs shouldEqual (localPartitionStart * 1000)
    execPlan.children(0).asInstanceOf[LabelNamesDistConcatExec]
      .children(0).asInstanceOf[LabelNamesExec].endMs shouldEqual (endSeconds * 1000)
  }

  it("should materialize LabelNames query without metric filter correctly") {
    val (startSeconds: Int, endSeconds: Int, engine: MultiPartitionPlanner) = getPlannerForMetadataQueryTests

    val promQl = """{job="app"}"""
    val lv = Parser.labelNamesQueryToLogicalPlan(promQl, TimeStepParams(startSeconds, step, endSeconds))

    val promQlQueryParams = PromQlQueryParams(promQl, startSeconds, step, endSeconds, Some("/api/v2/labels/name"))
    val execPlan = engine.materialize(lv, QueryContext(origQueryParams = promQlQueryParams, plannerParams =
      PlannerParams(processMultiPartition = true)))

    execPlan.isInstanceOf[LabelNamesDistConcatExec] shouldEqual true
    execPlan.children.size shouldEqual 2

    val expectedUrlParams = Map("match[]" -> promQl)
    execPlan.children(1).asInstanceOf[MetadataRemoteExec].urlParams shouldEqual (expectedUrlParams)
    execPlan.children(1).asInstanceOf[MetadataRemoteExec].queryContext.origQueryParams.asInstanceOf[PromQlQueryParams].
      endSecs shouldEqual (localPartitionStart - 1)
    execPlan.children(0).asInstanceOf[LabelNamesDistConcatExec]
      .children(0).asInstanceOf[LabelNamesExec].startMs shouldEqual (localPartitionStart * 1000)
    execPlan.children(0).asInstanceOf[LabelNamesDistConcatExec]
      .children(0).asInstanceOf[LabelNamesExec].endMs shouldEqual (endSeconds * 1000)
  }

  it("should materialize LabelNames with empty query correctly") {
    val (startSeconds: Int, endSeconds: Int, engine: MultiPartitionPlanner) = getPlannerForMetadataQueryTests

    val promQl = """"""
    val lv = Parser.labelNamesQueryToLogicalPlan(promQl, TimeStepParams(startSeconds, step, endSeconds))

    val promQlQueryParams = PromQlQueryParams(promQl, startSeconds, step, endSeconds, Some("/api/v2/labels/name"))
    val execPlan = engine.materialize(lv, QueryContext(origQueryParams = promQlQueryParams, plannerParams =
      PlannerParams(processMultiPartition = true)))

    execPlan.isInstanceOf[LabelNamesDistConcatExec] shouldEqual true
    execPlan.children.size shouldEqual 2

    val expectedUrlParams = Map("match[]" -> "{}")
    execPlan.children(1).asInstanceOf[MetadataRemoteExec].urlParams shouldEqual (expectedUrlParams)
    execPlan.children(1).asInstanceOf[MetadataRemoteExec].queryContext.origQueryParams.asInstanceOf[PromQlQueryParams].
      endSecs shouldEqual (localPartitionStart - 1)
    execPlan.children(0).asInstanceOf[LabelNamesDistConcatExec]
      .children(0).asInstanceOf[LabelNamesExec].startMs shouldEqual (localPartitionStart * 1000)
    execPlan.children(0).asInstanceOf[LabelNamesDistConcatExec]
      .children(0).asInstanceOf[LabelNamesExec].endMs shouldEqual (endSeconds * 1000)
  }

  it ("should generate correct plan for multipartition BinaryJoin with instant function") {
    def partitions(timeRange: TimeRange): List[PartitionAssignment] = List(PartitionAssignment("remote", "remote-url",
      TimeRange(timeRange.startMs, timeRange.endMs), workUnit = "testWorkUnit"))

    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = {
        if (routingKey.equals(Map("job" -> "app1"))) List(
          PartitionAssignment("remote", "remote-url", TimeRange(timeRange.startMs,
            timeRange.endMs), workUnit = "testWorkUnit"))
        else List(
          PartitionAssignment("local", "local-url", TimeRange(timeRange.startMs,
            timeRange.endMs), workUnit = "testWorkUnit"))
      }

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)
    }

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan("""ln(test1{job = "app1"} + test2{job = "app2"})""",
      TimeStepParams(1000, 100, 10000))

    val promQlQueryParams = PromQlQueryParams("""ln(test1{job = "app1"} + test2{job = "app2"})""", 1000, 100, 10000)

    //    Sample plan generated for an instant function applied to a Multi Partition Binary Join

    //    T~InstantVectorFunctionMapper(function=Ln)
    //    -E~BinaryJoinExec(binaryOp=ADD, on=List(), ignoring=List()) on InProcessPlanDispatcher(filodb.core.query.QueryConfig@43f03c23)
    //    --E~PromQlRemoteExec(PromQlQueryParams(test1{job="app1"},1000,100,10000,None,false), PlannerParams(filodb,None,None,None,None,60000,1000000,100000,100000,18000000,None,None,None,false,86400000,86400000,false,true,false,false), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(filodb.core.query.QueryConfig@43f03c23)
    //    --E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#1986332149],raw)
    //      ---T~PeriodicSamplesMapper(start=1000000, step=100000, end=10000000, window=None, functionId=None, rawSource=true, offsetMs=None)
    //    ----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=13, chunkMethod=TimeRangeChunkScan(700000,10000000), filters=List(ColumnFilter(job,Equals(app2)), ColumnFilter(__name__,Equals(test2))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#1986332149],raw)
    //      ---T~PeriodicSamplesMapper(start=1000000, step=100000, end=10000000, window=None, functionId=None, rawSource=true, offsetMs=None)
    //    ----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=29, chunkMethod=TimeRangeChunkScan(700000,10000000), filters=List(ColumnFilter(job,Equals(app2)), ColumnFilter(__name__,Equals(test2))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#1986332149],raw)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams,  plannerParams =
      PlannerParams(processMultiPartition = true)))
    execPlan.isInstanceOf[BinaryJoinExec] shouldEqual (true)
    execPlan.asInstanceOf[BinaryJoinExec].binaryOp shouldBe ADD
    execPlan.asInstanceOf[BinaryJoinExec].lhs.head.isInstanceOf[PromQlRemoteExec] shouldEqual(true)
    execPlan.asInstanceOf[BinaryJoinExec].rhs.head.isInstanceOf[LocalPartitionDistConcatExec] shouldEqual(true)

    execPlan.asInstanceOf[BinaryJoinExec].lhs.head.asInstanceOf[PromQlRemoteExec].queryContext.origQueryParams.asInstanceOf
      [PromQlQueryParams].promQl shouldEqual("""test1{job="app1"}""")

    execPlan.asInstanceOf[BinaryJoinExec].rhs.head.asInstanceOf[LocalPartitionDistConcatExec].children.head.
      asInstanceOf[MultiSchemaPartitionsExec].filters.contains(ColumnFilter("job", Equals("app2"))) shouldEqual(true)

    execPlan.rangeVectorTransformers.nonEmpty shouldBe true
    execPlan.rangeVectorTransformers.head shouldBe InstantVectorFunctionMapper(Ln, Nil)

  }

  it ("should generate correct plan for multipartition set operation with absent function") {
    def partitions(timeRange: TimeRange): List[PartitionAssignment] = List(PartitionAssignment("remote", "remote-url",
      TimeRange(timeRange.startMs, timeRange.endMs), workUnit = "testWorkUnit"))

    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = {
        if (routingKey.equals(Map("job" -> "app1"))) List(
          PartitionAssignment("remote", "remote-url", TimeRange(timeRange.startMs,
            timeRange.endMs), workUnit = "testWorkUnit"))
        else List(
          PartitionAssignment("local", "local-url", TimeRange(timeRange.startMs,
            timeRange.endMs), workUnit = "testWorkUnit"))
      }

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)
    }

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan("""absent(test1{job = "app1"} and test2{job = "app2"})""",
      TimeStepParams(1000, 100, 10000))

    val promQlQueryParams = PromQlQueryParams("""absent(test1{job = "app1"} and test2{job = "app2"})""", 1000, 100, 10000)

    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams,  plannerParams =
      PlannerParams(processMultiPartition = true)))

    val expectedPlan = """T~AbsentFunctionMapper(columnFilter=List() rangeParams=RangeParams(1000,100,10000) metricColumn=__name__)
                         |-E~MultiPartitionReduceAggregateExec(aggrOp=Sum, aggrParams=List()) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))
                         |--E~LocalPartitionReduceAggregateExec(aggrOp=Sum, aggrParams=List()) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-1745818007],raw)
                         |---T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
                         |----E~SetOperatorExec(binaryOp=LAND, on=None, ignoring=List()) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-1745818007],raw)
                         |-----T~PeriodicSamplesMapper(start=1000000, step=100000, end=10000000, window=None, functionId=None, rawSource=true, offsetMs=None)
                         |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=12, chunkMethod=TimeRangeChunkScan(700000,10000000), filters=List(ColumnFilter(job,Equals(app1)), ColumnFilter(__name__,Equals(test1))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-1745818007],raw)
                         |-----T~PeriodicSamplesMapper(start=1000000, step=100000, end=10000000, window=None, functionId=None, rawSource=true, offsetMs=None)
                         |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=28, chunkMethod=TimeRangeChunkScan(700000,10000000), filters=List(ColumnFilter(job,Equals(app1)), ColumnFilter(__name__,Equals(test1))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-1745818007],raw)
                         |-----T~PeriodicSamplesMapper(start=1000000, step=100000, end=10000000, window=None, functionId=None, rawSource=true, offsetMs=None)
                         |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=13, chunkMethod=TimeRangeChunkScan(700000,10000000), filters=List(ColumnFilter(job,Equals(app2)), ColumnFilter(__name__,Equals(test2))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-1745818007],raw)
                         |-----T~PeriodicSamplesMapper(start=1000000, step=100000, end=10000000, window=None, functionId=None, rawSource=true, offsetMs=None)
                         |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=29, chunkMethod=TimeRangeChunkScan(700000,10000000), filters=List(ColumnFilter(job,Equals(app2)), ColumnFilter(__name__,Equals(test2))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-1745818007],raw)
                         |--E~PromQlRemoteExec(PromQlQueryParams(sum((test1{job="app1"} and test2{job="app2"})),1000,100,10000,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,true,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000,Set(),),CachingConfig(true,2048),false))""".stripMargin
    validatePlan(execPlan, expectedPlan)
  }

  it("should materialize a multi level multi partition binary join correctly") {
    def partitions(timeRange: TimeRange): List[PartitionAssignment] = List(PartitionAssignment("remote", "remote-url",
      TimeRange(timeRange.startMs, timeRange.endMs), workUnit = "testWorkUnit"))

    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = {
        if (routingKey.equals(Map("job" -> "app2"))) List(
          PartitionAssignment("remote-1", "remote-url-1", TimeRange(timeRange.startMs,
            timeRange.endMs), workUnit = "testWorkUnit"))
        else if (routingKey.equals(Map("job" -> "app3"))) List(
          PartitionAssignment("remote-2", "remote-url-2", TimeRange(timeRange.startMs,
            timeRange.endMs), workUnit = "testWorkUnit"))
        else List(
          PartitionAssignment("local", "local-url", TimeRange(timeRange.startMs,
            timeRange.endMs), workUnit = "testWorkUnit"))
      }

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)
    }

    val query =
      """sum(test1{job = "app1"}) * sum(test2{job = "app1"}) +
        |ln(sum(test3{job = "app2"}) + sum(test4{job = "app3"}))""".stripMargin
    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan(query, TimeStepParams(1000, 100, 10000))

    val promQlQueryParams = PromQlQueryParams(query, 1000, 100, 10000)
    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams,  plannerParams =
      PlannerParams(processMultiPartition = true)))


    // The above query has two binary joins, the top level is + with another binary join with * being its LHS given
    // operator precedence. Since app1 and local, it should be materialized by local planner, in our case the entire
    // binary join with * should get pushed down to local planner.
    // RHS is a multi partition operation making two remote calls, one for job="app2" and another for  job="app3".
    // In this case the aggregation should be pushed to these remote partitions and the Binary join + and applying
    // the instant Function Ln should happen in query service (use InProcessPlanDispatcher). Finally the top level
    // binary join for + should be done in process

    val expectedPlan =
      """E~BinaryJoinExec(binaryOp=ADD, on=None, ignoring=List()) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
        |-E~BinaryJoinExec(binaryOp=MUL, on=None, ignoring=List()) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#847971057],raw)
        |--T~AggregatePresenter(aggrOp=Sum, aggrParams=List(), rangeParams=RangeParams(1000,100,10000))
        |---E~LocalPartitionReduceAggregateExec(aggrOp=Sum, aggrParams=List()) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#847971057],raw)
        |----T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
        |-----T~PeriodicSamplesMapper(start=1000000, step=100000, end=10000000, window=None, functionId=None, rawSource=true, offsetMs=None)
        |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=12, chunkMethod=TimeRangeChunkScan(700000,10000000), filters=List(ColumnFilter(job,Equals(app1)), ColumnFilter(__name__,Equals(test1))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#847971057],raw)
        |----T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
        |-----T~PeriodicSamplesMapper(start=1000000, step=100000, end=10000000, window=None, functionId=None, rawSource=true, offsetMs=None)
        |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=28, chunkMethod=TimeRangeChunkScan(700000,10000000), filters=List(ColumnFilter(job,Equals(app1)), ColumnFilter(__name__,Equals(test1))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#847971057],raw)
        |--T~AggregatePresenter(aggrOp=Sum, aggrParams=List(), rangeParams=RangeParams(1000,100,10000))
        |---E~LocalPartitionReduceAggregateExec(aggrOp=Sum, aggrParams=List()) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#847971057],raw)
        |----T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
        |-----T~PeriodicSamplesMapper(start=1000000, step=100000, end=10000000, window=None, functionId=None, rawSource=true, offsetMs=None)
        |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=5, chunkMethod=TimeRangeChunkScan(700000,10000000), filters=List(ColumnFilter(job,Equals(app1)), ColumnFilter(__name__,Equals(test2))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#847971057],raw)
        |----T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
        |-----T~PeriodicSamplesMapper(start=1000000, step=100000, end=10000000, window=None, functionId=None, rawSource=true, offsetMs=None)
        |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=21, chunkMethod=TimeRangeChunkScan(700000,10000000), filters=List(ColumnFilter(job,Equals(app1)), ColumnFilter(__name__,Equals(test2))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#847971057],raw)
        |-T~InstantVectorFunctionMapper(function=Ln)
        |--E~BinaryJoinExec(binaryOp=ADD, on=None, ignoring=List()) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
        |---E~PromQlRemoteExec(PromQlQueryParams(sum(test3{job="app2"}),1000,100,10000,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url-1, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
        |---E~PromQlRemoteExec(PromQlQueryParams(sum(test4{job="app3"}),1000,100,10000,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url-2, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))""".stripMargin

    validatePlan(execPlan, expectedPlan)
  }


  it("should push multi-namespace portion of query when all of it is in one partition") {
    def partitions(timeRange: TimeRange): List[PartitionAssignment] = List(PartitionAssignment("remote", "remote-url",
      TimeRange(timeRange.startMs, timeRange.endMs), workUnit = "testWorkUnit"))

    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = {
        if (routingKey.equals(Map("job" -> "app2"))) List(
          PartitionAssignment("remote-1", "remote-url-1", TimeRange(timeRange.startMs,
            timeRange.endMs), workUnit = "testWorkUnit"))
        else List(
          PartitionAssignment("local", "local-url", TimeRange(timeRange.startMs,
            timeRange.endMs), workUnit = "testWorkUnit"))
      }

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)
    }

    val query =
      """sum(test1{job = "app1"}) * sum(test2{job = "app1"}) +
        |ln(sum(test3{job = "app2"}) + sum(test4{job = "app2"}))""".stripMargin
    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan(query, TimeStepParams(1000, 100, 10000))

    val promQlQueryParams = PromQlQueryParams(query, 1000, 100, 10000)
    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams, plannerParams =
      PlannerParams(processMultiPartition = true)))


    // The above query has two binary joins, the top level is + with another binary join with * being its LHS given
    // operator precedence. Since app1 and local, it should be materialized by local planner, in our case the entire
    // binary join with * should get pushed down to local planner.
    // RHS is a single remote partition operation making one remote call. In this case the aggregation should be pushed
    // to this remote partitions. Finally the top level binary join for + should be done in process

    val expectedPlan =
      """E~BinaryJoinExec(binaryOp=ADD, on=None, ignoring=List()) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
        |-E~BinaryJoinExec(binaryOp=MUL, on=None, ignoring=List()) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#847971057],raw)
        |--T~AggregatePresenter(aggrOp=Sum, aggrParams=List(), rangeParams=RangeParams(1000,100,10000))
        |---E~LocalPartitionReduceAggregateExec(aggrOp=Sum, aggrParams=List()) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#847971057],raw)
        |----T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
        |-----T~PeriodicSamplesMapper(start=1000000, step=100000, end=10000000, window=None, functionId=None, rawSource=true, offsetMs=None)
        |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=12, chunkMethod=TimeRangeChunkScan(700000,10000000), filters=List(ColumnFilter(job,Equals(app1)), ColumnFilter(__name__,Equals(test1))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#847971057],raw)
        |----T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
        |-----T~PeriodicSamplesMapper(start=1000000, step=100000, end=10000000, window=None, functionId=None, rawSource=true, offsetMs=None)
        |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=28, chunkMethod=TimeRangeChunkScan(700000,10000000), filters=List(ColumnFilter(job,Equals(app1)), ColumnFilter(__name__,Equals(test1))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#847971057],raw)
        |--T~AggregatePresenter(aggrOp=Sum, aggrParams=List(), rangeParams=RangeParams(1000,100,10000))
        |---E~LocalPartitionReduceAggregateExec(aggrOp=Sum, aggrParams=List()) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#847971057],raw)
        |----T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
        |-----T~PeriodicSamplesMapper(start=1000000, step=100000, end=10000000, window=None, functionId=None, rawSource=true, offsetMs=None)
        |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=5, chunkMethod=TimeRangeChunkScan(700000,10000000), filters=List(ColumnFilter(job,Equals(app1)), ColumnFilter(__name__,Equals(test2))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#847971057],raw)
        |----T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
        |-----T~PeriodicSamplesMapper(start=1000000, step=100000, end=10000000, window=None, functionId=None, rawSource=true, offsetMs=None)
        |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=21, chunkMethod=TimeRangeChunkScan(700000,10000000), filters=List(ColumnFilter(job,Equals(app1)), ColumnFilter(__name__,Equals(test2))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#847971057],raw)
        |-E~PromQlRemoteExec(PromQlQueryParams(ln((sum(test3{job="app2"}) + sum(test4{job="app2"}))),1000,100,10000,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url-1, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))""".stripMargin

    validatePlan(execPlan, expectedPlan)
  }

  it("should push entire query to remote partition when all of it is in one partition") {
    def partitions(timeRange: TimeRange): List[PartitionAssignment] = List(PartitionAssignment("remote", "remote-url",
      TimeRange(timeRange.startMs, timeRange.endMs), workUnit = "testWorkUnit"))

    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = {
        if (routingKey.equals(Map("job" -> "app2"))) List(
          PartitionAssignment("remote-1", "remote-url-1", TimeRange(timeRange.startMs,
            timeRange.endMs), workUnit = "testWorkUnit"))
        else List(
          PartitionAssignment("local", "local-url", TimeRange(timeRange.startMs,
            timeRange.endMs), workUnit = "testWorkUnit"))
      }

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)
    }

    val query =
      """sum(test1{job = "app2"}) * sum(test2{job = "app2"}) +
        |ln(sum(test3{job = "app2"}) + sum(test4{job = "app2"}))""".stripMargin.replaceAll("\n", "")
    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan(query, TimeStepParams(1000, 100, 10000))

    val promQlQueryParams = PromQlQueryParams(query, 1000, 100, 10000)
    val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams, plannerParams =
      PlannerParams(processMultiPartition = true)))


    // Above Binary join should push the entire query to remote partition

    val expectedPlan =
      """E~PromQlRemoteExec(PromQlQueryParams(((sum(test1{job="app2"}) * sum(test2{job="app2"})) + ln((sum(test3{job="app2"}) + sum(test4{job="app2"})))),1000,100,10000,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url-1, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))"""

    validatePlan(execPlan, expectedPlan)
  }


  it("should materialize to local or remote based on where the job") {
    def partitions(timeRange: TimeRange): List[PartitionAssignment] = List(PartitionAssignment("remote", "remote-url",
      TimeRange(timeRange.startMs, timeRange.endMs), workUnit = "testWorkUnit"))

    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = {
        if (routingKey.equals(Map("job" -> "app2"))) List(
          PartitionAssignment("remote-1", "remote-url-1", TimeRange(timeRange.startMs,
            timeRange.endMs), workUnit = "testWorkUnit"))
        else List(
          PartitionAssignment("local", "local-url", TimeRange(timeRange.startMs,
            timeRange.endMs), workUnit = "testWorkUnit"))
      }

      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] =
        partitions(timeRange)
    }

    val mpPlanner = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)

    val localPlan = LabelCardinality(Seq(ColumnFilter("job", Equals("app1")), ColumnFilter("__name__", Equals("test"))),
      startSeconds * 1000, endSeconds * 1000)

    val localExecPlan = mpPlanner.materialize(localPlan,
      QueryContext(PromQlQueryParams("test{job=\"app1\"}", 1000, 100, 10000), plannerParams =
        PlannerParams(processMultiPartition = true)))

    val expectedLocalPlan =
      s"""T~LabelCardinalityPresenter(LabelCardinalityPresenter)
         |-E~LabelCardinalityReduceExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#1403863627],raw)
         |--E~LabelCardinalityExec(shard=7, filters=List(ColumnFilter(job,Equals(app1)), ColumnFilter(__name__,Equals(test))), limit=1000000, startMs=1000000, endMs=10000000) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#1403863627],raw)
         |--E~LabelCardinalityExec(shard=23, filters=List(ColumnFilter(job,Equals(app1)), ColumnFilter(__name__,Equals(test))), limit=1000000, startMs=1000000, endMs=10000000) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#1403863627],raw)""".stripMargin

    validatePlan(localExecPlan, expectedLocalPlan)

    val remotePlan = LabelCardinality(Seq(ColumnFilter("job", Equals("app2")), ColumnFilter("__name__", Equals("test"))),
      startSeconds * 1000, endSeconds * 1000)

    val remoteExecPlan = mpPlanner.materialize(remotePlan,
      QueryContext(PromQlQueryParams("test{job=\"app2\"}", 1000, 100, 10000), plannerParams =
        PlannerParams(processMultiPartition = true)))


    val expectedRemotePlan = """E~MetadataRemoteExec(PromQlQueryParams({job="app2",__name__="test"},1000,100,10000,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url-1, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))"""
    validatePlan(remoteExecPlan, expectedRemotePlan)
  }

  it("should generate generate a raw export from remote from multiple partitions and stitch") {

    val p1StartSecs = 1000
    val p1EndSecs = 6999
    val p2StartSecs = 7000
    val p2EndSecs = 15000
    val stepSecs = 100
    val queryStartSecs = 12000
    val subqueryLookbackSecs = 9000

    def twoPartitions(): List[PartitionAssignment] = List(
      PartitionAssignment("remote", "remote-url", TimeRange(p1StartSecs * 1000, p1EndSecs * 1000), workUnit = "testWorkUnit"),
      PartitionAssignment("local", "local-url", TimeRange(p2StartSecs * 1000, p2EndSecs * 1000), workUnit = "testWorkUnit")
    )

    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = {
        if (routingKey.equals(Map("job" -> "app"))) twoPartitions().filter(
          (p: PartitionAssignment) => {
            val startWithinPartition = (p.timeRange.startMs <= timeRange.startMs) && (p.timeRange.endMs > timeRange.startMs)
            val endWithinPartition = (p.timeRange.startMs <= timeRange.endMs) && (p.timeRange.endMs > timeRange.endMs)
            val partitionWithinInterval = (p.timeRange.startMs >= timeRange.startMs) && (p.timeRange.endMs < timeRange.endMs)
            startWithinPartition || endWithinPartition || partitionWithinInterval
          })
        else Nil
      }

      def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter],
                                timeRange: TimeRange): List[PartitionAssignment] = twoPartitions()
    }

    val expectedPlanWithRemoteExport =
      s"""E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
         |-E~PromQlRemoteExec(PromQlQueryParams(sum(rate(test{job="app"}[600s])),1000,100,6999,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
         |-T~AggregatePresenter(aggrOp=Sum, aggrParams=List(), rangeParams=RangeParams(7000,100,7899))
         |--E~LocalPartitionReduceAggregateExec(aggrOp=Sum, aggrParams=List()) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
         |---T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
         |----T~PeriodicSamplesMapper(start=7000000, step=100000, end=7899000, window=Some(600000), functionId=Some(Rate), rawSource=false, offsetMs=None)
         |-----E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
         |------E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#885676802],raw)
         |-------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(6399000,7899000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#885676802],raw)
         |-------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(6399000,7899000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#885676802],raw)
         |------E~PromQlRemoteExec(PromQlQueryParams(test{job="app"}[1500s],7899,1,7899,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
         |-T~AggregatePresenter(aggrOp=Sum, aggrParams=List(), rangeParams=RangeParams(7900,100,10000))
         |--E~LocalPartitionReduceAggregateExec(aggrOp=Sum, aggrParams=List()) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#885676802],raw)
         |---T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
         |----T~PeriodicSamplesMapper(start=7900000, step=100000, end=10000000, window=Some(600000), functionId=Some(Rate), rawSource=true, offsetMs=None)
         |-----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(7300000,10000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#885676802],raw)
         |---T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
         |----T~PeriodicSamplesMapper(start=7900000, step=100000, end=10000000, window=Some(600000), functionId=Some(Rate), rawSource=true, offsetMs=None)
         |-----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(7300000,10000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#885676802],raw)""".stripMargin

    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local",
      dataset, queryConfig.copy(routingConfig = queryConfig.routingConfig.copy(supportRemoteRawExport = true)), false)
    val query1 = "sum(rate(test{job = \"app\"}[10m]))"
    val lp1 = Parser.queryRangeToLogicalPlan(query1, TimeStepParams(1000, stepSecs, 10000))

    val promQlQueryParams = PromQlQueryParams(query1, 1000, 100, 10000)
    val execPlan1 = engine.materialize(lp1, QueryContext(origQueryParams = promQlQueryParams, plannerParams =
      PlannerParams(processMultiPartition = true)))
    validatePlan(execPlan1, expectedPlanWithRemoteExport)

    val expectedPlanWithRemoteExec1 =
      """E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
        |-E~PromQlRemoteExec(PromQlQueryParams((sum(rate(test{job="app"}[600s])) + sum(rate(bar{job="app"}[300s]))),1000,100,6999,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
        |-E~BinaryJoinExec(binaryOp=ADD, on=None, ignoring=List()) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
        |--T~AggregatePresenter(aggrOp=Sum, aggrParams=List(), rangeParams=RangeParams(7000,100,7899))
        |---E~LocalPartitionReduceAggregateExec(aggrOp=Sum, aggrParams=List()) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
        |----T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
        |-----T~PeriodicSamplesMapper(start=7000000, step=100000, end=7899000, window=Some(600000), functionId=Some(Rate), rawSource=false, offsetMs=None)
        |------E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
        |-------E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-3#479288168],raw)
        |--------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(6399000,7899000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-3#479288168],raw)
        |--------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(6399000,7899000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-3#479288168],raw)
        |-------E~PromQlRemoteExec(PromQlQueryParams(test{job="app"}[1500s],7899,1,7899,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
        |--T~AggregatePresenter(aggrOp=Sum, aggrParams=List(), rangeParams=RangeParams(7000,100,7899))
        |---E~LocalPartitionReduceAggregateExec(aggrOp=Sum, aggrParams=List()) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
        |----T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
        |-----T~PeriodicSamplesMapper(start=7000000, step=100000, end=7899000, window=Some(300000), functionId=Some(Rate), rawSource=false, offsetMs=None)
        |------E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
        |-------E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-3#479288168],raw)
        |--------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=11, chunkMethod=TimeRangeChunkScan(6699000,7899000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(bar))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-3#479288168],raw)
        |--------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=27, chunkMethod=TimeRangeChunkScan(6699000,7899000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(bar))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-3#479288168],raw)
        |-------E~PromQlRemoteExec(PromQlQueryParams(bar{job="app"}[1200s],7899,1,7899,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,300000)))
        |-E~BinaryJoinExec(binaryOp=ADD, on=None, ignoring=List()) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-3#479288168],raw)
        |--T~AggregatePresenter(aggrOp=Sum, aggrParams=List(), rangeParams=RangeParams(7900,100,10000))
        |---E~LocalPartitionReduceAggregateExec(aggrOp=Sum, aggrParams=List()) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-3#479288168],raw)
        |----T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
        |-----T~PeriodicSamplesMapper(start=7900000, step=100000, end=10000000, window=Some(600000), functionId=Some(Rate), rawSource=true, offsetMs=None)
        |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(7300000,10000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-3#479288168],raw)
        |----T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
        |-----T~PeriodicSamplesMapper(start=7900000, step=100000, end=10000000, window=Some(600000), functionId=Some(Rate), rawSource=true, offsetMs=None)
        |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(7300000,10000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-3#479288168],raw)
        |--T~AggregatePresenter(aggrOp=Sum, aggrParams=List(), rangeParams=RangeParams(7900,100,10000))
        |---E~LocalPartitionReduceAggregateExec(aggrOp=Sum, aggrParams=List()) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-3#479288168],raw)
        |----T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
        |-----T~PeriodicSamplesMapper(start=7900000, step=100000, end=10000000, window=Some(300000), functionId=Some(Rate), rawSource=true, offsetMs=None)
        |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=11, chunkMethod=TimeRangeChunkScan(7600000,10000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(bar))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-3#479288168],raw)
        |----T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
        |-----T~PeriodicSamplesMapper(start=7900000, step=100000, end=10000000, window=Some(300000), functionId=Some(Rate), rawSource=true, offsetMs=None)
        |------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=27, chunkMethod=TimeRangeChunkScan(7600000,10000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(bar))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-3#479288168],raw)""".stripMargin

    val query2 = "sum(rate(test{job = \"app\"}[10m])) + sum(rate(bar{job = \"app\"}[5m]))"
    val lp2 = Parser.queryRangeToLogicalPlan(query2, TimeStepParams(2000, stepSecs, 10000))

    val promQlQueryParams2 = PromQlQueryParams(query2, 1000, 100, 10000)
    val execPlan2 = engine.materialize(lp2, QueryContext(origQueryParams = promQlQueryParams2, plannerParams =
      PlannerParams(processMultiPartition = true)))

    validatePlan(execPlan2, expectedPlanWithRemoteExec1)



    // Planner with period of uncertainty should still generate steps that are aligned with start and step,
    // that is should be snapped correctly

    val expectedPlanWithRemoteExportAndUncertainty =
      s"""E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,3000)))
         |-E~PromQlRemoteExec(PromQlQueryParams(sum(rate(test{job="app"}[600s])),1000,400,6999,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,3000)))
         |-T~AggregatePresenter(aggrOp=Sum, aggrParams=List(), rangeParams=RangeParams(7000,400,7799))
         |--E~LocalPartitionReduceAggregateExec(aggrOp=Sum, aggrParams=List()) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,3000)))
         |---T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
         |----T~PeriodicSamplesMapper(start=7000000, step=400000, end=7799000, window=Some(600000), functionId=Some(Rate), rawSource=false, offsetMs=None)
         |-----E~StitchRvsExec() on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,3000)))
         |------E~LocalPartitionDistConcatExec() on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-1666791464],raw)
         |-------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(6399000,7799000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-1666791464],raw)
         |-------E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(6399000,7799000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-1666791464],raw)
         |------E~PromQlRemoteExec(PromQlQueryParams(test{job="app"}[1400s],7799,1,7799,None,false), PlannerParams(filodb,None,None,None,None,60000,PerQueryLimits(1000000,1000000,18000000,100000,100000,300000000,1000000,200000000),PerQueryLimits(50000,1000000,15000000,50000,50000,150000000,500000,100000000),None,None,None,false,86400000,86400000,false,true,false,false,true,10,false,true,TreeSet(),LegacyFailoverMode,None,None,None,None,SamplesScannedConfig(true,false,false,false,false,false,None,1.0,25.0,50.0,1.0,0.0,0.0,Map(),Map(),Map(),0.0,0.0,0.0,Map(),Map(),Map()),None), queryEndpoint=remote-url, requestTimeoutMs=10000) on InProcessPlanDispatcher(QueryConfig(10 seconds,300000,1,50,antlr,true,true,None,Some(10000),None,None,25,true,false,true,Set(),Some(plannerSelector),Map(filodb-query-exec-metadataexec -> 65536, filodb-query-exec-aggregate-large-container -> 65536),RoutingConfig(true,3 days,true,3000)))
         |-T~AggregatePresenter(aggrOp=Sum, aggrParams=List(), rangeParams=RangeParams(7800,400,10000))
         |--E~LocalPartitionReduceAggregateExec(aggrOp=Sum, aggrParams=List()) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-1666791464],raw)
         |---T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
         |----T~PeriodicSamplesMapper(start=7800000, step=400000, end=10000000, window=Some(600000), functionId=Some(Rate), rawSource=true, offsetMs=None)
         |-----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=3, chunkMethod=TimeRangeChunkScan(7200000,10000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-1666791464],raw)
         |---T~AggregateMapReduce(aggrOp=Sum, aggrParams=List(), without=List(), by=List())
         |----T~PeriodicSamplesMapper(start=7800000, step=400000, end=10000000, window=Some(600000), functionId=Some(Rate), rawSource=true, offsetMs=None)
         |-----E~MultiSchemaPartitionsExec(dataset=timeseries, shard=19, chunkMethod=TimeRangeChunkScan(7200000,10000000), filters=List(ColumnFilter(job,Equals(app)), ColumnFilter(__name__,Equals(test))), colName=None, schema=None) on ActorPlanDispatcher(Actor[akka://default/system/testProbe-1#-1666791464],raw)""".stripMargin

    val engine1 = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local",
      dataset, queryConfig.copy(routingConfig = queryConfig.routingConfig.copy(
        supportRemoteRawExport = true,
        periodOfUncertaintyMs = 3000)), false)
    val lp5 = Parser.queryRangeToLogicalPlan(query1, TimeStepParams(1000, 400, 10000))
    val promQlQueryParam5 = PromQlQueryParams(query1, 1000, 400, 10000)

    val execPlan3 = engine1.materialize(lp5, QueryContext(origQueryParams = promQlQueryParam5, plannerParams =
      PlannerParams(processMultiPartition = true)))
    validatePlan(execPlan3, expectedPlanWithRemoteExportAndUncertainty)


  }

  describe("time-split aggregate pushdown") {
    // P1 (remote) holds data for [1000s, 6999s] and P2 (local) from 7000s onwards
    val splitPartitions = List(
      PartitionAssignment("remote", "remote-url", TimeRange(1000 * 1000L, 6999 * 1000L), workUnit = "testWorkUnit"),
      PartitionAssignment("local", "local-url", TimeRange(7000 * 1000L, 15000 * 1000L), workUnit = "testWorkUnit")
    )
    val splitLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] =
        if (routingKey.equals(Map("job" -> "app")))
          splitPartitions.filter(p => p.timeRange.startMs <= timeRange.endMs && p.timeRange.endMs >= timeRange.startMs)
        else Nil
      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter],
                                         timeRange: TimeRange): List[PartitionAssignment] = splitPartitions
    }
    val uncertaintyMs = 60000L
    val pushdownRoutingConfig = queryConfig.routingConfig.copy(supportRemoteRawExport = true,
      periodOfUncertaintyMs = uncertaintyMs, enableTimeSplitAggregatePushdown = true)

    def planner(routingConfig: RoutingConfig): MultiPartitionPlanner =
      new MultiPartitionPlanner(splitLocationProvider, localPlanner, "local", dataset,
        queryConfig.copy(routingConfig = routingConfig), false)

    def materialize(mpp: MultiPartitionPlanner, query: String, start: Long, step: Long, end: Long): ExecPlan = {
      val lp = Parser.queryRangeToLogicalPlan(query, TimeStepParams(start, step, end))
      mpp.materialize(lp, QueryContext(origQueryParams = PromQlQueryParams(query, start, step, end),
        plannerParams = PlannerParams(processMultiPartition = true)))
    }

    def allPlans(plan: ExecPlan): Seq[ExecPlan] = plan +: (plan match {
      case n: NonLeafExecPlan => n.children.flatMap(allPlans)
      case _                  => Nil
    })

    def overlapMerges(plan: ExecPlan): Set[StitchOverlapMerge] =
      allPlans(plan).collect { case s: StitchRvsExec => s.overlapMerge }.toSet

    def remoteParams(plan: ExecPlan): PromQlQueryParams =
      plan.asInstanceOf[PromQlRemoteExec].queryContext.origQueryParams.asInstanceOf[PromQlQueryParams]

    def presenterRange(plan: ExecPlan): Option[RangeParams] =
      plan.rangeVectorTransformers.collectFirst { case a: AggregatePresenter => a.rangeParams }

    it("should push down sum(rate) to both partitions with overlapping ranges and sum the results") {
      val query = """sum(rate(test{job="app"}[10m]))"""
      val plan = materialize(planner(pushdownRoutingConfig), query, 1000, 100, 10000)

      plan shouldBe a[StitchRvsExec]
      val stitch = plan.asInstanceOf[StitchRvsExec]
      stitch.overlapMerge shouldEqual StitchOverlapMerge.Sum
      stitch.outputRvRange shouldEqual Some(RvRange(1000000, 100000, 10000000))
      stitch.children.size shouldEqual 2
      // no raw exports: only one StitchRvsExec in the whole tree
      allPlans(plan).count(_.isInstanceOf[StitchRvsExec]) shouldEqual 1

      // local plans first. P2 starts at split - uncertainty = 6940s, snapped to the step grid = 7000s
      presenterRange(stitch.children.head) shouldEqual Some(RangeParams(7000, 100, 10000))
      // P1 ends at split + lookback + uncertainty = 6999s + 600s + 60s = 7659s, snapped down to the grid = 7600s
      val p1Params = remoteParams(stitch.children(1))
      p1Params.promQl shouldEqual """sum(rate(test{job="app"}[600s]))"""
      (p1Params.startSecs, p1Params.stepSecs, p1Params.endSecs) shouldEqual ((1000L, 100L, 7600L))
    }

    it("should account for offset when computing the overlapping ranges") {
      val query = """sum(rate(test{job="app"}[10m] offset 5m))"""
      val plan = materialize(planner(pushdownRoutingConfig), query, 1000, 100, 10000)
      val stitch = plan.asInstanceOf[StitchRvsExec]
      stitch.overlapMerge shouldEqual StitchOverlapMerge.Sum
      // P2 starts at 7000s + 300s - 60s = 7240s, snapped to 7300s
      presenterRange(stitch.children.head) shouldEqual Some(RangeParams(7300, 100, 10000))
      // P1 ends at 6999s + 300s + 600s + 60s = 7959s, snapped down to 7900s
      val p1Params = remoteParams(stitch.children(1))
      (p1Params.startSecs, p1Params.endSecs) shouldEqual ((1000L, 7900L))
    }

    it("should use Max and Min merges for max(max_over_time) and min(min_over_time)") {
      val maxPlan = materialize(planner(pushdownRoutingConfig),
        """max(max_over_time(test{job="app"}[10m])) by (instance)""", 1000, 100, 10000)
      maxPlan.asInstanceOf[StitchRvsExec].overlapMerge shouldEqual StitchOverlapMerge.Max
      val minPlan = materialize(planner(pushdownRoutingConfig),
        """min(min_over_time(test{job="app"}[10m]))""", 1000, 100, 10000)
      minPlan.asInstanceOf[StitchRvsExec].overlapMerge shouldEqual StitchOverlapMerge.Min
    }

    it("should push down instant queries to both partitions when the instant is in the overlap") {
      val query = """sum(increase(test{job="app"}[10m]))"""
      val plan = materialize(planner(pushdownRoutingConfig), query, 7300, 1, 7300)
      val stitch = plan.asInstanceOf[StitchRvsExec]
      stitch.overlapMerge shouldEqual StitchOverlapMerge.Sum
      stitch.children.size shouldEqual 2
      presenterRange(stitch.children.head).map(r => (r.startSecs, r.endSecs)) shouldEqual Some((7300L, 7300L))
      val p1Params = remoteParams(stitch.children(1))
      (p1Params.startSecs, p1Params.endSecs) shouldEqual ((7300L, 7300L))
    }

    it("should not push down queries that cannot be decomposed across time partitions") {
      Seq("""count(rate(test{job="app"}[10m]))""",
          """avg(rate(test{job="app"}[10m]))""",
          """sum(test{job="app"})""",
          """sum(last_over_time(test{job="app"}[10m]))""",
          """max(rate(test{job="app"}[10m]))""",
          """sum(irate(test{job="app"}[10m]))""").foreach { query =>
        val plan = materialize(planner(pushdownRoutingConfig), query, 1000, 100, 10000)
        withClue(query) {
          overlapMerges(plan) shouldEqual Set(StitchOverlapMerge.NaNOnConflict)
        }
      }
    }

    it("should not push down when the feature is disabled or the tenant has remote stitch disabled") {
      val query = """sum(rate(test{job="app"}[10m]))"""
      val disabled = materialize(planner(pushdownRoutingConfig.copy(enableTimeSplitAggregatePushdown = false)),
        query, 1000, 100, 10000)
      overlapMerges(disabled) shouldEqual Set(StitchOverlapMerge.NaNOnConflict)

      val disabledTenant = materialize(planner(pushdownRoutingConfig.copy(stitchDisabledTenantColumn = "job",
        tenantsWithDisabledRemoteStitch = Set("app"))), query, 1000, 100, 10000)
      overlapMerges(disabledTenant) should not contain StitchOverlapMerge.Sum
    }

    it("should push down only for tenants on the allow list when one is configured") {
      // "job" is the tenant column here since it is the only shard key label in these tests
      val allowAppConfig = pushdownRoutingConfig.copy(stitchDisabledTenantColumn = "job",
        timeSplitAggregatePushdownTenants = Set("app"))
      val query = """sum(rate(test{job="app"}[10m]))"""

      // tenant on the allow list
      materialize(planner(allowAppConfig), query, 1000, 100, 10000)
        .asInstanceOf[StitchRvsExec].overlapMerge shouldEqual StitchOverlapMerge.Sum

      // tenant not on the allow list
      val otherTenant = materialize(planner(allowAppConfig.copy(timeSplitAggregatePushdownTenants = Set("other"))),
        query, 1000, 100, 10000)
      overlapMerges(otherTenant) shouldEqual Set(StitchOverlapMerge.NaNOnConflict)

      // query without an equality filter on the tenant column
      val noTenantFilter = materialize(planner(allowAppConfig.copy(stitchDisabledTenantColumn = "_ws_",
        timeSplitAggregatePushdownTenants = Set("app"))), query, 1000, 100, 10000)
      overlapMerges(noTenantFilter) shouldEqual Set(StitchOverlapMerge.NaNOnConflict)

      // regex filter on the tenant column does not match the allow list
      val regexTenant = materialize(planner(allowAppConfig), """sum(rate(test{job=~"app"}[10m]))""",
        1000, 100, 10000)
      overlapMerges(regexTenant) should not contain StitchOverlapMerge.Sum

      // the deny list still applies on top of the allow list
      val deniedTenant = materialize(planner(allowAppConfig.copy(tenantsWithDisabledRemoteStitch = Set("app"))),
        query, 1000, 100, 10000)
      overlapMerges(deniedTenant) should not contain StitchOverlapMerge.Sum
    }

    it("should not push down when the eligible aggregate is only part of the query") {
      // Eligibility is decided on the whole plan whose leaves span the split, so these use the raw export path
      Seq("""sum(rate(test{job="app"}[10m])) + sum(rate(test{job="app"}[5m]))""",
          """sum(rate(test{job="app"}[10m])) * 60""",
          """abs(sum(rate(test{job="app"}[10m])))""").foreach { query =>
        val plan = materialize(planner(pushdownRoutingConfig), query, 1000, 100, 10000)
        withClue(query) {
          overlapMerges(plan) should not contain StitchOverlapMerge.Sum
        }
      }
    }

    def v2Planner(assignments: List[PartitionAssignmentTrait]): MultiPartitionPlanner = {
      val provider = new PartitionLocationProvider {
        override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] =
          throw new UnsupportedOperationException("V2 assignments expected")
        override def getPartitionsTrait(routingKey: Map[String, String],
                                        timeRange: TimeRange): List[PartitionAssignmentTrait] =
          if (routingKey.equals(Map("job" -> "app")))
            assignments.filter(p => p.timeRange.startMs <= timeRange.endMs && p.timeRange.endMs >= timeRange.startMs)
          else Nil
        override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter],
                                           timeRange: TimeRange): List[PartitionAssignment] = Nil
      }
      new MultiPartitionPlanner(provider, localPlanner, "local", dataset,
        queryConfig.copy(routingConfig = pushdownRoutingConfig), false)
    }

    def childRange(plan: ExecPlan): (Long, Long) = plan match {
      case r: PromQlRemoteExec => (remoteParams(r).startSecs, remoteParams(r).endSecs)
      case other               => presenterRange(other).map(r => (r.startSecs, r.endSecs)).get
    }

    def childPartition(plan: ExecPlan): String = plan match {
      case _: PromQlRemoteExec => "remote"
      case _                   => "local"
    }

    it("should plan a partition only once when it appears in more than one V2 assignment") {
      // Only the proportions change at 7000s; both assignments contain the same two partitions. Planning a child
      // per assignment would count both partitions twice in the overlap [7000s, 7600s].
      val assignments = List[PartitionAssignmentTrait](
        PartitionAssignmentV2(Map(
          "local" -> PartitionDetails("local", "local-url", None, 0.5f, "testWorkUnit"),
          "remote" -> PartitionDetails("remote", "remote-url", None, 0.5f, "testWorkUnit")),
          TimeRange(1000 * 1000L, 6999 * 1000L)),
        PartitionAssignmentV2(Map(
          "local" -> PartitionDetails("local", "local-url", None, 0.25f, "testWorkUnit"),
          "remote" -> PartitionDetails("remote", "remote-url", None, 0.75f, "testWorkUnit")),
          TimeRange(7000 * 1000L, 15000 * 1000L)))
      val plan = materialize(v2Planner(assignments), """sum(rate(test{job="app"}[10m]))""", 1000, 100, 10000)

      val stitch = plan.asInstanceOf[StitchRvsExec]
      stitch.overlapMerge shouldEqual StitchOverlapMerge.Sum
      stitch.children.map(childPartition).sorted shouldEqual Seq("local", "remote")
      stitch.children.map(childRange).toSet shouldEqual Set((1000L, 10000L))
      allPlans(plan).count(_.isInstanceOf[StitchRvsExec]) shouldEqual 1
    }

    it("should plan each partition over the hull of its V2 assignments when partitions are added") {
      // remote holds all the data until 7000s, then the data is spread across local and remote
      val assignments = List[PartitionAssignmentTrait](
        PartitionAssignmentV2(Map(
          "remote" -> PartitionDetails("remote", "remote-url", None, 1.0f, "testWorkUnit")),
          TimeRange(1000 * 1000L, 6999 * 1000L)),
        PartitionAssignmentV2(Map(
          "local" -> PartitionDetails("local", "local-url", None, 0.5f, "testWorkUnit"),
          "remote" -> PartitionDetails("remote", "remote-url", None, 0.5f, "testWorkUnit")),
          TimeRange(7000 * 1000L, 15000 * 1000L)))
      val plan = materialize(v2Planner(assignments), """sum(rate(test{job="app"}[10m]))""", 1000, 100, 10000)

      val stitch = plan.asInstanceOf[StitchRvsExec]
      stitch.overlapMerge shouldEqual StitchOverlapMerge.Sum
      stitch.children.map(c => childPartition(c) -> childRange(c)).toMap shouldEqual
        Map("remote" -> ((1000L, 10000L)), "local" -> ((7000L, 10000L)))
    }

    it("should push down regardless of the raw export limit and with raw export disabled") {
      val query = """sum(rate(test{job="app"}[10m]))"""
      // A raw export limit smaller than the lookback does not affect the pushdown
      val tinyRawExportLimit = pushdownRoutingConfig.copy(
        maxRemoteRawExportTimeRange = scala.concurrent.duration.FiniteDuration(1, "minute"))
      materialize(planner(tinyRawExportLimit), query, 1000, 100, 10000)
        .asInstanceOf[StitchRvsExec].overlapMerge shouldEqual StitchOverlapMerge.Sum
      // The pushdown does not depend on enable-remote-raw-exports
      val rawExportOff = pushdownRoutingConfig.copy(supportRemoteRawExport = false)
      materialize(planner(rawExportOff), query, 1000, 100, 10000)
        .asInstanceOf[StitchRvsExec].overlapMerge shouldEqual StitchOverlapMerge.Sum
    }
  }

  it ("should give the correct routing keys") {
    val dummyPartitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = ???
      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] = ???
    }
    val mpp = new MultiPartitionPlanner(dummyPartitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)
    val lp = Parser.queryRangeToLogicalPlan("""foo{job=~"abc|def"} + foo{job="ghi"}""", TimeStepParams(1000, 100, 2000))
    val expected = Set(Map("job" -> "abc"), Map("job" -> "def"), Map("job" -> "ghi"))
    mpp.getRoutingKeys(lp) shouldEqual expected
  }

  it ("should not throw for regex filters on shard keys in metadata queries") {
    val dummyPartitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = ???
      override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] = ???
    }
    val mpp = new MultiPartitionPlanner(dummyPartitionLocationProvider, localPlanner, "local", dataset, queryConfig)
    val lp = Parser.metadataQueryToLogicalPlan("""foo{job=~"abc|def"}""", TimeStepParams(1000, 100, 2000))
    noException should be thrownBy {
      mpp.getRoutingKeys(lp)
    }
  }

  describe("supportRemoteRawExport") {

    // Helper to create a planner with a specific routing config for testing this method
    def makePlanner(routingConfig: RoutingConfig): MultiPartitionPlanner = {
      val qc = queryConfig.copy(routingConfig = routingConfig)
      new MultiPartitionPlanner(
        new PartitionLocationProvider {
          override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = Nil
          override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] = Nil
        },
        localPlanner,
        "local",
        dataset,
        qc,
        false
      )
    }

    val tenantColumn = "tenant"
    val disabledTenants = Set("t-disabled-1", "t-disabled-2")

    it("should return false if global flag is false") {
      val routingConfig = RoutingConfig(supportRemoteRawExport = false, stitchDisabledTenantColumn = tenantColumn, tenantsWithDisabledRemoteStitch = disabledTenants)
      val planner = makePlanner(routingConfig)
      val lp = Parser.queryRangeToLogicalPlan("""metric{tenant="t-enabled-1"}""", TimeStepParams(1000, 100, 2000))
      // Should be false even for an enabled tenant because the global flag is off
      planner.supportRemoteRawExport(lp) shouldBe false
    }

    it("should return true if global flag is true and no tenant filter is present") {
      val routingConfig = RoutingConfig(supportRemoteRawExport = true, stitchDisabledTenantColumn = tenantColumn, tenantsWithDisabledRemoteStitch = disabledTenants)
      val planner = makePlanner(routingConfig)
      val lp = Parser.queryRangeToLogicalPlan("""metric{job="some-job"}""", TimeStepParams(1000, 100, 2000))
      planner.supportRemoteRawExport(lp) shouldBe true
    }

    it("should return true if global flag is true and tenant is not in the disabled list") {
      val routingConfig = RoutingConfig(supportRemoteRawExport = true, stitchDisabledTenantColumn = tenantColumn, tenantsWithDisabledRemoteStitch = disabledTenants)
      val planner = makePlanner(routingConfig)
      val lp = Parser.queryRangeToLogicalPlan("""metric{tenant="t-enabled-1"}""", TimeStepParams(1000, 100, 2000))
      planner.supportRemoteRawExport(lp) shouldBe true
    }

    it("should return false if global flag is true and tenant IS in the disabled list") {
      val routingConfig = RoutingConfig(supportRemoteRawExport = true, stitchDisabledTenantColumn = tenantColumn, tenantsWithDisabledRemoteStitch = disabledTenants)
      val planner = makePlanner(routingConfig)
      val lp = Parser.queryRangeToLogicalPlan("""metric{tenant="t-disabled-1"}""", TimeStepParams(1000, 100, 2000))
      planner.supportRemoteRawExport(lp) shouldBe false
    }

    it("should return false for a binary join where one side has a disabled tenant") {
      val routingConfig = RoutingConfig(supportRemoteRawExport = true, stitchDisabledTenantColumn = tenantColumn, tenantsWithDisabledRemoteStitch = disabledTenants)
      val planner = makePlanner(routingConfig)
      val lp = Parser.queryRangeToLogicalPlan("""metric_a{tenant="t-enabled-1"} + metric_b{tenant="t-disabled-2"}""", TimeStepParams(1000, 100, 2000))
      planner.supportRemoteRawExport(lp) shouldBe false
    }

    it("should return true for a binary join where both tenants are enabled") {
      val routingConfig = RoutingConfig(supportRemoteRawExport = true, stitchDisabledTenantColumn = tenantColumn, tenantsWithDisabledRemoteStitch = disabledTenants)
      val planner = makePlanner(routingConfig)
      val lp = Parser.queryRangeToLogicalPlan("""metric_a{tenant="t-enabled-1"} + metric_b{tenant="t-enabled-2"}""", TimeStepParams(1000, 100, 2000))
      planner.supportRemoteRawExport(lp) shouldBe true
    }

    it("should ignore non-Equals filters on the tenant column") {
      val routingConfig = RoutingConfig(supportRemoteRawExport = true, stitchDisabledTenantColumn = tenantColumn, tenantsWithDisabledRemoteStitch = disabledTenants)
      val planner = makePlanner(routingConfig)
      // Regex filter on a disabled tenant should be ignored, so export should be enabled.
      val lp = Parser.queryRangeToLogicalPlan("""metric{tenant=~"t-disabled-1"}""", TimeStepParams(1000, 100, 2000))
      planner.supportRemoteRawExport(lp) shouldBe true
    }

    it("should ignore filters on other columns") {
      val routingConfig = RoutingConfig(supportRemoteRawExport = true, stitchDisabledTenantColumn = tenantColumn, tenantsWithDisabledRemoteStitch = disabledTenants)
      val planner = makePlanner(routingConfig)
      // A filter on 'job' with a value that matches a disabled tenant should be ignored.
      val lp = Parser.queryRangeToLogicalPlan("""metric{job="t-disabled-1"}""", TimeStepParams(1000, 100, 2000))
      planner.supportRemoteRawExport(lp) shouldBe true
    }

    it("should return false if any of multiple tenant filters is disabled") {
      val routingConfig = RoutingConfig(supportRemoteRawExport = true, stitchDisabledTenantColumn = tenantColumn, tenantsWithDisabledRemoteStitch = disabledTenants)
      val planner = makePlanner(routingConfig)
      val lpWithMultipleFilters = Parser.queryRangeToLogicalPlan("""metric{tenant="t-enabled-1"} + metric{tenant="t-disabled-1"}""", TimeStepParams(1000, 100, 2000))
      planner.supportRemoteRawExport(lpWithMultipleFilters) shouldBe false
    }
  }

  describe("resolveMetadataPartitions fallback behavior") {

    // Helper: builds a PartitionLocationProvider where getMetadataPartitions and getPartitions
    // return different remote partitions so tests can verify which code path was taken.
    def makeFallbackProvider(metadataUrl: String, directUrl: String): PartitionLocationProvider =
      new PartitionLocationProvider {
        override def getPartitions(routingKey: Map[String, String],
                                   timeRange: TimeRange): List[PartitionAssignment] =
          List(PartitionAssignment("direct-partition", directUrl, TimeRange(timeRange.startMs, timeRange.endMs), workUnit = "testWorkUnit"))

        override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter],
                                           timeRange: TimeRange): List[PartitionAssignment] =
          List(PartitionAssignment("legacy-partition", metadataUrl, TimeRange(timeRange.startMs, timeRange.endMs), workUnit = "testWorkUnit"))
      }

    val multiShardDataset = MetricsTestData.timeseriesDatasetMultipleShardKeys
    val multiShardSchemas = Schemas(multiShardDataset.schema)

    def makeMultiShardPlanner(provider: PartitionLocationProvider,
                               qConfig: QueryConfig = queryConfig): MultiPartitionPlanner = {
      val lp = new SingleClusterPlanner(multiShardDataset, multiShardSchemas, mapperRef,
        earliestRetainedTimestampFn = 0, qConfig, "raw")
      new MultiPartitionPlanner(provider, lp, "local", multiShardDataset, qConfig)
    }

    // LabelValues queries are used here because getRawSeriesFilters handles LabelValues directly,
    // allowing resolveMetadataPartitions to inspect the shard key filters.
    val labelValuesQueryParams = PromQlQueryParams("", startSeconds, step, endSeconds)

    it("should fall back to getMetadataPartitions when a shard key filter is non-Equals (regex)") {
      val provider = makeFallbackProvider("legacy-remote-url", "direct-remote-url")
      val engine = makeMultiShardPlanner(provider)
      // _ns_ uses a regex filter (EqualsRegex), not Equals → areEqualFilters=false → fallback
      val lp = Parser.labelValuesQueryToLogicalPlan(
        Seq("__metric__"), Some("""_ws_="demo",_ns_=~"ns.*""""),
        TimeStepParams(startSeconds, step, endSeconds))
      val execPlan = engine.materialize(lp, QueryContext(origQueryParams = labelValuesQueryParams,
        plannerParams = PlannerParams(processMultiPartition = true)))

      execPlan.isInstanceOf[MetadataRemoteExec] shouldEqual true
      execPlan.asInstanceOf[MetadataRemoteExec].queryEndpoint shouldEqual "legacy-remote-url"
    }

    it("should fall back to getMetadataPartitions when a shard key filter is NotEquals") {
      val provider = makeFallbackProvider("legacy-remote-url", "direct-remote-url")
      val engine = makeMultiShardPlanner(provider)
      // _ns_!="ns1" is a NotEquals filter, not Equals → areEqualFilters=false → fallback
      val lp = Parser.labelValuesQueryToLogicalPlan(
        Seq("__metric__"), Some("""_ws_="demo",_ns_!="ns1""""),
        TimeStepParams(startSeconds, step, endSeconds))
      val execPlan = engine.materialize(lp, QueryContext(origQueryParams = labelValuesQueryParams,
        plannerParams = PlannerParams(processMultiPartition = true)))

      execPlan.isInstanceOf[MetadataRemoteExec] shouldEqual true
      execPlan.asInstanceOf[MetadataRemoteExec].queryEndpoint shouldEqual "legacy-remote-url"
    }

    it("should use getPartitions directly when all shard key filters are Equals") {
      val provider = makeFallbackProvider("legacy-remote-url", "direct-remote-url")
      val engine = makeMultiShardPlanner(provider)
      // Both _ws_ and _ns_ are Equals filters → new routing path via getPartitions
      val lp = Parser.labelValuesQueryToLogicalPlan(
        Seq("__metric__"), Some("""_ws_="demo",_ns_="ns1""""),
        TimeStepParams(startSeconds, step, endSeconds))
      val execPlan = engine.materialize(lp, QueryContext(origQueryParams = labelValuesQueryParams,
        plannerParams = PlannerParams(processMultiPartition = true)))

      execPlan.isInstanceOf[MetadataRemoteExec] shouldEqual true
      execPlan.asInstanceOf[MetadataRemoteExec].queryEndpoint shouldEqual "direct-remote-url"
    }

    it("should resolve metadata partitions through getPartitionsTrait, not the V1 getPartitions") {
      // getPartitions is kept only for backward compatibility and maps to the traffic router's V1 read
      // API, which rejects namespaces converted to the V2 schema ("please use the V2 read API"). The
      // provider below fails the V1 method so a regression cannot pass silently.
      var traitCalls = 0
      val provider = new PartitionLocationProvider {
        override def getPartitions(routingKey: Map[String, String],
                                   timeRange: TimeRange): List[PartitionAssignment] =
          fail("resolveMetadataPartitions must not call the V1 getPartitions")

        override def getPartitionsTrait(routingKey: Map[String, String],
                                        timeRange: TimeRange): List[PartitionAssignmentTrait] = {
          traitCalls += 1
          List(PartitionAssignment("direct-partition", "direct-remote-url",
            TimeRange(timeRange.startMs, timeRange.endMs), workUnit = "testWorkUnit"))
        }

        override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter],
                                           timeRange: TimeRange): List[PartitionAssignment] =
          fail("all-Equals shard keys should not take the fallback path")
      }
      val engine = makeMultiShardPlanner(provider)
      val lp = Parser.labelValuesQueryToLogicalPlan(
        Seq("__metric__"), Some("""_ws_="demo",_ns_="ns1""""),
        TimeStepParams(startSeconds, step, endSeconds))
      val execPlan = engine.materialize(lp, QueryContext(origQueryParams = labelValuesQueryParams,
        plannerParams = PlannerParams(processMultiPartition = true)))

      traitCalls shouldEqual 1
      execPlan.asInstanceOf[MetadataRemoteExec].queryEndpoint shouldEqual "direct-remote-url"
    }

    it("should pass unwrapped shard key values in the routing key to getPartitions") {
      // The other tests in this describe block only assert which provider method was called, so they
      // pass even when the routing key values are wrong. Capture the key itself: the values have to be
      // the filter values ("demo"/"ns1"), not the filters' toString ("Equals(demo)"), or the lookup
      // matches no partition assignment and metadata queries silently stop fanning out.
      var capturedRoutingKey: Map[String, String] = null
      val provider = new PartitionLocationProvider {
        override def getPartitions(routingKey: Map[String, String],
                                   timeRange: TimeRange): List[PartitionAssignment] = {
          capturedRoutingKey = routingKey
          List(PartitionAssignment("direct-partition", "direct-remote-url",
            TimeRange(timeRange.startMs, timeRange.endMs), workUnit = "testWorkUnit"))
        }

        override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter],
                                           timeRange: TimeRange): List[PartitionAssignment] =
          List(PartitionAssignment("legacy-partition", "legacy-remote-url",
            TimeRange(timeRange.startMs, timeRange.endMs), workUnit = "testWorkUnit"))
      }
      val engine = makeMultiShardPlanner(provider)
      val lp = Parser.labelValuesQueryToLogicalPlan(
        Seq("__metric__"), Some("""_ws_="demo",_ns_="ns1""""),
        TimeStepParams(startSeconds, step, endSeconds))
      engine.materialize(lp, QueryContext(origQueryParams = labelValuesQueryParams,
        plannerParams = PlannerParams(processMultiPartition = true)))

      capturedRoutingKey shouldEqual Map("_ws_" -> "demo", "_ns_" -> "ns1")
    }

    it("should fall back to getMetadataPartitions when useLegacyMetadataRouting is true") {
      val provider = makeFallbackProvider("legacy-remote-url", "direct-remote-url")
      val legacyConfig = queryConfig.copy(
        routingConfig = queryConfig.routingConfig.copy(useLegacyMetadataRouting = true))
      val engine = makeMultiShardPlanner(provider, legacyConfig)
      // Even with all-Equals filters, useLegacyMetadataRouting forces the legacy path
      val lp = Parser.labelValuesQueryToLogicalPlan(
        Seq("__metric__"), Some("""_ws_="demo",_ns_="ns1""""),
        TimeStepParams(startSeconds, step, endSeconds))
      val execPlan = engine.materialize(lp, QueryContext(origQueryParams = labelValuesQueryParams,
        plannerParams = PlannerParams(processMultiPartition = true)))

      execPlan.isInstanceOf[MetadataRemoteExec] shouldEqual true
      execPlan.asInstanceOf[MetadataRemoteExec].queryEndpoint shouldEqual "legacy-remote-url"
    }

    it("should fall back to getMetadataPartitions for SeriesKeysByFilters with regex shard key filter") {
      val provider = makeFallbackProvider("legacy-remote-url", "direct-remote-url")
      val engine = makeMultiShardPlanner(provider)
      // Non-equals (regex) filter on _ns_ via SeriesKeysByFilters →
      // resolveMetadataPartitions should fall back to getMetadataPartitions
      val lp = Parser.metadataQueryToLogicalPlan(
        """foo{_ns_=~"ns.*"}""",
        TimeStepParams(startSeconds, step, endSeconds))
      val metadataQueryParams = PromQlQueryParams("notUsedQuery", startSeconds, step, endSeconds)
      val execPlan = engine.materialize(lp, QueryContext(origQueryParams = metadataQueryParams,
        plannerParams = PlannerParams(processMultiPartition = true)))

      execPlan.isInstanceOf[MetadataRemoteExec] shouldEqual true
      execPlan.asInstanceOf[MetadataRemoteExec].queryEndpoint shouldEqual "legacy-remote-url"
    }

    it("should use getPartitions directly when all shard key filters are Equals (SeriesKeysByFilters)") {
      val provider = makeFallbackProvider("legacy-remote-url", "direct-remote-url")
      val engine = makeMultiShardPlanner(provider)
      // Both _ws_ and _ns_ are Equals filters and present → direct path via getPartitions
      val lp = Parser.metadataQueryToLogicalPlan(
        """foo{_ws_="demo",_ns_="ns1"}""",
        TimeStepParams(startSeconds, step, endSeconds))
      val metadataQueryParams = PromQlQueryParams("notUsedQuery", startSeconds, step, endSeconds)
      val execPlan = engine.materialize(lp, QueryContext(origQueryParams = metadataQueryParams,
        plannerParams = PlannerParams(processMultiPartition = true)))

      execPlan.isInstanceOf[MetadataRemoteExec] shouldEqual true
      execPlan.asInstanceOf[MetadataRemoteExec].queryEndpoint shouldEqual "direct-remote-url"
    }

    it("should fall back to getMetadataPartitions when a shard-key filter is missing (LabelValues)") {
      val provider = makeFallbackProvider("legacy-remote-url", "direct-remote-url")
      val engine = makeMultiShardPlanner(provider)
      // Only _ws_ filter present, _ns_ is missing — not all shard-key columns are present
      // so should fall back to getMetadataPartitions, not getPartitions
      val lp = Parser.labelValuesQueryToLogicalPlan(
        Seq("instance"), Some("""_ws_="demo""""),
        TimeStepParams(startSeconds, step, endSeconds))
      val execPlan = engine.materialize(lp, QueryContext(origQueryParams = labelValuesQueryParams,
        plannerParams = PlannerParams(processMultiPartition = true)))

      execPlan.isInstanceOf[MetadataRemoteExec] shouldEqual true
      execPlan.asInstanceOf[MetadataRemoteExec].queryEndpoint shouldEqual "legacy-remote-url"
    }

    it("should fall back to getMetadataPartitions when a shard-key filter is missing (SeriesKeysByFilters)") {
      val provider = makeFallbackProvider("legacy-remote-url", "direct-remote-url")
      val engine = makeMultiShardPlanner(provider)
      // Only _ws_ filter present, _ns_ is missing — not all shard-key columns are present
      // so should fall back to getMetadataPartitions, not getPartitions
      val lp = Parser.metadataQueryToLogicalPlan(
        """foo{_ws_="demo"}""",
        TimeStepParams(startSeconds, step, endSeconds))
      val metadataQueryParams = PromQlQueryParams("notUsedQuery", startSeconds, step, endSeconds)
      val execPlan = engine.materialize(lp, QueryContext(origQueryParams = metadataQueryParams,
        plannerParams = PlannerParams(processMultiPartition = true)))

      execPlan.isInstanceOf[MetadataRemoteExec] shouldEqual true
      execPlan.asInstanceOf[MetadataRemoteExec].queryEndpoint shouldEqual "legacy-remote-url"
    }
  }

  it("should generate correct remote plans for PromQL queries with metric names " +
     "that cannot prepend selector curly braces") {
    val queries = Seq(
      """{__name__="foo bar baz"}""",
      """{__name__="!@#$%^&*()"}""",
      """{job="app1",__name__="foo bar baz"}""",
      """sum({job="app1",__name__="foo bar baz"})""",
      """histogram_quantile({job="app1",__name__="foo bar baz"})""",
      """({job="app1",__name__="foo bar baz"} + {job="app1",__name__="foo bar baz"})"""
    )

    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = Nil
      override def getPartitionsTrait(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignmentTrait] = {
        List(PartitionAssignmentV2(
          Map("remote" -> PartitionDetails("remote", "remote-url", None, 1.0f, "testWorkUnit")),
          TimeRange(1000 * 1000, 10000 * 1000)
        ))
      }
      override def getMetadataPartitions(nonMetricShardKeyFilters: scala.Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] = ???
    }
    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)

    for (query <- queries) {
      val lp = Parser.queryRangeToLogicalPlan(query, TimeStepParams(1000, 100, 10000))
      val promQlQueryParams = PromQlQueryParams(query, 1000, 100, 10000)
      val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams,
        plannerParams = PlannerParams(processMultiPartition = true)))
      val remoteExecQuery = execPlan.asInstanceOf[PromQlRemoteExec].promQlQueryParams.promQl
      remoteExecQuery shouldEqual query
    }
  }

  it("should generate correct remote plans for metadata queries with metric names " +
     "that cannot prepend selector curly braces") {
    val queries = Seq(
      """{__name__="foo bar baz"}""",
      """{__name__="!@#$%^&*()"}""",
      """{job="app1",__name__="!@#$%^&*()"}"""
    )

    val partitionLocationProvider = new PartitionLocationProvider {
      override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] = {
        List(PartitionAssignment("remote", "remote-url", TimeRange(1000 * 1000, 10000 * 1000), None, "testWorkUnit"))
      }
      override def getMetadataPartitions(nonMetricShardKeyFilters: scala.Seq[ColumnFilter], timeRange: TimeRange): List[PartitionAssignment] = {
        List(PartitionAssignment("remote", "remote-url", TimeRange(1000 * 1000, 10000 * 1000), None, "testWorkUnit"))
      }
    }
    val engine = new MultiPartitionPlanner(partitionLocationProvider, localPlanner, "local", dataset, queryConfig, false)

    for (query <- queries) {
      val lp = Parser.metadataQueryToLogicalPlan(query, TimeStepParams(1000, 100, 10000))
      val promQlQueryParams = PromQlQueryParams(query, 1000, 100, 10000)
      val execPlan = engine.materialize(lp, QueryContext(origQueryParams = promQlQueryParams,
        plannerParams = PlannerParams(processMultiPartition = true)))
      val remoteExecQuery = execPlan.asInstanceOf[MetadataRemoteExec].promQlQueryParams.promQl
      remoteExecQuery shouldEqual query
    }
  }

  describe("LabelAudit") {
    val auditParams = Map("audit" -> "long_label_values", "limit" -> "5")
    val auditLp = LabelAudit(Seq(ColumnFilter("_ws_", Equals("demo")), ColumnFilter("_ns_", EqualsRegex("App-.*"))),
      auditParams, startSeconds * 1000, endSeconds * 1000)
    val auditQueryParams = PromQlQueryParams("", startSeconds, step, endSeconds, Some("/api/v1/audit"))

    def auditEngine(assignments: List[PartitionAssignment]): MultiPartitionPlanner = {
      val provider = new PartitionLocationProvider {
        override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] =
          assignments
        override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter],
                                           timeRange: TimeRange): List[PartitionAssignment] = assignments
      }
      new MultiPartitionPlanner(provider, localPlanner, "local", dataset, queryConfig, false)
    }

    def plan(engine: MultiPartitionPlanner, processMultiPartition: Boolean = true): ExecPlan =
      engine.materialize(auditLp, QueryContext(origQueryParams = auditQueryParams,
        plannerParams = PlannerParams(processMultiPartition = processMultiPartition)))

    it("should call every partition's remote endpoint, the local one too, and concatenate the rows") {
      val execPlan = plan(auditEngine(List(
        PartitionAssignment("remote", "remote-url", TimeRange(startSeconds * 1000, endSeconds * 1000), workUnit = "wu"),
        PartitionAssignment("local", "local-url", TimeRange(startSeconds * 1000, endSeconds * 1000), workUnit = "wu"))))

      execPlan.isInstanceOf[PartKeysDistConcatExec] shouldEqual true
      val remotes = execPlan.children.map(_.asInstanceOf[MetadataRemoteExec])
      remotes.map(_.queryEndpoint) shouldEqual Seq("remote-url/api/v1/audit", "local-url/api/v1/audit")
      // The audit params plus the quoted filter; never `labels`.
      remotes.foreach(_.urlParams shouldEqual auditParams + ("filter" -> """_ws_="demo",_ns_=~"App-.*""""))
      remotes.foreach(_.queryContext.plannerParams.processMultiPartition shouldEqual false)
    }

    it("should call a partition once when a time split lists it more than once") {
      val execPlan = plan(auditEngine(List(
        PartitionAssignment("remote", "remote-url", TimeRange(startSeconds * 1000, localPartitionStart * 1000 - 1),
          workUnit = "wu"),
        PartitionAssignment("remote", "remote-url", TimeRange(localPartitionStart * 1000, endSeconds * 1000),
          workUnit = "wu"))))

      execPlan.isInstanceOf[MetadataRemoteExec] shouldEqual true
      execPlan.asInstanceOf[MetadataRemoteExec].queryEndpoint shouldEqual "remote-url/api/v1/audit"
    }

    it("should return an empty result, not fall back to the local planner, when there are no partitions") {
      plan(auditEngine(Nil)).isInstanceOf[EmptyResultExec] shouldEqual true
    }

    it("should be rejected by the local planners") {
      val thrown = intercept[UnsupportedOperationException] {
        plan(auditEngine(Nil), processMultiPartition = false)
      }
      thrown.getMessage shouldEqual LabelAudit.OnlyMultiPartition
    }

    it("should route to the namespace's partition for Equals _ws_ and _ns_, else to the workspace's partitions") {
      val nsPartition = PartitionAssignment("ns-partition", "ns-url",
        TimeRange(startSeconds * 1000, endSeconds * 1000), workUnit = "wu")
      val wsPartitions = List(nsPartition,
        PartitionAssignment("other-partition", "other-url", TimeRange(startSeconds * 1000, endSeconds * 1000),
          workUnit = "wu"))
      val provider = new PartitionLocationProvider {
        override def getPartitions(routingKey: Map[String, String], timeRange: TimeRange): List[PartitionAssignment] =
          if (routingKey == Map("_ws_" -> "demo", "_ns_" -> "App-1")) List(nsPartition) else Nil
        override def getMetadataPartitions(nonMetricShardKeyFilters: Seq[ColumnFilter],
                                           timeRange: TimeRange): List[PartitionAssignment] = wsPartitions
      }
      // A dataset whose shard keys are _ws_ and _ns_, as for Prometheus data.
      val multiShardDataset = MetricsTestData.timeseriesDatasetMultipleShardKeys
      val multiShardPlanner = new SingleClusterPlanner(multiShardDataset, Schemas(multiShardDataset.schema), mapperRef,
        earliestRetainedTimestampFn = 0, queryConfig, "raw")
      val engine = new MultiPartitionPlanner(provider, multiShardPlanner, "local", multiShardDataset, queryConfig)
      def endpoints(filters: Seq[ColumnFilter]): Seq[String] = {
        val execPlan = engine.materialize(auditLp.copy(filters = filters), QueryContext(
          origQueryParams = auditQueryParams, plannerParams = PlannerParams(processMultiPartition = true)))
        (if (execPlan.children.isEmpty) Seq(execPlan) else execPlan.children)
          .map(_.asInstanceOf[MetadataRemoteExec].queryEndpoint)
      }

      endpoints(Seq(ColumnFilter("_ws_", Equals("demo")), ColumnFilter("_ns_", Equals("App-1")))) shouldEqual
        Seq("ns-url/api/v1/audit")
      endpoints(Seq(ColumnFilter("_ws_", Equals("demo")), ColumnFilter("_ns_", EqualsRegex("App-.*")))) shouldEqual
        Seq("ns-url/api/v1/audit", "other-url/api/v1/audit")
      endpoints(Seq(ColumnFilter("_ws_", Equals("demo")))) shouldEqual
        Seq("ns-url/api/v1/audit", "other-url/api/v1/audit")
    }

    it("should replace filters and keep its params") {
      val replaced = auditLp.replaceFilters(Seq(ColumnFilter("_ws_", Equals("other"))))
      replaced shouldEqual auditLp.copy(filters = Seq(ColumnFilter("_ws_", Equals("other"))))
      auditLp.isRoutable shouldEqual false
    }
  }
}
