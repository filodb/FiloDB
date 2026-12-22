package filodb.coordinator.queryplanner


import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers
import filodb.coordinator.queryplanner.PlannerUtil._
import filodb.core.query.PromQlQueryParams
import filodb.prometheus.ast.TimeStepParams
import filodb.prometheus.parse.Parser
import filodb.query.{IntervalSelector, LabelValues, LogicalPlan, RawSeries}


class PlannerUtilSpec  extends AnyFunSpec with Matchers {

  val (start, end) =  (1691965619L, 1691965619L)


  it ("should rewrite the plan to make RawSeries support remote calls") {
    val expectedRangeSelector = IntervalSelector(0, 100)
    val q1 = "foo{}[10m]"
    val lp1 = rewritePlanWithRemoteRawExport(
      Parser.queryRangeToLogicalPlan(q1, TimeStepParams(start, 0, end)), expectedRangeSelector)
    assert(LogicalPlan.findLeafLogicalPlans(lp1) forall{
      case rs: RawSeries  =>
        rs.supportsRemoteDataCall && rs.rangeSelector == expectedRangeSelector &&
          rs.lookbackMs.isDefined && rs.lookbackMs.get == 600000L && !rs.offsetMs.isDefined
      case _              => false
    })

    val q2 = "foo{} + bar{}"
    val lp2 = rewritePlanWithRemoteRawExport(
      Parser.queryRangeToLogicalPlan(q2, TimeStepParams(start, 0, end)), expectedRangeSelector)
    assert(LogicalPlan.findLeafLogicalPlans(lp2) forall {
      case rs: RawSeries =>
        // Stale lookback of 5 mins is included
        rs.supportsRemoteDataCall &&  rs.lookbackMs.isDefined && rs.lookbackMs.get == 300000L && !rs.offsetMs.isDefined
      case _ => false
    })

    val q3 = "sum(rate(foo{}[5m])) + sum(rate(bar{}[5m] offset 5m))"
    val lp3 = rewritePlanWithRemoteRawExport(
      Parser.queryRangeToLogicalPlan(q3, TimeStepParams(start, 0, end)), expectedRangeSelector)
    assert(LogicalPlan.findLeafLogicalPlans(lp3) forall {
      case rs: RawSeries =>
        rs.supportsRemoteDataCall &&
          (if(rs.filters.head.filter.valuesStrings.head.asInstanceOf[String] == "foo") {
            rs.lookbackMs.isDefined && rs.lookbackMs.get == 300000L && !rs.offsetMs.isDefined
          } else {
            rs.lookbackMs.isDefined && rs.lookbackMs.get == 600000L && !rs.offsetMs.isDefined
          })
      case _ => false
    })

    val q4 = "sum_over_time(foo{}[10m] offset 10m)"
    val lp4 = rewritePlanWithRemoteRawExport(
      Parser.queryRangeToLogicalPlan(q4, TimeStepParams(start, 0, end)), expectedRangeSelector)
    assert(LogicalPlan.findLeafLogicalPlans(lp4) forall {
      case rs: RawSeries =>
        rs.supportsRemoteDataCall && rs.lookbackMs.isDefined && rs.lookbackMs.get == 1200000L && !rs.offsetMs.isDefined
      case _ => false
    })


    val q5 = "sum(rate(foo{}[5m]))[10m:1m]"
    val lp5 = rewritePlanWithRemoteRawExport(
      Parser.queryRangeToLogicalPlan(q5, TimeStepParams(start, 0, end)), expectedRangeSelector)
    assert(LogicalPlan.findLeafLogicalPlans(lp5) forall {
      case rs: RawSeries =>
        rs.supportsRemoteDataCall && rs.lookbackMs.isDefined && rs.lookbackMs.get == 300000L && !rs.offsetMs.isDefined
      case _ => false
    })

    val q6 = "sum_over_time(foo{}[10m] offset 10m)"
    val lp6 = rewritePlanWithRemoteRawExport(
      Parser.queryRangeToLogicalPlan(q6, TimeStepParams(start, 0, end)), expectedRangeSelector,
      additionalLookbackMs = 600000)
    assert(LogicalPlan.findLeafLogicalPlans(lp6) forall {
      case rs: RawSeries =>
        rs.supportsRemoteDataCall && rs.lookbackMs.isDefined && rs.lookbackMs.get == 1800000L && !rs.offsetMs.isDefined
      case _ => false
    })

    val q7 = "sum(rate(foo{}[5m])) + sum(rate(bar{}[5m] offset 5m))"
    val lp7 = rewritePlanWithRemoteRawExport(
      Parser.queryRangeToLogicalPlan(q7, TimeStepParams(start, 0, end)), expectedRangeSelector,
      additionalLookbackMs = 600000)
    assert(LogicalPlan.findLeafLogicalPlans(lp7) forall {
      case rs: RawSeries =>
        rs.supportsRemoteDataCall &&
          (if (rs.filters.head.filter.valuesStrings.head.asInstanceOf[String] == "foo") {
            rs.lookbackMs.isDefined && rs.lookbackMs.get == 900000L && !rs.offsetMs.isDefined
          } else {
            rs.lookbackMs.isDefined && rs.lookbackMs.get == 1200000L && !rs.offsetMs.isDefined
          })
      case _ => false
    })
  }

  it(" replaceLastBucketFromMetricName should replace bucket names correctly") {
    PlannerUtil.replaceLastBucketOccurenceStringFromMetricName("test_metric_bucket") shouldEqual "test_metric"
    PlannerUtil.replaceLastBucketOccurenceStringFromMetricName("test_bucket_bucket") shouldEqual "test_bucket"
    PlannerUtil.replaceLastBucketOccurenceStringFromMetricName("my_bucket_bucket_bucket_bucket") shouldEqual
      "my_bucket_bucket_bucket"
    PlannerUtil.replaceLastBucketOccurenceStringFromMetricName("testbucket") shouldEqual "testbucket"
    PlannerUtil.replaceLastBucketOccurenceStringFromMetricName("testBucket_bucket") shouldEqual "testBucket"
  }

  it ("should quote filter values so the remote parses them back unchanged") {
    val values = Seq("plain", "Queue Depth", "\"Queue Depth\"", "x\"y", "app\\.prod", "C:\\temp\\", "a,b", "")
    values.foreach { v =>
      Parser.parseLabelValueFilter("l=" + quoteFilterValue(v)).map(_.value) shouldEqual Seq(v)
    }
    quoteFilterValue("\"Queue Depth\"") shouldEqual "\"\\\"Queue Depth\\\"\""
    quoteFilterValue("app\\.prod") shouldEqual "\"app\\\\.prod\""
  }

  it ("should send v2 label values filters that the remote parses to the same filters") {
    val filter = "_ws_=\"ase\",_ns_=~\"app\\\\.prod\",hbl_metric=\"\\\"Queue Depth\\\"\",a=\"x,y\""
    val lp = Parser.labelValuesQueryToLogicalPlan(Seq("hbl_pf"), Some(filter), TimeStepParams(1000, 1, 2000))
      .asInstanceOf[LabelValues]
    val params = getLabelValuesUrlParams(lp, PromQlQueryParams("", 1000, 1, 2000,
      Some("/api/v2/label/values")))

    params("filter") shouldEqual filter
    val remote = Parser.labelValuesQueryToLogicalPlan(Seq("hbl_pf"), Some(params("filter")),
      TimeStepParams(1000, 1, 2000)).asInstanceOf[LabelValues]
    remote.filters shouldEqual lp.filters
  }

  it ("should keep v1 label values filters unquoted") {
    val lp = Parser.labelValuesQueryToLogicalPlan(Seq("hbl_pf"), Some("_ws_=\"ase\",_ns_=\"app\""),
      TimeStepParams(1000, 1, 2000)).asInstanceOf[LabelValues]
    val params = getLabelValuesUrlParams(lp, PromQlQueryParams("", 1000, 1, 2000,
      Some("/api/v1/label/hbl_pf/values")))

    params("filter") shouldEqual "_ws_=ase,_ns_=app"
  }

  // How filters were serialized before values were escaped. For values with no quote or backslash
  // the output must stay byte-identical to this.
  private def legacyV2Filter(lp: LabelValues): String =
    lp.filters.map { f =>
      f.column + f.filter.operatorString + "\"" + f.filter.valuesStrings.head.toString + "\""
    }.mkString(",")

  it ("should quote values without quotes or backslashes exactly as before") {
    val parts = Seq("a", "Z9", " ", ".", "*", "|", "/", "(", ")", ",", ":", "-", "_", "{", "}", "[", "]", "=", "~",
      "'", "`", "é", "")
    val random = new scala.util.Random(20261222L)
    (0 until 10000).foreach { _ =>
      val value = Seq.fill(random.nextInt(6))(parts(random.nextInt(parts.size))).mkString
      quoteFilterValue(value) shouldEqual "\"" + value + "\""
    }
  }

  it ("should send v2 filters without quotes or backslashes exactly as before") {
    val filters = Seq(
      "_ws_=\"demo\"",
      "_ws_=\"demo\",_ns_=\"App-1\",__name__=\"http_requests_total\"",
      "_ws_=\"demo\",_ns_=~\"App-.*|Other\",job!=\"api server\",le!~\"0.5|1\"",
      "_ws_=\"ws\",_ns_=\"ns\",hbl_metric=\"JMX: Load Average\",path=\"/v1/items (all)\"",
      "_ws_=\"ws\",_ns_=\"ns\",a=\"x,y\",b=\"\""
    )
    filters.foreach { filter =>
      val lp = Parser.labelValuesQueryToLogicalPlan(Seq("_ns_"), Some(filter), TimeStepParams(1000, 1, 2000))
        .asInstanceOf[LabelValues]
      val params = getLabelValuesUrlParams(lp, PromQlQueryParams("", 1000, 1, 2000, Some("/api/v2/label/values")))
      params("filter") shouldEqual legacyV2Filter(lp)
      params("filter") shouldEqual filter
    }
  }
}
