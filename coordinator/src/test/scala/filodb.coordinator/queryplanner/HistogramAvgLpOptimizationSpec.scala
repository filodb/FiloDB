package filodb.coordinator.queryplanner

import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import filodb.core.query.ColumnFilter
import filodb.prometheus.ast.TimeStepParams
import filodb.prometheus.parse.Parser
import filodb.prometheus.parse.Parser.Antlr
import filodb.query._
import filodb.query.lpopt.{AggRuleProvider, LogicalPlanOptimizations}
import filodb.query.util.{AggRule, ExcludeAggRule}

class HistogramAvgLpOptimizationSpec extends AnyFunSpec with Matchers {

  private val endSeconds = 30000L
  private val startSeconds = 15000L
  private val step = 2

  private def newProvider(aggRules: List[AggRule], enabled: Boolean = true): AggRuleProvider = new AggRuleProvider {
    override def getAggRuleVersions(filters: Seq[ColumnFilter], rs: IntervalSelector): List[AggRule] = aggRules
    override def aggRuleOptimizationEnabled(filters: Seq[ColumnFilter]): Boolean = enabled
  }

  private val excludeRules = List(
    ExcludeAggRule("1", "agg1_1", Set("instance", "pod"), 10000000L, active = true, level = "1")
  )

  private val histAvgOnly = LogicalPlanOptimizations(histogramAvg = true)

  private def optimize(query: String, opts: LogicalPlanOptimizations): String = {
    val lp = Parser.queryRangeToLogicalPlan(query, TimeStepParams(startSeconds, step, endSeconds), Antlr)
    LogicalPlanParser.convertToQuery(lp.optimize(opts))
  }

  private def testOptimization(opts: LogicalPlanOptimizations, testCases: Seq[(String, String)]): Unit = {
    for { (query, expected) <- testCases } {
      withClue(s"query=$query") {
        optimize(query, opts) shouldEqual expected
      }
    }
  }

  // query is not changed, except for parens added around binary ops by LogicalPlanParser
  private def testNoOptimization(opts: LogicalPlanOptimizations, queries: Seq[String]): Unit = {
    for { query <- queries } {
      withClue(s"query=$query") {
        val lp = Parser.queryRangeToLogicalPlan(query, TimeStepParams(startSeconds, step, endSeconds), Antlr)
        lp.optimize(opts) shouldEqual lp
      }
    }
  }

  it("should produce a histogram_avg logical plan") {
    val query = """sum(rate(foo::sum{_ws_="demo",_ns_="App"}[5m])) / sum(rate(foo::count{_ws_="demo",_ns_="App"}[5m]))"""
    val lp = Parser.queryRangeToLogicalPlan(query, TimeStepParams(startSeconds, step, endSeconds), Antlr)
    val expected = Parser.queryRangeToLogicalPlan("""histogram_avg(rate(foo{_ws_="demo",_ns_="App"}[5m]))""",
      TimeStepParams(startSeconds, step, endSeconds), Antlr)
    lp.optimize(histAvgOnly) shouldEqual expected
    expected.asInstanceOf[Aggregate].operator shouldEqual AggregationOperator.HistogramAvg
  }

  it("should optimize rate and increase") {
    testOptimization(histAvgOnly, Seq(
      """sum(rate(foo::sum{_ws_="demo",_ns_="App"}[5m])) / sum(rate(foo::count{_ws_="demo",_ns_="App"}[5m]))"""
        -> """histogram_avg(rate(foo{_ws_="demo",_ns_="App"}[300s]))""",
      """sum(increase(foo::sum{_ws_="demo",_ns_="App"}[5m])) / sum(increase(foo::count{_ws_="demo",_ns_="App"}[5m]))"""
        -> """histogram_avg(increase(foo{_ws_="demo",_ns_="App"}[300s]))""",
    ))
  }

  it("should optimize when by / without labels match on both sides") {
    testOptimization(histAvgOnly, Seq(
      """sum(rate(foo::sum{_ws_="demo",_ns_="App"}[5m])) by (a, b) / sum(rate(foo::count{_ws_="demo",_ns_="App"}[5m])) by (a, b)"""
        -> """histogram_avg(rate(foo{_ws_="demo",_ns_="App"}[300s])) by (a,b)""",
      // label order does not matter
      """sum(rate(foo::sum{_ws_="demo",_ns_="App"}[5m])) by (a, b) / sum(rate(foo::count{_ws_="demo",_ns_="App"}[5m])) by (b, a)"""
        -> """histogram_avg(rate(foo{_ws_="demo",_ns_="App"}[300s])) by (a,b)""",
      """sum(rate(foo::sum{_ws_="demo",_ns_="App"}[5m])) without (pod) / sum(rate(foo::count{_ws_="demo",_ns_="App"}[5m])) without (pod)"""
        -> """histogram_avg(rate(foo{_ws_="demo",_ns_="App"}[300s])) without (pod)""",
    ))
  }

  it("should optimize when filters are in different order, with offset, and with aggregated metric names") {
    testOptimization(histAvgOnly, Seq(
      """sum(rate(foo::sum{_ws_="demo",_ns_="App",a=~"x.*"}[5m])) / sum(rate(foo::count{a=~"x.*",_ns_="App",_ws_="demo"}[5m]))"""
        -> """histogram_avg(rate(foo{_ws_="demo",_ns_="App",a=~"x.*"}[300s]))""",
      """sum(rate(foo::sum{_ws_="demo",_ns_="App"}[5m] offset 1h)) / sum(rate(foo::count{_ws_="demo",_ns_="App"}[5m] offset 1h))"""
        -> """histogram_avg(rate(foo{_ws_="demo",_ns_="App"}[300s] offset 3600s))""",
      """sum(rate(foo:::agg1_1::sum{_ws_="demo",_ns_="App"}[5m])) / sum(rate(foo:::agg1_1::count{_ws_="demo",_ns_="App"}[5m]))"""
        -> """histogram_avg(rate(foo:::agg1_1{_ws_="demo",_ns_="App"}[300s]))""",
    ))
  }

  it("should optimize nested joins") {
    testOptimization(histAvgOnly, Seq(
      """sum(rate(foo::sum{_ws_="demo",_ns_="App"}[5m])) / sum(rate(foo::count{_ws_="demo",_ns_="App"}[5m])) > 2"""
        -> """(histogram_avg(rate(foo{_ws_="demo",_ns_="App"}[300s])) > 2.0)""",
      """sum(rate(foo::sum{_ws_="demo",_ns_="App"}[5m])) / sum(rate(foo::count{_ws_="demo",_ns_="App"}[5m])) + sum(rate(bar{_ws_="demo",_ns_="App"}[5m]))"""
        -> """(histogram_avg(rate(foo{_ws_="demo",_ns_="App"}[300s])) + sum(rate(bar{_ws_="demo",_ns_="App"}[300s])))""",
      """abs(sum(rate(foo::sum{_ws_="demo",_ns_="App"}[5m])) / sum(rate(foo::count{_ws_="demo",_ns_="App"}[5m])))"""
        -> """abs(histogram_avg(rate(foo{_ws_="demo",_ns_="App"}[300s])))""",
      """optimize_with_agg(sum(rate(foo::sum{_ws_="demo",_ns_="App"}[5m])) / sum(rate(foo::count{_ws_="demo",_ns_="App"}[5m])))"""
        -> """optimize_with_agg(histogram_avg(rate(foo{_ws_="demo",_ns_="App"}[300s])))""",
    ))
  }

  it("should not optimize when the query does not match") {
    testNoOptimization(histAvgOnly, Seq(
      // different by labels
      """sum(rate(foo::sum{_ws_="demo",_ns_="App"}[5m])) by (a) / sum(rate(foo::count{_ws_="demo",_ns_="App"}[5m])) by (b)""",
      // by on one side only
      """sum(rate(foo::sum{_ws_="demo",_ns_="App"}[5m])) by (a) / sum(rate(foo::count{_ws_="demo",_ns_="App"}[5m]))""",
      // by vs without with same labels
      """sum(rate(foo::sum{_ws_="demo",_ns_="App"}[5m])) by (a) / sum(rate(foo::count{_ws_="demo",_ns_="App"}[5m])) without (a)""",
      // join keys present
      """sum(rate(foo::sum{_ws_="demo",_ns_="App"}[5m])) by (a) / on (a) sum(rate(foo::count{_ws_="demo",_ns_="App"}[5m])) by (a)""",
      """sum(rate(foo::sum{_ws_="demo",_ns_="App"}[5m])) by (a) / ignoring (b) sum(rate(foo::count{_ws_="demo",_ns_="App"}[5m])) by (a)""",
      """sum(rate(foo::sum{_ws_="demo",_ns_="App"}[5m])) by (a) / on (a) group_left sum(rate(foo::count{_ws_="demo",_ns_="App"}[5m])) by (a)""",
      // count / sum
      """sum(rate(foo::count{_ws_="demo",_ns_="App"}[5m])) / sum(rate(foo::sum{_ws_="demo",_ns_="App"}[5m]))""",
      // not a division
      """sum(rate(foo::sum{_ws_="demo",_ns_="App"}[5m])) * sum(rate(foo::count{_ws_="demo",_ns_="App"}[5m]))""",
      // different metric or filters
      """sum(rate(foo::sum{_ws_="demo",_ns_="App"}[5m])) / sum(rate(bar::count{_ws_="demo",_ns_="App"}[5m]))""",
      """sum(rate(foo::sum{_ws_="demo",_ns_="App",a="1"}[5m])) / sum(rate(foo::count{_ws_="demo",_ns_="App"}[5m]))""",
      // different window, offset or range function
      """sum(rate(foo::sum{_ws_="demo",_ns_="App"}[5m])) / sum(rate(foo::count{_ws_="demo",_ns_="App"}[10m]))""",
      """sum(rate(foo::sum{_ws_="demo",_ns_="App"}[5m] offset 1h)) / sum(rate(foo::count{_ws_="demo",_ns_="App"}[5m]))""",
      """sum(rate(foo::sum{_ws_="demo",_ns_="App"}[5m])) / sum(increase(foo::count{_ws_="demo",_ns_="App"}[5m]))""",
      // unsupported range function
      """sum(sum_over_time(foo::sum{_ws_="demo",_ns_="App"}[5m])) / sum(sum_over_time(foo::count{_ws_="demo",_ns_="App"}[5m]))""",
      // other aggregation operator
      """avg(rate(foo::sum{_ws_="demo",_ns_="App"}[5m])) / avg(rate(foo::count{_ws_="demo",_ns_="App"}[5m]))""",
      // no aggregation
      """rate(foo::sum{_ws_="demo",_ns_="App"}[5m]) / rate(foo::count{_ws_="demo",_ns_="App"}[5m])""",
      // prometheus naming convention is not optimized
      """sum(rate(foo_sum{_ws_="demo",_ns_="App"}[5m])) / sum(rate(foo_count{_ws_="demo",_ns_="App"}[5m]))""",
      // no column selector
      """sum(rate(foo{_ws_="demo",_ns_="App"}[5m])) / sum(rate(foo::count{_ws_="demo",_ns_="App"}[5m]))""",
    ))
  }

  it("should not optimize within no_optimize") {
    testNoOptimization(histAvgOnly.copy(aggRuleProvider = Some(newProvider(excludeRules))), Seq(
      """no_optimize(sum(rate(foo::sum{_ws_="demo",_ns_="App"}[5m])) / sum(rate(foo::count{_ws_="demo",_ns_="App"}[5m])))""",
    ))
    // only the subtree under no_optimize is not optimized
    testOptimization(histAvgOnly, Seq(
      """no_optimize(sum(rate(foo::sum{_ws_="demo",_ns_="App"}[5m])) / sum(rate(foo::count{_ws_="demo",_ns_="App"}[5m]))) + sum(rate(bar::sum{_ws_="demo",_ns_="App"}[5m])) / sum(rate(bar::count{_ws_="demo",_ns_="App"}[5m]))"""
        -> """(no_optimize((sum(rate(foo::sum{_ws_="demo",_ns_="App"}[300s])) / sum(rate(foo::count{_ws_="demo",_ns_="App"}[300s])))) + histogram_avg(rate(bar{_ws_="demo",_ns_="App"}[300s])))""",
    ))
  }

  it("should not optimize when the histogram_avg optimization is turned off") {
    val queries = Seq(
      """sum(rate(foo::sum{_ws_="demo",_ns_="App"}[5m])) / sum(rate(foo::count{_ws_="demo",_ns_="App"}[5m]))""")
    testNoOptimization(LogicalPlanOptimizations(), queries)
    testNoOptimization(LogicalPlanOptimizations(aggRuleProvider = Some(newProvider(Nil))), queries)
  }

  it("should optimize independently of the pre-agg optimization settings") {
    val query = """sum(rate(foo::sum{_ws_="demo",_ns_="App"}[5m])) / sum(rate(foo::count{_ws_="demo",_ns_="App"}[5m]))"""
    val expected = """histogram_avg(rate(foo{_ws_="demo",_ns_="App"}[300s]))"""
    // no provider
    optimize(query, histAvgOnly) shouldEqual expected
    // provider with optimization disabled
    optimize(query, histAvgOnly.copy(aggRuleProvider = Some(newProvider(excludeRules, enabled = false)))) shouldEqual
      expected
    // provider with no matching rules
    optimize(query, histAvgOnly.copy(aggRuleProvider = Some(newProvider(Nil)))) shouldEqual expected
  }

  it("should apply histogram_avg optimization after the pre-agg optimization") {
    val opts = LogicalPlanOptimizations(aggRuleProvider = Some(newProvider(excludeRules)), histogramAvg = true)
    testOptimization(opts, Seq(
      """sum(rate(foo::sum{_ws_="demo",_ns_="App"}[5m])) / sum(rate(foo::count{_ws_="demo",_ns_="App"}[5m]))"""
        -> """histogram_avg(rate(foo:::agg1_1{_ws_="demo",_ns_="App"}[300s]))""",
      """sum(rate(foo::sum{_ws_="demo",_ns_="App"}[5m])) by (container) / sum(rate(foo::count{_ws_="demo",_ns_="App"}[5m])) by (container)"""
        -> """histogram_avg(rate(foo:::agg1_1{_ws_="demo",_ns_="App"}[300s])) by (container)""",
      // pod is excluded by the rule, so pre-agg does not apply; histogram_avg still does
      """sum(rate(foo::sum{_ws_="demo",_ns_="App"}[5m])) by (pod) / sum(rate(foo::count{_ws_="demo",_ns_="App"}[5m])) by (pod)"""
        -> """histogram_avg(rate(foo{_ws_="demo",_ns_="App"}[300s])) by (pod)""",
      // pre-agg applies to the other side of an outer join that has a histogram_avg candidate
      """sum(rate(foo::sum{_ws_="demo",_ns_="App"}[5m])) / sum(rate(foo::count{_ws_="demo",_ns_="App"}[5m])) > sum(rate(bar{_ws_="demo",_ns_="App"}[5m]))"""
        -> """(histogram_avg(rate(foo:::agg1_1{_ws_="demo",_ns_="App"}[300s])) > sum(rate(bar:::agg1_1{_ws_="demo",_ns_="App"}[300s])))""",
    ))
  }

  it("useHigherLevelAggregatedMetric should not apply the histogram_avg optimization") {
    val query = """sum(rate(foo::sum{_ws_="demo",_ns_="App"}[5m])) / sum(rate(foo::count{_ws_="demo",_ns_="App"}[5m]))"""
    val lp = Parser.queryRangeToLogicalPlan(query, TimeStepParams(startSeconds, step, endSeconds), Antlr)
    LogicalPlanParser.convertToQuery(lp.useHigherLevelAggregatedMetric(newProvider(excludeRules))) shouldEqual
      """(sum(rate(foo:::agg1_1::sum{_ws_="demo",_ns_="App"}[300s])) / sum(rate(foo:::agg1_1::count{_ws_="demo",_ns_="App"}[300s])))"""
  }
}
