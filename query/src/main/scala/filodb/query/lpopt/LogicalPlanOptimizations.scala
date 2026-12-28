package filodb.query.lpopt

/**
 * Selects the logical plan optimizations to apply in LogicalPlan.optimize
 *
 * @param aggRuleProvider if defined, use higher level pre-aggregated metrics where possible.
 *                        See AggLpOptimization.
 * @param histogramAvg if true, rewrite sum(rate(foo::sum[w])) / sum(rate(foo::count[w])) as
 *                     histogram_avg(rate(foo[w])). See HistogramAvgLpOptimization.
 */
final case class LogicalPlanOptimizations(aggRuleProvider: Option[AggRuleProvider] = None,
                                          histogramAvg: Boolean = false) {
  def anyEnabled: Boolean = aggRuleProvider.isDefined || histogramAvg
}
