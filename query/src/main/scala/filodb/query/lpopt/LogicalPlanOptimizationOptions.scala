package filodb.query.lpopt

/**
 * Selects the logical plan optimizations to apply in LogicalPlan.optimize
 *
 * @param aggRuleProvider if defined, use higher level pre-aggregated metrics where possible.
 *                        See AggLpOptimization.
 * @param hAvg if true, rewrite sum(rate(foo::sum[w])) / sum(rate(foo::count[w])) as
 *                     havg(rate(foo[w])). See HAvgLpOptimization.
 */
final case class LogicalPlanOptimizationOptions(aggRuleProvider: Option[AggRuleProvider] = None,
                                                hAvg: Boolean = false) {
  def anyEnabled: Boolean = aggRuleProvider.isDefined || hAvg
}
