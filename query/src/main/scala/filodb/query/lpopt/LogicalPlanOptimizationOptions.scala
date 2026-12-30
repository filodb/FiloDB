package filodb.query.lpopt

/**
 * Selects the logical plan optimizations to apply in LogicalPlan.optimize
 *
 * @param aggRuleProvider if defined, use higher level pre-aggregated metrics where possible.
 *                        See AggLpOptimization.
 * @param hAvgGate if defined and enabled, rewrite sum(rate(foo::sum[w])) / sum(rate(foo::count[w])) as
 *                 havg(rate(foo[w])), except where the gate reports a shard key move.
 *                 See HAvgLpOptimization and HAvgOptimizationGate.
 */
final case class LogicalPlanOptimizationOptions(aggRuleProvider: Option[AggRuleProvider] = None,
                                                hAvgGate: Option[HAvgOptimizationGate] = None) {
  def anyEnabled: Boolean = aggRuleProvider.isDefined || hAvgGate.isDefined
}
