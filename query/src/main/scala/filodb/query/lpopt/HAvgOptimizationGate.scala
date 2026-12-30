package filodb.query.lpopt

import filodb.query.LogicalPlan

/**
 * Controls whether the havg optimization (see HAvgLpOptimization) may rewrite
 * sum(rate(foo::sum[w])) / sum(rate(foo::count[w])) as havg(rate(foo[w])).
 *
 * The rewritten plan reads the sum and count columns in one pass. That only works when the HAvg aggregation reaches
 * the leaf SelectRawPartitionsExec, which then selects both columns. When a shard key is moving from one partition
 * to another, MultiPartitionPlanner exports raw data from each partition instead (see
 * MultiPartitionPlanner.materializeSplitLeafPlanDefault and PlannerUtil.rewritePlanWithRemoteRawExport). The
 * aggregation then runs in-process above a StitchRvsExec, and the exported PromQL can carry at most one column
 * (LogicalPlanParser.filtersToQuery). The rewritten query fails on that path, while the original division works.
 * Implementations must therefore report shard key moves so that the rewrite is skipped for them.
 */
trait HAvgOptimizationGate {

  /**
   * Whether the havg optimization is enabled at all. When false, involvesShardKeyMove is never called.
   *
   * Enable only after every node in every partition runs code that understands the HAvg aggregation operator.
   * Rewritten plans reach other nodes as PromQL (`havg(...)`) across partitions, and as serialized ExecPlans within
   * a partition. Nodes on older code cannot parse or deserialize them.
   */
  def hAvgEnabled: Boolean

  /**
   * Returns true if any shard key that the given plan reads is assigned to more than one partition during the
   * time range that the plan reads. The optimizer then leaves the plan unchanged.
   *
   * Called once for each sum/count division that matches the havg rewrite pattern, with that division (a BinaryJoin)
   * as the argument. Not called for plans that don't match, so most queries need no partition lookup.
   *
   * Guidelines, so that the answer matches when MultiPartitionPlanner falls back to raw export:
   *  - Use the same check as MultiPartitionPlanner.materializePlanHandleSplitLeaf, which sends a plan down the
   *    split-leaf (raw export) path when any RawSeries leaf has more than one assignment:
   *    return PartitionLocationPlanner.getPartitions(plan, queryParams).size > 1. Both leaves of a matching
   *    division have the same filters, so one call on the division gives the same assignments as one call per leaf.
   *  - Pass the same PromQlQueryParams that the planner receives (QueryContext.origQueryParams). getPartitions widens
   *    their [start, end] by the plan's offsets and lookback. That widening covers the moves that cause the
   *    split-point gap exports in materializeSplitLeafPlanDefault.
   *  - Return false when there are no assignments. MultiPartitionPlanner treats that as the local partition.
   *  - Return false for a single PartitionAssignmentV2 whose proportionMap has several partitions. That plan does not
   *    take the split-leaf path: MultiPartitionPlanner.materializeAggregate pushes the whole havg aggregate down to
   *    each partition, because havg's inner plan has no nested aggregate or join.
   *  - Shard key filters must be resolved to concrete values first. getPartitions accepts only Equals and pipe-only
   *    regex filters (for example `_ns_=~"a|b"`), and expands the latter into every value combination. For other
   *    regex filters, either resolve the values with the same shardKeyMatcher that ShardKeyRegexPlanner uses, and
   *    check every combination, or return true to skip the rewrite. Do not throw: an exception here would fail
   *    a query that would otherwise run.
   *  - Return true if the lookup fails or is inconclusive. Skipping the rewrite is always safe because the original
   *    division gives the same result.
   *  - The lookup may be a remote call. Cache the result per request where possible, since the planner looks up the
   *    same partitions again.
   *
   * @param plan the sum/count division that the optimizer is about to rewrite
   * @return true to skip the havg rewrite for this plan, false to allow it
   */
  def involvesShardKeyMove(plan: LogicalPlan): Boolean
}
