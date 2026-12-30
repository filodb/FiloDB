package filodb.query.lpopt

import filodb.core.metrics.FilodbMetrics
import filodb.query._

/**
 * Rewrites a division of the aggregated rates of the sum and count columns of a histogram into a havg
 * query, which reads both columns in a single pass:
 *
 * {{{
 *   sum(rate(foo::sum{tags}[5m])) / sum(rate(foo::count{tags}[5m]))  =>  havg(rate(foo{tags}[5m]))
 * }}}
 *
 * Also applies to increase instead of rate, and to by / without clauses that are the same on both sides.
 *
 * Note that we do not actually check whether the metric is a histogram to apply this optimization
 *
 * This type of query is usually not applicable for counters and gauges.
 * Even if they were applied on counters or gauges for whatever scenario, and if the query pattern matches,
 * the rewrite can happen anyway since the logic for average calculation remains the same irrespective of whether
 * it is a histogram or not.
 */
object HAvgLpOptimization {

  private val numHistAvgLpOptimized = FilodbMetrics.counter("num_hist_avg_lps_optimized")

  private val SumColumn = "sum"
  private val CountColumn = "count"
  private val supportedRangeFunctions: Set[RangeFunctionId] = Set(RangeFunctionId.Rate, RangeFunctionId.Increase)

  /**
   * @param gate consulted after the join matches the rewrite pattern. The rewrite is skipped if the join
   *             involves a shard key move. See HAvgOptimizationGate.
   * @return Some(havg plan) if the join can be rewritten, None otherwise
   */
  def optimizeWithHAvg(join: PeriodicSeriesPlan, gate: HAvgOptimizationGate): Option[Aggregate] = join match {
    case BinaryJoin(lhs: Aggregate, BinaryOperator.DIV, Cardinality.OneToOne, rhs: Aggregate, None, Nil, Nil)
      if isSumAggregate(lhs) && isSumAggregate(rhs) && sameClause(lhs.clauseOpt, rhs.clauseOpt) =>
      (lhs.vectors, rhs.vectors) match {
        case (lw: PeriodicSeriesWithWindowing, rw: PeriodicSeriesWithWindowing) =>
          (lw.series, rw.series) match {
            case (ls: RawSeries, rs: RawSeries)
              if ls.columns == Seq(SumColumn) && rs.columns == Seq(CountColumn) &&
                 sameWindowing(lw, rw) && sameRawSeries(ls, rs) && !gate.involvesShardKeyMove(join) =>
              numHistAvgLpOptimized.increment()
              Some(Aggregate(AggregationOperator.HAvg,
                             lw.copy(series = ls.copy(columns = Nil)), Nil, lhs.clauseOpt))
            case _ => None
          }
        case _ => None
      }
    case _ => None
  }

  private def isSumAggregate(agg: Aggregate): Boolean =
    agg.operator == AggregationOperator.Sum && agg.params.isEmpty

  private def sameClause(l: Option[AggregateClause], r: Option[AggregateClause]): Boolean = (l, r) match {
    case (None, None) => true
    case (Some(lc), Some(rc)) => lc.clauseType == rc.clauseType && lc.labels.toSet == rc.labels.toSet
    case _ => false
  }

  private def sameWindowing(l: PeriodicSeriesWithWindowing, r: PeriodicSeriesWithWindowing): Boolean =
    supportedRangeFunctions.contains(l.function) && l.function == r.function &&
      l.functionArgs.isEmpty && r.functionArgs.isEmpty &&
      l.startMs == r.startMs && l.stepMs == r.stepMs && l.endMs == r.endMs && l.window == r.window &&
      l.offsetMs == r.offsetMs && l.atMs == r.atMs

  private def sameRawSeries(l: RawSeries, r: RawSeries): Boolean =
    l.filters.toSet == r.filters.toSet && l.rangeSelector == r.rangeSelector &&
      l.lookbackMs == r.lookbackMs && l.offsetMs == r.offsetMs &&
      l.supportsRemoteDataCall == r.supportsRemoteDataCall
}
