package filodb.prometheus.ast

import filodb.query.{Aggregate, AggregateClause, AggregationOperator, PeriodicSeriesPlan, RangeFunctionId}


sealed trait AggregateGrouping {
  def labels: Seq[String]
}

case class Without(labels: Seq[String]) extends AggregateGrouping

case class By(labels: Seq[String]) extends AggregateGrouping

case class AggregateExpression(name: String, params: Seq[Expression],
                               aggregateGrouping: Option[AggregateGrouping],
                               altFunctionParams: Seq[Expression]) extends Expression with PeriodicSeries {

  // histogram_sum / histogram_count are sugar for summing the ::sum / ::count column of a histogram.
  // For ex, histogram_sum(rate(foo[5m])) is planned exactly like sum(rate(foo::sum[5m])).
  private val histogramColumn: Option[String] = HistogramColumnAggregate.columnFor(name)

  val aggOpOption: Option[AggregationOperator] =
    if (histogramColumn.isDefined) Some(AggregationOperator.Sum)
    else AggregationOperator.withNameInsensitiveOption(name)

  if (aggOpOption.isEmpty) {
    throw new IllegalArgumentException(s"Unsupported aggregation operator [$name]")
  }

  if (params.nonEmpty && altFunctionParams.nonEmpty) {
    throw new IllegalArgumentException("Can define function params only once")
  }

  val allParams: Seq[Expression] = if (params.isEmpty) altFunctionParams else params

  if (allParams.size < 1 || allParams.size > 2) {
    throw new IllegalArgumentException("Aggregate functions have at least 1 parameter and utmost 2 parameters")
  }

  var parameter: Seq[Any] = Nil
  private val aggOp = aggOpOption.get
  private val secondParamNeeded = aggOp.equals(AggregationOperator.BottomK) ||
    aggOp.equals(AggregationOperator.TopK) || aggOp.equals(AggregationOperator.CountValues) ||
    aggOp.equals(AggregationOperator.Quantile)

  if (secondParamNeeded && allParams.size < 2)
    throw new IllegalArgumentException("2 parameters required for count_values, quantile, topk and bottomk")

  if (allParams.size == 2) {
    if (!secondParamNeeded) {
      throw new IllegalArgumentException("parameter is only required for count_values, quantile, topk and bottomk")
    }
    allParams.head match {
      case num: ScalarExpression =>
        parameter = Seq(num.toScalar)
      case s: InstantExpression =>
        parameter = Seq(s.metricName.get.replaceAll("^\"|\"$", ""))
      case literal: StringLiteral =>
        parameter = Seq(literal.str)
      case _ =>
        throw new IllegalArgumentException("First parameter to aggregate operator can be a string or number")
    }
  }

  val last: Expression = if (allParams.size == 1) allParams.head else allParams(1)
  lazy val series: PeriodicSeries = histogramColumn.fold(last)(HistogramColumnAggregate.withColumn(last, _)) match {
    case s: PeriodicSeries => s
    case _ =>
      throw new IllegalArgumentException(
        s"Second parameter to aggregate operator $name should be a vector, is instead $last"
      )
  }

  def toSeriesPlan(timeParams: TimeRangeParams): PeriodicSeriesPlan = {
    val periodicSeriesPlan = series.toSeriesPlan(timeParams)

    aggregateGrouping match {
      case Some(b: By) =>
        Aggregate(aggOpOption.get,
          periodicSeriesPlan,
          parameter,
          AggregateClause.byOpt(b.labels)
        )
      case Some(w: Without) =>
        Aggregate(aggOpOption.get,
          periodicSeriesPlan,
          parameter,
          AggregateClause.withoutOpt(w.labels)
        )
      case None =>
        Aggregate(aggOpOption.get,
          periodicSeriesPlan,
          parameter,
          None
        )
    }
  }
}

/**
 * Support for histogram_sum and histogram_count, which aggregate the sum / count column of histograms.
 * The argument must be rate(...) or increase(...) over a histogram range selector. It is rewritten to
 * select the column explicitly, i.e. foo{tags} becomes foo::sum{tags}; the result is then aggregated with sum.
 */
object HistogramColumnAggregate {
  val HistogramSum = "histogram_sum"
  val HistogramCount = "histogram_count"

  def columnFor(aggName: String): Option[String] = aggName.toLowerCase match {
    case HistogramSum   => Some("sum")
    case HistogramCount => Some("count")
    case _              => None
  }

  private def colSuffixed(metric: String, col: String) = s"$metric::$col"

  private def rejectExplicitColumn(existing: Option[String], col: String): Unit =
    if (existing.isDefined) {
      throw new IllegalArgumentException(
        s"Column ::${existing.get} cannot be specified in an argument to histogram function selecting ::$col")
    }

  private def labelsWithColumn(labels: Seq[LabelMatch], col: String): Seq[LabelMatch] = labels.map {
    case lm if lm.label == Vectors.PromMetricLabel => lm.copy(value = colSuffixed(lm.value, col))
    case lm => lm
  }

  // The only argument forms supported for histogram_sum / histogram_count
  private val allowedRangeFunctions = Seq(RangeFunctionId.Rate, RangeFunctionId.Increase).map(_.entryName)

  /**
   * Rewrites rate(foo{tags}[w]) or increase(foo{tags}[w]) to select the given column of the histogram,
   * i.e. rate(foo::col{tags}[w]). Any other argument expression is rejected.
   */
  def withColumn(expr: Expression, col: String): Expression = expr match {
    case f @ Function(fnName, Seq(re: RangeExpression)) if allowedRangeFunctions.contains(fnName.toLowerCase) =>
      rejectExplicitColumn(re.column, col)
      val newRe = if (re.metricName.isDefined) re.copy(metricName = re.metricName.map(colSuffixed(_, col)))
                  else re.copy(labelSelection = labelsWithColumn(re.labelSelection, col))
      f.copy(allParams = Seq(newRe))
    case _ =>
      throw new IllegalArgumentException(
        s"Argument to histogram function selecting ::$col should be of the form " +
          s"${allowedRangeFunctions.mkString(" or ")}(<histogram selector>[<range>])")
  }
}
