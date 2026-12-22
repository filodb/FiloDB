package filodb.core.downsample

import com.typesafe.config.Config
import net.ceedubs.ficus.Ficus._

import filodb.core.binaryrecord2.{RecordSchema, SelectedLabels}
import filodb.core.query.{ColumnFilter, Filter}

/**
 * Decides which time series are eligible for downsampling. Shared by the chunk downsampler job,
 * the downsample index job, and the raw cluster when it writes the downsample part-key index
 * (DownsamplableOnDemandPagingShard), so all three agree on the same set of series.
 *
 * Each group is a Seq of filters that are ANDed together; groups within a list are ORed.
 * A series is eligible iff:
 *   (a) allow is empty, or it matches at least one allow group, and
 *   (b) it matches no block group.
 *
 * Label matching follows PromQL semantics: a label absent from the series is treated as
 * having the empty value "". Hence `foo!="x"` and `foo=~".*"` match series without `foo`,
 * while `foo=~".+"` does not.
 */
final case class DownsampleFilter(allow: Seq[Seq[ColumnFilter]], block: Seq[Seq[ColumnFilter]]) {

  val isNoOp: Boolean = allow.isEmpty && block.isEmpty

  /** Distinct label names referenced by any filter; only these labels need to be read from a series. */
  val labels: SelectedLabels = new SelectedLabels((allow ++ block).flatten.map(_.column).distinct.toArray)

  // Groups compiled to (index into labels, match function). Filter.filterFunc creates a new closure
  // on every call, so resolve it once here.
  private def compile(groups: Seq[Seq[ColumnFilter]]): Array[Array[(Int, Any => Boolean)]] =
    groups.map(_.map(f => (labels.indexOf(f.column), f.filter.filterFunc)).toArray).toArray

  private val allowGroups = compile(allow)
  private val blockGroups = compile(block)

  /**
   * Evaluates eligibility given label values aligned with `labels.names`; null means the label is absent.
   */
  def isEligible(values: Array[String]): Boolean = {
    isNoOp ||
      ((allowGroups.isEmpty || anyGroupMatches(allowGroups, values)) && !anyGroupMatches(blockGroups, values))
  }

  /**
   * Evaluates eligibility directly on a partition key BinaryRecord, materializing only the labels
   * referenced by the filters rather than all labels of the series.
   */
  def isEligible(schema: RecordSchema, base: Any, offset: Long): Boolean = {
    isNoOp || {
      val values = new Array[String](labels.size)
      schema.selectedLabelValues(base, offset, labels, values)
      isEligible(values)
    }
  }

  def isEligible(labelMap: collection.Map[String, String]): Boolean =
    isNoOp || isEligible(labels.names.map(n => labelMap.getOrElse(n, null))) // scalastyle:ignore null

  def isEligible(labelPairs: Seq[(String, String)]): Boolean = isNoOp || isEligible(labelPairs.toMap)

  private def anyGroupMatches(groups: Array[Array[(Int, Any => Boolean)]], values: Array[String]): Boolean = {
    var g = 0
    var matched = false
    while (!matched && g < groups.length) {
      val group = groups(g)
      var allMatch = true
      var f = 0
      while (allMatch && f < group.length) {
        val v = values(group(f)._1)
        // PromQL semantics: absent label is ""
        allMatch = group(f)._2(if (v == null) "" else v) // scalastyle:ignore null
        f += 1
      }
      matched = allMatch
      g += 1
    }
    matched
  }
}

object DownsampleFilter {

  val NoOp: DownsampleFilter = DownsampleFilter(Nil, Nil)

  // Legacy equality-only config: list of label->value maps
  val AllowFiltersKey = "allow-filters"
  val BlockFiltersKey = "block-filters"
  // PromQL-style string filter groups: list of lists of strings like "label=~\"regex\""
  val AllowFilterGroupsKey = "allow-filter-groups"
  val BlockFilterGroupsKey = "block-filter-groups"

  /**
   * Builds the filter from the `filodb.downsampler` config block. Legacy `allow-filters` / `block-filters`
   * maps are converted to groups of Equals filters and combined with `allow-filter-groups` /
   * `block-filter-groups`. Missing keys are treated as empty.
   */
  def fromConfig(dsConf: Config): DownsampleFilter = {
    DownsampleFilter(
      legacyGroups(dsConf, AllowFiltersKey) ++ stringGroups(dsConf, AllowFilterGroupsKey),
      legacyGroups(dsConf, BlockFiltersKey) ++ stringGroups(dsConf, BlockFilterGroupsKey))
  }

  private def legacyGroups(conf: Config, key: String): Seq[Seq[ColumnFilter]] = {
    conf.getOrElse[Seq[Map[String, String]]](key, Nil).map { m =>
      m.toSeq.map { case (k, v) => ColumnFilter(k, Filter.Equals(v)) }
    }
  }

  private def stringGroups(conf: Config, key: String): Seq[Seq[ColumnFilter]] = {
    conf.getOrElse[Seq[Seq[String]]](key, Nil).map(_.map(parseFilter))
  }

  // label, operator, quoted value. Operator alternatives ordered so that 2-char operators win.
  private val FilterRegex = "^\\s*([a-zA-Z_][a-zA-Z0-9_]*)\\s*(=~|!~|!=|=)\\s*(\".*\"|'.*')\\s*$".r

  /**
   * Parses a single PromQL label matcher such as `_ns_=~"app-.*"`. Supports `=`, `!=`, `=~`, `!~`,
   * single or double quoted values, and the same escape codes as the PromQL parser.
   * Kept in core (instead of using filodb.prometheus.parse.Parser) so the raw ingesting shard can use it.
   */
  def parseFilter(str: String): ColumnFilter = str match {
    case FilterRegex(label, op, quoted) =>
      require(quoted.charAt(0) == quoted.charAt(quoted.length - 1), s"Mismatched quotes in filter: $str")
      val value = dequote(quoted)
      val filter = op match {
        case "="  => Filter.Equals(value)
        case "!=" => Filter.NotEquals(value)
        case "=~" => Filter.EqualsRegex(value)
        case "!~" => Filter.NotEqualsRegex(value)
      }
      ColumnFilter(label, filter)
    case _ =>
      throw new IllegalArgumentException(
        s"Invalid downsample filter '$str'; expected a PromQL label matcher such as _ns_=~'app-.*'")
  }

  /**
   * Strip quotes and process escape codes. Mirrors filodb.prometheus.parse.ParserUtil.dequote.
   */
  private def dequote(str: String): String = {
    val bob = new StringBuilder()
    var offset = 1
    while (offset < str.length() - 1) {
      var c = str.charAt(offset); offset += 1
      if (c == '\\') {
        require(offset < str.length() - 1, s"Dangling escape in filter value: $str")
        val next = str.charAt(offset); offset += 1
        c = next match {
          case '\\' | '\'' | '"' | '.' => next
          case 'f' => '\f'
          case 'n' => '\n'
          case 'r' => '\r'
          case 't' => '\t'
          case _ => throw new IllegalArgumentException("illegal string escape: " + next)
        }
      } else if (c == str.charAt(0)) {
        throw new IllegalArgumentException(s"Unescaped quote in filter value: $str")
      }
      bob.append(c)
    }
    bob.toString()
  }
}
