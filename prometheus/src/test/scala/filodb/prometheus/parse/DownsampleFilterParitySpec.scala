package filodb.prometheus.parse

import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import filodb.core.downsample.DownsampleFilter
import filodb.core.query.Filter

/**
 * DownsampleFilter has its own minimal label-matcher parser in core (core cannot depend on prometheus).
 * Ensure it produces the same ColumnFilters as the PromQL parser.
 */
class DownsampleFilterParitySpec extends AnyFunSpec with Matchers {

  private def normalize(f: Filter): (String, String) = (f.operatorString, f.valuesStrings.head.toString)

  it("should parse label matchers identically to the PromQL parser") {
    val filters = Seq(
      """_ws_="ws1"""",
      """_ns_!="ns1"""",
      """_ns_=~"app-.*"""",
      """_metric_!~".*_bucket"""",
      """le=~"0\\.0.*"""",
      """l="a\"b"""",
      """l='single'""",
      """l=~"a|b|c"""",
      """l="tab\there"""",
      """l="dot\.dot"""",
      """l="""""
    )
    filters.foreach { s =>
      withClue(s) {
        val expected = Parser.parseColumnFilter(s)
        val actual = DownsampleFilter.parseFilter(s)
        actual.column shouldEqual expected.column
        normalize(actual.filter) shouldEqual normalize(expected.filter)
      }
    }
  }
}
