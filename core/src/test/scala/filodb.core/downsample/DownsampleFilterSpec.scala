package filodb.core.downsample

import com.typesafe.config.ConfigFactory
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import filodb.core.binaryrecord2.{RecordBuilder, SelectedLabels}
import filodb.core.metadata.Schemas
import filodb.core.query.{ColumnFilter, Filter}
import filodb.memory.MemFactory
import filodb.memory.format.ZeroCopyUTF8String._

class DownsampleFilterSpec extends AnyFunSpec with Matchers {

  private def fromConf(s: String) = DownsampleFilter.fromConfig(ConfigFactory.parseString(s))

  private val series = Map("_ws_" -> "ws1", "_ns_" -> "app-foo", "_metric_" -> "http_requests_total")

  describe("parseFilter") {
    it("should parse all four operators") {
      DownsampleFilter.parseFilter("""_ws_="ws1"""") shouldEqual ColumnFilter("_ws_", Filter.Equals("ws1"))
      DownsampleFilter.parseFilter("""_ws_!="ws1"""") shouldEqual ColumnFilter("_ws_", Filter.NotEquals("ws1"))
      DownsampleFilter.parseFilter("""_ns_=~"app-.*"""").filter.asInstanceOf[Filter.EqualsRegex].value shouldEqual
        "app-.*"
      DownsampleFilter.parseFilter("""_ns_!~"app-.*"""").filter.asInstanceOf[Filter.NotEqualsRegex].value shouldEqual
        "app-.*"
    }

    it("should tolerate whitespace and single quotes, and process escapes") {
      DownsampleFilter.parseFilter("""  _ws_ =~ 'a|b'  """).column shouldEqual "_ws_"
      DownsampleFilter.parseFilter("""l="a\"b"""") shouldEqual ColumnFilter("l", Filter.Equals("a\"b"))
      DownsampleFilter.parseFilter("""l="a\\b"""") shouldEqual ColumnFilter("l", Filter.Equals("a\\b"))
      DownsampleFilter.parseFilter("""l="a\tb"""") shouldEqual ColumnFilter("l", Filter.Equals("a\tb"))
    }

    it("should reject malformed filters") {
      Seq("""_ws_""", """_ws_=ws1""", """_ws_=="ws1"""", """1abc="x"""", """l="x'""", """l="a"b"""",
          """l="a\qb"""", """l=~"x"""" + "junk")
        .foreach { bad =>
          withClue(bad) { an[IllegalArgumentException] should be thrownBy DownsampleFilter.parseFilter(bad) }
        }
    }
  }

  describe("isEligible") {
    it("should allow everything when no filters are configured") {
      val f = fromConf("")
      f.isNoOp shouldEqual true
      f.isEligible(series) shouldEqual true
      fromConf("allow-filters = [], block-filters = [], allow-filter-groups = [], block-filter-groups = []")
        .isNoOp shouldEqual true
    }

    it("should require a match on some allow group, ANDing within a group") {
      val f = fromConf("""allow-filter-groups = [ ["_ws_=\"ws1\"", "_ns_=~\"app-.*\""], ["_ws_=\"ws2\""] ]""")
      f.isEligible(series) shouldEqual true
      f.isEligible(series + ("_ns_" -> "other")) shouldEqual false
      f.isEligible(Map("_ws_" -> "ws2", "_ns_" -> "other")) shouldEqual true
      f.isEligible(Map("_ws_" -> "ws3")) shouldEqual false
    }

    it("should anchor regexes on the full value") {
      val f = fromConf("""allow-filter-groups = [ ["_ns_=~\"app\""] ]""")
      f.isEligible(series) shouldEqual false
      f.isEligible(series + ("_ns_" -> "app")) shouldEqual true
    }

    it("should exclude series matching a block group, even when allowed") {
      val f = fromConf(
        """allow-filter-groups = [ ["_ws_=\"ws1\""] ]
          |block-filter-groups = [ ["_metric_=~\".*_total\"", "_ns_!~\"keep-.*\""] ]""".stripMargin)
      f.isEligible(series) shouldEqual false
      f.isEligible(series + ("_ns_" -> "keep-me")) shouldEqual true
      f.isEligible(series + ("_metric_" -> "gauge")) shouldEqual true
    }

    it("should treat missing labels as empty values (PromQL semantics)") {
      fromConf("""allow-filter-groups = [ ["missing!=\"x\""] ]""").isEligible(series) shouldEqual true
      fromConf("""allow-filter-groups = [ ["missing=~\".*\""] ]""").isEligible(series) shouldEqual true
      fromConf("""allow-filter-groups = [ ["missing=~\".+\""] ]""").isEligible(series) shouldEqual false
      fromConf("""allow-filter-groups = [ ["missing=\"\""] ]""").isEligible(series) shouldEqual true
      fromConf("""block-filter-groups = [ ["missing!~\"x.*\""] ]""").isEligible(series) shouldEqual false
    }

    it("should keep legacy equality map semantics and combine them with filter groups") {
      val legacy = fromConf(
        """allow-filters = [ { _ws_ = "ws1", _ns_ = "app-foo" }, { _ws_ = "ws2" } ]
          |block-filters = [ { _metric_ = "http_requests_total" } ]""".stripMargin)
      legacy.isEligible(series) shouldEqual false
      legacy.isEligible(series + ("_metric_" -> "x")) shouldEqual true
      legacy.isEligible(Map("_ws_" -> "ws1", "_ns_" -> "app-bar")) shouldEqual false
      legacy.isEligible(Map("_ws_" -> "ws2")) shouldEqual true

      val combined = fromConf(
        """allow-filters = [ { _ws_ = "ws2" } ]
          |allow-filter-groups = [ ["_ns_=~\"app-.*\""] ]""".stripMargin)
      combined.isEligible(Map("_ws_" -> "ws2")) shouldEqual true
      combined.isEligible(series) shouldEqual true
      combined.isEligible(Map("_ws_" -> "ws3", "_ns_" -> "other")) shouldEqual false
    }

    it("should accept label pairs as well as maps") {
      val f = fromConf("""block-filter-groups = [ ["_ws_=\"ws1\""] ]""")
      f.isEligible(series.toSeq) shouldEqual false
      f.isEligible(Seq("_ws_" -> "ws2")) shouldEqual true
    }
  }

  describe("partition key evaluation") {
    val schema = Schemas.promCounter
    val pkSchema = schema.partition.binSchema

    // _ws_ and _ns_ are predefined map keys; "env" and "region" are regular map keys; _metric_ is a string column
    def partKey(metric: String, tags: Map[String, String]): (Any, Long) = {
      val builder = new RecordBuilder(MemFactory.onHeapFactory)
      val offset = builder.partKeyFromObjects(schema, metric.utf8, tags.map { case (k, v) => k.utf8 -> v.utf8 })
      (builder.allContainers.head.base, offset)
    }

    it("selectedLabelValues should read only requested labels, null for absent ones") {
      val (base, off) = partKey("http_total", Map("_ws_" -> "ws1", "_ns_" -> "app-a", "env" -> "prod"))
      val labels = new SelectedLabels(Array("env", "_metric_", "missing", "_ns_", "en"))
      val out = new Array[String](labels.size)
      pkSchema.selectedLabelValues(base, off, labels, out)
      out.toSeq shouldEqual Seq("prod", "http_total", null, "app-a", null)
    }

    it("should match the full-label evaluation for a variety of series and filters") {
      val filters = Seq(
        fromConf("""allow-filter-groups = [ ["_ws_=\"ws1\"", "_ns_=~\"app-.*\""], ["env=\"dev\""] ]"""),
        fromConf("""block-filter-groups = [ ["_metric_=~\".*_total\"", "region!=\"us\""] ]"""),
        fromConf("""allow-filters = [ { _ws_ = "ws2" } ]
                   |block-filter-groups = [ ["missing=~\".+\""], ["env!~\"prod|dev\""] ]""".stripMargin))
      val series = Seq(
        ("http_total", Map("_ws_" -> "ws1", "_ns_" -> "app-a", "env" -> "prod")),
        ("http_total", Map("_ws_" -> "ws1", "_ns_" -> "other", "env" -> "dev", "region" -> "us")),
        ("cpu", Map("_ws_" -> "ws2", "_ns_" -> "app-b", "region" -> "eu")),
        ("cpu", Map("_ws_" -> "ws2", "_ns_" -> "x", "env" -> "qa")),
        ("mem", Map("_ws_" -> "ws3", "_ns_" -> "y")))
      for { f <- filters; (metric, tags) <- series } {
        val (base, off) = partKey(metric, tags)
        withClue(s"$metric $tags ${f.allow} ${f.block}") {
          f.isEligible(pkSchema, base, off) shouldEqual f.isEligible(pkSchema.toStringPairs(base, off))
        }
      }
      // sanity check that the cases are not trivially all-true/all-false
      val (b1, o1) = partKey(series.head._1, series.head._2)
      filters.head.isEligible(pkSchema, b1, o1) shouldEqual true
      val (b2, o2) = partKey(series(4)._1, series(4)._2)
      filters.head.isEligible(pkSchema, b2, o2) shouldEqual false
    }
  }
}
