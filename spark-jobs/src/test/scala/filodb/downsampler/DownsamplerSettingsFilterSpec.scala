package filodb.downsampler

import com.typesafe.config.ConfigFactory
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import filodb.downsampler.chunk.DownsamplerSettings

class DownsamplerSettingsFilterSpec extends AnyFunSpec with Matchers {

  it("should apply legacy equality and regex filter groups in isEligibleForDownsample") {
    val conf = ConfigFactory.parseString(
      """
        |filodb.downsampler {
        |  allow-filters = [ { _ws_ = "ws2" } ]
        |  allow-filter-groups = [ ["_ws_=\"ws1\"", "_ns_=~\"app-.*\""] ]
        |  block-filter-groups = [ ["_metric_=~\".*_debug\""] ]
        |}
        |""".stripMargin).withFallback(ConfigFactory.parseResources("filodb-defaults.conf"))
    val settings = new DownsamplerSettings(conf)

    settings.isEligibleForDownsample(Seq("_ws_" -> "ws1", "_ns_" -> "app-a", "_metric_" -> "m")) shouldEqual true
    settings.isEligibleForDownsample(Seq("_ws_" -> "ws1", "_ns_" -> "other", "_metric_" -> "m")) shouldEqual false
    settings.isEligibleForDownsample(Seq("_ws_" -> "ws2", "_ns_" -> "other", "_metric_" -> "m")) shouldEqual true
    settings.isEligibleForDownsample(Seq("_ws_" -> "ws1", "_ns_" -> "app-a", "_metric_" -> "m_debug")) shouldEqual
      false
    settings.isEligibleForDownsample(Seq("_ws_" -> "ws2", "_metric_" -> "m_debug")) shouldEqual false
  }
}
