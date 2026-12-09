package filodb.coordinator

import scala.concurrent.duration._

import com.typesafe.config.ConfigFactory

import filodb.core.DatasetRef

class FiloDBSettingsSpec extends RunnableSpec {
  "FiloDBSettings" must {
    "have default expected settings from provided config" in {
      val settings = new FilodbSettings(AkkaSpec.settings.allConfig)
      !settings.config.isEmpty should be (true)
      !settings.allConfig.isEmpty should be (true)

      import settings._
      SeedNodes.size should be (1)
      InitializationTimeout should be(60.seconds)
      StorageStrategy should be (StoreStrategy.TimeSeriesNullSink)
    }
    "have default settings" in {
      val settings = new FilodbSettings(ConfigFactory.parseString(
        """filodb.seed-nodes = "filodb.cassandra.CassandraStoreFactory""""))

      import settings._
      SeedNodes.size should be (1)
      StorageStrategy should be (StoreStrategy.TimeSeriesNullSink)
    }
    "resolve ingestion-lag health from the node switch and the allowed datasets" in {
      val prom = DatasetRef("prometheus")
      val other = DatasetRef("other")

      // disabled by default
      val defaults = new FilodbSettings()
      defaults.ingestionLagHealthEnabled shouldEqual false
      defaults.ingestionLagUnhealthyThreshold shouldEqual 1.minute
      defaults.ingestionLagHealthDatasets shouldEqual Set.empty[String]
      defaults.ingestionLagUnhealthyThresholdFor(prom) shouldEqual None

      // datasets listed, but node switch off
      val switchOff = new FilodbSettings(ConfigFactory.parseString(
        """filodb.cluster-discovery.ingestion-lag-health-datasets = ["prometheus"]"""))
      switchOff.ingestionLagUnhealthyThresholdFor(prom) shouldEqual None

      // node switch on, but no datasets listed
      val noDatasets = new FilodbSettings(ConfigFactory.parseString(
        """filodb.cluster-discovery.ingestion-lag-health-enabled = true"""))
      noDatasets.ingestionLagUnhealthyThresholdFor(prom) shouldEqual None

      val enabled = new FilodbSettings(ConfigFactory.parseString(
        """filodb.cluster-discovery.ingestion-lag-health-enabled = true
          |filodb.cluster-discovery.ingestion-lag-unhealthy-threshold = 2 minutes
          |filodb.cluster-discovery.ingestion-lag-health-datasets = ["prometheus"]""".stripMargin))
      enabled.ingestionLagUnhealthyThresholdFor(prom) shouldEqual Some(2.minutes)
      enabled.ingestionLagUnhealthyThresholdFor(other) shouldEqual None
    }
  }
}
