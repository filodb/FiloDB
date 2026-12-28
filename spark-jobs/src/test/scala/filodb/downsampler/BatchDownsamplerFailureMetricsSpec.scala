package filodb.downsampler

import java.io.File

import com.typesafe.config.ConfigFactory
import kamon.Kamon
import kamon.tag.TagSet
import org.apache.spark.util.LongAccumulator
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import filodb.core.binaryrecord2.RecordBuilder
import filodb.core.memstore.PagedReadablePartition
import filodb.core.metadata.Schemas
import filodb.core.store.RawPartData
import filodb.downsampler.chunk.{BatchDownsampler, DownsamplerSettings, PartitionRunStats}
import filodb.memory.NativeMemoryManager
import filodb.memory.format.UnsafeUtils
import filodb.memory.format.ZeroCopyUTF8String._

/**
  * A downsampler run ends as SUCCEEDED even if individual partitions fail, so the only signal that data is
  * missing from the downsample dataset is the failure metric. These tests make sure that signal exists and
  * is useful: it must be registered for healthy jobs, must name the schema that is failing, and the failures
  * must be visible to the driver. They do not need Cassandra.
  */
class BatchDownsamplerFailureMetricsSpec extends AnyFunSpec with Matchers {

  // use the chunks persistor code path of BatchDownsampler, which does not write to Cassandra
  private val conf = ConfigFactory.parseString("filodb.downsampler.use-chunks-persistor = true")
    .withFallback(ConfigFactory.parseFile(new File("conf/timeseries-filodb-server.conf")))
    .resolve()
  private val settings = new DownsamplerSettings(conf)
  private val schemas = Schemas.fromConfig(settings.filodbConfig).get

  private val failedCounterName = "num-partitions-failed"

  // the schema of the incident: defined in filodb schemas, but not listed in raw-schema-names of the dataset
  private val missingFromRawSchemaNames = schemas.schemas("preagg-delta-histogram-v2")

  // Kamon does not expose the value of a counter publicly (Instrument.Snapshotting is private[kamon])
  private def failedCount(attributes: Map[String, String]): Long = {
    val counter = Kamon.counter(failedCounterName).withTags(TagSet.from(attributes))
    val snapshot = counter.getClass.getMethods.find { m =>
      m.getName == "snapshot" && m.getParameterCount == 1 && m.getParameterTypes.head == classOf[Boolean]
    }.get
    snapshot.setAccessible(true)
    snapshot.invoke(counter, java.lang.Boolean.FALSE).asInstanceOf[java.lang.Long].longValue
  }

  private def registeredMetricNames: Set[String] =
    Kamon.status().metricRegistry().metrics.map(_.name).toSet

  describe("BatchDownsampler failure metrics") {

    it("should test the incident schema is really not downsampled by the test dataset config") {
      settings.rawSchemaNames should not contain missingFromRawSchemaNames.name
    }

    it("should name the raw schema and the exception class on failure attributes") {
      val e = new debox.KeyNotFoundException(missingFromRawSchemaNames.schemaHash.toString)
      val attrs = BatchDownsampler.failureAttributes(missingFromRawSchemaNames, e)
      attrs shouldEqual Map("schema" -> "preagg-delta-histogram-v2",
                            "schemaHash" -> missingFromRawSchemaNames.schemaHash.toString,
                            "exception" -> "debox.KeyNotFoundException")
      // another schema must be distinguishable, otherwise the alert can not tell which schema is failing
      BatchDownsampler.failureAttributes(Schemas.gauge, e) should not equal attrs
    }

    it("should register all partition counters before any partition is processed") {
      val bd = new BatchDownsampler(settings, 123, 456)
      bd.registerPartitionCounters()
      registeredMetricNames should contain allOf (failedCounterName, "num-partitions-skipped",
        "num-partitions-blocked", "num-partitions-no-downsample-schema")
      // registering must not report any failure
      failedCount(Map.empty) shouldEqual 0L
    }

    it("should count a partition of a schema missing from raw-schema-names as failed, tagged by schema") {
      val runStats = PartitionRunStats(new LongAccumulator, new LongAccumulator)
      val bd = new BatchDownsampler(settings, 123, 456, Some(runStats))

      // partition key must be in native memory, RecordBuilder returns an address into the given memory factory
      val nativeMem = new NativeMemoryManager(10 * 1024 * 1024)
      val part = try {
        val builder = new RecordBuilder(nativeMem)
        val pk = builder.partKeyFromObjects(missingFromRawSchemaNames, "my_hist",
          Map("_ws_".utf8 -> "my_ws".utf8, "_ns_".utf8 -> "my_ns".utf8))
        val pkBytes = missingFromRawSchemaNames.partKeySchema.asByteArray(UnsafeUtils.ZeroPointer, pk)
        new PagedReadablePartition(missingFromRawSchemaNames, 0, 0, RawPartData(pkBytes, Seq.empty), 1)
      } finally {
        nativeMem.shutdown()
      }

      val attrs = Map("schema" -> "preagg-delta-histogram-v2",
                      "schemaHash" -> missingFromRawSchemaNames.schemaHash.toString,
                      "exception" -> "debox.KeyNotFoundException")
      val before = failedCount(attrs)

      // a failing partition does not fail the batch, this is what makes the failure silent
      bd.downsampleBatch(Seq(part))

      failedCount(attrs) shouldEqual before + 1
      runStats.encountered.value shouldEqual 1L
      runStats.failed.value shouldEqual 1L
    }
  }
}
