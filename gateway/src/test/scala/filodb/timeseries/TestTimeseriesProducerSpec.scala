package filodb.timeseries

import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import filodb.core.binaryrecord2.RecordBuilder
import filodb.core.metadata.{Schema, Schemas}
import filodb.memory.MemFactory
import filodb.memory.format.vectors.HistogramWithBuckets

class TestTimeseriesProducerSpec extends AnyFunSpec with Matchers {
  private val numSeries = 5
  private val numSamples = 40
  private val numBuckets = 10

  private case class Sample(ts: Long, sum: Double, count: Double, buckets: Seq[Double],
                            min: Double, max: Double)

  // Generates the data, writes it to a RecordBuilder like ingestion does, and reads it back per series
  private def generate(schema: Schema, resetInterval: Int = 0, seed: Long = 42L): Seq[Seq[Sample]] = {
    val records = TestTimeseriesProducer.genHistogramData(100000L, numSeries, schema, numBuckets,
                    counterResetIntervalSamples = resetInterval, seed = seed).take(numSeries * numSamples)
    val builder = new RecordBuilder(MemFactory.onHeapFactory)
    records.foreach(_.addToBuilder(builder))
    val withMinMax = schema == Schemas.otelCumulativeHistogram
    // The container iterator reuses one row reader, so read each row while iterating
    val samples = builder.allContainers.flatMap { container =>
      container.iterate(schema.ingestionSchema).map { row =>
        val h = row.getHistogram(3).asInstanceOf[HistogramWithBuckets]
        Sample(row.getLong(0), row.getDouble(1), row.getDouble(2), (0 until h.numBuckets).map(h.bucketValue),
               if (withMinMax) row.getDouble(4) else Double.NaN, if (withMinMax) row.getDouble(5) else Double.NaN)
      }
    }.toList
    samples.size shouldEqual numSeries * numSamples
    // Records are generated one per series for each timestamp
    (0 until numSeries).map(s => samples.zipWithIndex.collect { case (x, i) if i % numSeries == s => x })
  }

  describe("genHistogramData for cumulative histograms") {
    Seq(Schemas.promHistogram, Schemas.otelCumulativeHistogram).foreach { schema =>
      it(s"should generate per series cumulative counters for ${schema.name}") {
        val series = generate(schema)
        series.foreach { samples =>
          samples.map(_.ts) shouldEqual (0 until numSamples).map(i => 100000L + i * 10000L)
          samples.foreach { s =>
            s.buckets.size shouldEqual numBuckets
            s.buckets.zip(s.buckets.tail).foreach { case (lower, upper) => upper should be >= lower }  // cumulative le
            s.count shouldEqual s.buckets.last   // +Inf bucket
            s.sum should be > 0.0
          }
          samples.zip(samples.tail).foreach { case (prev, cur) =>
            // counters only increase without resets, by 1 to 20 observations per sample
            (cur.count - prev.count) should (be >= 1.0 and be <= 20.0)
            cur.sum should be > prev.sum
            cur.buckets.zip(prev.buckets).foreach { case (c, p) => c should be >= p }
          }
        }
        // series have their own data
        series.map(_.last.buckets).distinct.size shouldEqual numSeries
      }
    }

    it("should track min and max of the observed values for otel-cumulative-histogram") {
      generate(Schemas.otelCumulativeHistogram).foreach { samples =>
        samples.foreach { s =>
          s.min should be > 0.0
          s.max should be >= s.min
          // the average observation lies between min and max
          (s.sum / s.count) should (be >= s.min and be <= s.max)
        }
        samples.zip(samples.tail).foreach { case (prev, cur) =>
          cur.min should be <= prev.min
          cur.max should be >= prev.max
        }
      }
    }

    it("should reset the counters of each series at the reset interval, staggered across series") {
      val resetInterval = 10
      val series = generate(Schemas.otelCumulativeHistogram, resetInterval)
      series.zipWithIndex.foreach { case (samples, s) =>
        val resetSamples = (1 until numSamples).filter(i => samples(i).count < samples(i - 1).count)
        resetSamples shouldEqual (1 until numSamples).filter(i => (i + s) % resetInterval == 0)
        resetSamples.foreach { i => samples(i).count should be <= 20.0 }
      }
    }

    it("should generate the same values for the same seed") {
      def values(seed: Long) = generate(Schemas.promHistogram, seed = seed).map(_.map(s => (s.sum, s.buckets)))
      values(7L) shouldEqual values(7L)
      values(7L) should not equal values(8L)
    }
  }
}
