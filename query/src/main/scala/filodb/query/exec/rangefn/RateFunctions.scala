package filodb.query.exec.rangefn

import spire.syntax.cfor._

import filodb.core.metadata.Schema
import filodb.core.query.{HistAvgAggTransientRow, QueryConfig, TransientHistRow, TransientRow}
import filodb.core.store.ChunkSetInfoReader
import filodb.memory.format.{ vectors => bv, BinaryVector, CounterVectorReader, MemoryReader, VectorDataReader}
import filodb.memory.format.BinaryVector.BinaryVectorPtr
import filodb.memory.format.vectors.{Base2ExpHistogramBuckets, MutableHistogram}
import filodb.query.exec.FiloQueryConfig

object RateFunctions {

  /**
   * Logic is kept consistent with Prometheus' extrapolatedRate function in order to get consistent results.
   * We can look at optimizations (if any) later.
   */
  def extrapolatedRate(startTimestamp: Long,
                       endTimestamp: Long,
                       window: Window[TransientRow],
                       isCounter: Boolean,
                       isRate: Boolean): Double =
    if (window.size < 2) {
      Double.NaN  // cannot calculate result without 2 samples
    } else {
      require(window.head.timestamp >= startTimestamp, "Possible internal error, found samples < startTimestamp")
      require(window.last.timestamp <= endTimestamp, "Possible internal error, found samples > endTimestamp")
      extrapolatedRate(startTimestamp, endTimestamp, window.size,
                       window.head.timestamp, window.head.value,
                       window.last.timestamp, window.last.value,
                       isCounter, isRate)
    }

  /**
   * Histogram version of extrapolatedRate for TransientHistRow.
   * Writes the result into `into`, reusing its storage, and returns it; or returns the shared empty histogram when
   * there is no result. The caller owns `into`, so the returned histogram is overwritten by the next call.
   */
  def extrapolatedRateH(startTimestamp: Long,
                        endTimestamp: Long,
                        window: Window[TransientHistRow],
                        isCounter: Boolean,
                        isRate: Boolean,
                        into: bv.MutableHistogram): bv.HistogramWithBuckets =
    if (window.size < 2) {
      bv.HistogramWithBuckets.empty  // cannot calculate result without 2 samples
    } else {
      require(window.head.timestamp >= startTimestamp, "Possible internal error, found samples < startTimestamp")
      require(window.last.timestamp <= endTimestamp, "Possible internal error, found samples > endTimestamp")

      val firstHist = window.head.value
      val lastHist = window.last.value

      // Check if histograms have compatible bucket schemes
      if (firstHist.buckets == lastHist.buckets && firstHist.numBuckets > 0) {
        into.reshape(firstHist.buckets)
        val rateArray = into.values
        cforRange { 0 until into.numBuckets } { b =>
          rateArray(b) = extrapolatedRate(startTimestamp, endTimestamp, window.size,
                                        window.head.timestamp, firstHist.bucketValue(b),
                                        window.last.timestamp, lastHist.bucketValue(b),
                                        isCounter, isRate)
        }
        into
      } else {
        // Return empty histogram for incompatible bucket schemes
        bv.HistogramWithBuckets.empty
      }
    }

  /**
   * Calculates rate/delta/increase based on window information and between sample1 and sample2
   * @param numSamples the number of samples inclusive of start and end
   */
  //scalastyle:off parameter.number
  def extrapolatedRate(windowStart: Long,
                       windowEnd: Long,
                       numSamples: Int,
                       sample1Time: Long, sample1Value: Double,
                       sample2Time: Long, sample2Value: Double,
                       isCounter: Boolean,
                       isRate: Boolean): Double = {
    var durationToStart = (sample1Time - windowStart).toDouble / 1000
    var durationToEnd = (windowEnd - sample2Time).toDouble / 1000
    val sampledInterval = (sample2Time - sample1Time).toDouble / 1000
    val averageDurationBetweenSamples = sampledInterval / (numSamples.toDouble - 1)
    val delta = sample2Value - sample1Value

    // If the first/last samples are close to the boundaries of the range, extrapolate all the way to the boundary.
    // "Close" means within 110% of the average sample spacing. Otherwise assume the series starts/ends within the
    // range and only extrapolate by half the average sample spacing.
    val extrapolationThreshold = averageDurationBetweenSamples * 1.1
    if (durationToStart >= extrapolationThreshold) durationToStart = averageDurationBetweenSamples / 2
    if (durationToEnd >= extrapolationThreshold) durationToEnd = averageDurationBetweenSamples / 2

    // Counters cannot be negative. If we have any slope at all (i.e. the value went up), we can extrapolate the
    // zero point of the counter. If the duration to the zero point is shorter than durationToStart, we take the
    // zero point as the start of the series, thereby avoiding extrapolation to negative counter values.
    // This must be applied AFTER the threshold check above so it only ever shortens the extrapolation; applying
    // it before can lengthen it and make lower histogram buckets exceed higher ones (Prometheus #13725, v2.51).
    if (isCounter && delta > 0 && sample1Value >= 0) {
      val durationToZero = sampledInterval * (sample1Value / delta)
      if (durationToZero < durationToStart) {
        durationToStart = durationToZero
      }
    }

    val scaledDelta = delta * ((sampledInterval + durationToStart + durationToEnd) / sampledInterval)
    // for rate, we need rate as a per-second value
    val result = if (isRate) (scaledDelta / (windowEnd - windowStart) * 1000) else scaledDelta
    result
  }
}
//scalastyle:on parameter.number

object IncreaseFunction extends RangeFunction[TransientRow] {

  override def needsCounterCorrection: Boolean = true
  def addedToWindow(row: TransientRow, window: Window[TransientRow]): Unit = {}
  def removedFromWindow(row: TransientRow, window: Window[TransientRow]): Unit = {}

  def apply(startTimestamp: Long,
            endTimestamp: Long,
            window: Window[TransientRow],
            sampleToEmit: TransientRow,
            queryConfig: QueryConfig): Unit = {
    val result = RateFunctions.extrapolatedRate(startTimestamp,
      endTimestamp, window, true, false)
    sampleToEmit.setValues(endTimestamp, result) // TODO need to use a NA instead of NaN
  }
}

object RateFunction extends RangeFunction[TransientRow] {

  override def needsCounterCorrection: Boolean = true
  def addedToWindow(row: TransientRow, window: Window[TransientRow]): Unit = {}
  def removedFromWindow(row: TransientRow, window: Window[TransientRow]): Unit = {}

  def apply(startTimestamp: Long,
            endTimestamp: Long,
            window: Window[TransientRow],
            sampleToEmit: TransientRow,
            queryConfig: QueryConfig): Unit = {
    val result = RateFunctions.extrapolatedRate(startTimestamp,
      endTimestamp, window, true, true)
    sampleToEmit.setValues(endTimestamp, result) // TODO need to use a NA instead of NaN
  }
}

class RateFunctionH extends RangeFunction[TransientHistRow] {
  // Reused across windows: the emitted histogram is valid until the iterator advances
  private val rateHist = bv.MutableHistogram.reusable()

  override def needsCounterCorrection: Boolean = true
  def addedToWindow(row: TransientHistRow, window: Window[TransientHistRow]): Unit = {}
  def removedFromWindow(row: TransientHistRow, window: Window[TransientHistRow]): Unit = {}

  def apply(startTimestamp: Long,
            endTimestamp: Long,
            window: Window[TransientHistRow],
            sampleToEmit: TransientHistRow,
            queryConfig: QueryConfig): Unit = {
    val result = RateFunctions.extrapolatedRateH(startTimestamp,
      endTimestamp, window, true, true, rateHist)
    sampleToEmit.setValues(endTimestamp, result) // TODO need to use a NA instead of NaN
  }
}

object DeltaFunction extends RangeFunction[TransientRow] {

  def addedToWindow(row: TransientRow, window: Window[TransientRow]): Unit = {}
  def removedFromWindow(row: TransientRow, window: Window[TransientRow]): Unit = {}

  def apply(startTimestamp: Long,
            endTimestamp: Long,
            window: Window[TransientRow],
            sampleToEmit: TransientRow,
            queryConfig: QueryConfig): Unit = {
    val result = RateFunctions.extrapolatedRate(startTimestamp,
      endTimestamp, window, false, false)
    sampleToEmit.setValues(endTimestamp, result)
  }
}

class RateOverDeltaFunction extends RangeFunction[TransientRow] {
  private val sumOverTime = new SumOverTimeFunction
  override def addedToWindow(row: TransientRow, window: Window[TransientRow]): Unit =
    sumOverTime.addedToWindow(row, window)

  override def removedFromWindow(row: TransientRow, window: Window[TransientRow]): Unit =
    sumOverTime.removedFromWindow(row, window)

  override def apply(startTimestamp: Long, endTimestamp: Long, window: Window[TransientRow],
                     sampleToEmit: TransientRow,
                     queryConfig: QueryConfig): Unit = {
    sampleToEmit.setValues(endTimestamp, sumOverTime.sum / (endTimestamp - startTimestamp) * 1000 )
  }
}

class RateOverDeltaFunctionH extends RangeFunction[TransientHistRow] {
  private val sumOverTime = new SumOverTimeFunctionH
  // Reused across windows: the emitted histogram is valid until the iterator advances
  private val rateHist = bv.MutableHistogram.reusable()
  override def addedToWindow(row: TransientHistRow, window: Window[TransientHistRow]): Unit =
    sumOverTime.addedToWindow(row, window)

  override def removedFromWindow(row: TransientHistRow, window: Window[TransientHistRow]): Unit =
    sumOverTime.removedFromWindow(row, window)

  override def apply(startTimestamp: Long, endTimestamp: Long, window: Window[TransientHistRow],
                     sampleToEmit: TransientHistRow,
                     queryConfig: QueryConfig): Unit = {
    val rateHist: MutableHistogram = computeRateHistogram(startTimestamp, endTimestamp)
    // divide each value of the histogram bucket by time
    sampleToEmit.setValues(endTimestamp, rateHist)
  }

  /**
   * Returns this function's reusable rate histogram, overwritten by the next call.
   */
  def computeRateHistogram(startTimestamp: BinaryVectorPtr, endTimestamp: BinaryVectorPtr): MutableHistogram = {
    val mh = sumOverTime.sum
    val timeDelta = (endTimestamp - startTimestamp) / 1000.0
    rateHist.reshape(mh.buckets)
    val values = rateHist.values
    cforRange { 0 until rateHist.numBuckets } { b =>
      values(b) = mh.values(b) / timeDelta
    }
    rateHist
  }
}

/**
 * A base class for chunked calculation of rate and other things that depend on
 * counter correction.
 * The algorithm is pretty simple: for each time window, for each chunk, we compare
 * the timestamps and update the lowest and highest so that we end up with the earliest
 * and latest first and last samples.  Basically we continually expand the window until
 * we have the biggest one.  Counter correction is done by passing the correction
 * to methods to extract the corrected value that include passed in correction factor.
 * It is O(nWindows * nChunks) which is usually << O(nSamples).
 */
abstract class ChunkedRateFunctionBase extends CounterChunkedRangeFunction[TransientRow] {
  var numSamples = 0
  var lowestTime = Long.MaxValue
  var lowestValue = Double.NaN
  var highestTime = 0L
  var highestValue = Double.NaN

  def isCounter: Boolean
  def isRate: Boolean

  override def reset(): Unit = {
    numSamples = 0
    lowestTime = Long.MaxValue
    lowestValue = Double.NaN
    highestTime = 0L
    highestValue = Double.NaN
    super.reset()
  }

  def addTimeChunks(acc: MemoryReader, vector: BinaryVectorPtr, reader: CounterVectorReader,
                    startRowNum: Int, endRowNum: Int,
                    startTime: Long, endTime: Long): Unit = {
    val dblReader = reader.asDoubleReader
    // if the chunk is a single row NaN value, then return. Prometheus end of time series marker.
    // This is to make sure we don't set highestValue to zero. avoids negative rate/increase values.
    if (startRowNum == 0 && endRowNum == 0 && dblReader.apply(acc, vector, startRowNum).isNaN)
      return
    if (startTime < lowestTime || endTime > highestTime) {
      numSamples += endRowNum - startRowNum + 1
      if (startTime < lowestTime) {
        lowestTime = startTime
        lowestValue = dblReader.correctedValue(acc, vector, startRowNum, correctionMeta)
      }
      if (endTime > highestTime) {
        highestTime = endTime
        highestValue = dblReader.correctedValue(acc, vector, endRowNum, correctionMeta)
      }
    }
  }

  override def apply(schema: Schema, windowStart: Long, windowEnd: Long, sampleToEmit: TransientRow): Unit = {
    if (highestTime > lowestTime) {
      // NOTE: It seems in order to match previous code, we have to adjust the windowStart by -1 so it's "inclusive"
      val curWindowStart = if (FiloQueryConfig.isInclusiveRange)
                             windowStart
                           else
                             windowStart - 1
      val result = RateFunctions.extrapolatedRate(
                    curWindowStart, windowEnd, numSamples,
                     lowestTime, lowestValue,
                     highestTime, highestValue,
                     isCounter, isRate)
      sampleToEmit.setValues(windowEnd, result)
    } else {
      sampleToEmit.setValues(windowEnd, Double.NaN)
    }
  }

  def apply(endTimestamp: Long, sampleToEmit: TransientRow): Unit = ???
}

class ChunkedRateFunction extends ChunkedRateFunctionBase {
  def isCounter: Boolean = true
  def isRate: Boolean    = true
}

class ChunkedIncreaseFunction extends ChunkedRateFunctionBase {
  def isCounter: Boolean = true
  def isRate: Boolean    = false
}

class ChunkedDeltaFunction extends ChunkedRateFunctionBase {
  def isCounter: Boolean = false
  def isRate: Boolean    = false

  // We have to override addTimeChunks as delta function does not care about corrections
  override def addTimeChunks(acc: MemoryReader, vector: BinaryVectorPtr, reader: CounterVectorReader,
                             startRowNum: Int, endRowNum: Int,
                             startTime: Long, endTime: Long): Unit = {
    val dblReader = reader.asDoubleReader
    if (startTime < lowestTime || endTime > highestTime) {
      numSamples += endRowNum - startRowNum + 1
      if (startTime < lowestTime) {
        lowestTime = startTime
        lowestValue = dblReader(acc, vector, startRowNum)
      }
      if (endTime > highestTime) {
        highestTime = endTime
        highestValue = dblReader(acc, vector, endRowNum)
      }
    }
  }
}

/**
 * A base class for chunked calculation of rate etc for increasing/counter-like histograms.
 * Note that the rate of two histograms is itself a histogram.
 * Similar algorithm to ChunkedRateFunctionBase.
 * It is O(nWindows * nChunks) which is usually << O(nSamples).
 */
abstract class HistogramRateFunctionBase extends CounterChunkedRangeFunction[TransientHistRow] {
  private var numSamples = 0
  private var lowestTime = Long.MaxValue
  private var highestTime = 0L
  // Storage owned by this function and reused across windows, so computing a window doesn't allocate in steady state.
  // They must be separate buffers since both are read in apply(). They are not cleared by reset(): they only hold
  // this window's values once highestTime > lowestTime, since the first addTimeChunks of a window sets both.
  private val lowestValue = bv.LongHistogram.reusable()
  private val highestValue = bv.LongHistogram.reusable()
  // The emitted rate histogram is overwritten by the next window: consumers must use or copy it before advancing
  // the iterator, which they already must do for the reused sampleToEmit row.
  private val rateHist = bv.MutableHistogram.reusable()

  def isCounter: Boolean
  def isRate: Boolean

  override def reset(): Unit = {
    numSamples = 0
    lowestTime = Long.MaxValue
    highestTime = 0L
    super.reset()
  }

  def addTimeChunks(acc: MemoryReader, vector: BinaryVectorPtr, reader: CounterVectorReader,
                    startRowNum: Int, endRowNum: Int,
                    startTime: Long, endTime: Long): Unit = reader match {
    case histReader: bv.CounterHistogramReader =>
      if (startTime < lowestTime || endTime > highestTime) {
        numSamples += endRowNum - startRowNum + 1
        if (startTime < lowestTime) {
          lowestTime = startTime
          histReader.correctedValueInto(startRowNum, correctionMeta, lowestValue)
        }
        if (endTime > highestTime) {
          highestTime = endTime
          histReader.correctedValueInto(endRowNum, correctionMeta, highestValue)
        }
      }
    case other: CounterVectorReader =>
  }

  override def apply(schema: Schema, windowStart: Long, windowEnd: Long, sampleToEmit: TransientHistRow): Unit = {
    if (highestTime > lowestTime) {
      // NOTE: It seems in order to match previous code, we have to adjust the windowStart by -1 so it's "inclusive"
      // TODO: handle case where schemas are different and we need to interpolate schemas
      if (highestValue.buckets == lowestValue.buckets) {
        rateHist.reshape(lowestValue.buckets)
        val rateArray = rateHist.values

        val curWindowStart = if (FiloQueryConfig.isInclusiveRange)
                                windowStart
                             else
                                windowStart - 1

        cforRange { 0 until rateHist.numBuckets } { b =>
          rateArray(b) = RateFunctions.extrapolatedRate(
                          curWindowStart, windowEnd, numSamples,
                           lowestTime, lowestValue.bucketValue(b),
                           highestTime, highestValue.bucketValue(b),
                           isCounter, isRate)
        }
        sampleToEmit.setValues(windowEnd, rateHist)
      } else if (highestValue.buckets.isInstanceOf[Base2ExpHistogramBuckets] &&
                 lowestValue.buckets.isInstanceOf[Base2ExpHistogramBuckets]) {
        // Assume highestValue.buckets.scale <= lowestValue.buckets.scale since client always
        // reduces scale over time. This is confirmed in java otel sdk.
        val hvb = highestValue.buckets.asInstanceOf[Base2ExpHistogramBuckets]
        val lvb = lowestValue.buckets.asInstanceOf[Base2ExpHistogramBuckets]
        if (hvb.canAccommodate(lvb)) {
          // TODO then handle rate calculation for different bucket scheme (due to difference in scale or buckets)
          // Cumulative exponential histograms are not supported yet
          ???
        } else {
          sampleToEmit.setValues(windowEnd, bv.HistogramWithBuckets.empty)
        }
      } else {
        sampleToEmit.setValues(windowEnd, bv.HistogramWithBuckets.empty)
      }
    } else {
      sampleToEmit.setValues(windowEnd, bv.HistogramWithBuckets.empty)
    }
  }

  def apply(endTimestamp: Long, sampleToEmit: TransientHistRow): Unit = ???
}

class HistRateFunction extends HistogramRateFunctionBase {
  def isCounter: Boolean = true
  def isRate: Boolean    = true
}

class HistIncreaseFunction extends HistogramRateFunctionBase {
  def isCounter: Boolean = true
  def isRate: Boolean    = false
}

/**
 * Rate over Delta aggregation temporality metrics.
 * It essentially translates to = sum_over_time / window_length_in_seconds
 */
class RateOverDeltaChunkedFunctionD extends ChunkedDoubleRangeFunction {

  private val sumFunc = new SumOverTimeChunkedFunctionD
  override final def reset(): Unit = {sumFunc.reset() }

  final def addTimeDoubleChunksWithTimestamp(tsVectorAcc: MemoryReader,
                                             tsVector: BinaryVectorPtr,
                                             tsReader: bv.LongVectorDataReader,
                                             doubleVectAcc: MemoryReader,
                                             doubleVect: BinaryVector.BinaryVectorPtr,
                                             doubleReader: bv.DoubleVectorDataReader,
                                             startRowNum: Int,
                                             endRowNum: Int): Unit =
    sumFunc.addTimeDoubleChunksWithTimestamp(tsVectorAcc, tsVector, tsReader,
      doubleVectAcc, doubleVect, doubleReader, startRowNum, endRowNum)

  override def apply(schema: Schema, windowStart: Long, windowEnd: Long, sampleToEmit: TransientRow): Unit = {
    val curWindowStart = if (FiloQueryConfig.isInclusiveRange)
                            windowStart
                         else
                            windowStart - 1
    sampleToEmit.setValues(windowEnd, sumFunc.sum / (windowEnd - (curWindowStart)) * 1000)
  }

  override def apply(endTimestamp: Long, sampleToEmit: TransientRow): Unit = ???
}
/**
 * Composite range function to calculate rate/increase for two columns that are delta counters.
 * Typically, it is activated when the "histogram_avg" function is invoked to be able to
 * calculate the rate for both sum and count columns simultaneously.
 * @param sumFunc The range function to be used for the sum column
 * @param countFunc The range function to be used for the count column
 */
class ChunkedSumCountDeltaRangeFunctionDD(sumColId: Int, countColId: Int,
                                          sumFunc: ChunkedDoubleRangeFunction,
                                          countFunc: ChunkedDoubleRangeFunction)
                          extends ChunkedRangeFunction[HistAvgAggTransientRow] {
  private val tr = new TransientRow()

  override final def reset(): Unit = {
    sumFunc.reset()
    countFunc.reset()
  }

  override def apply(schema: Schema, windowStart: Long, windowEnd: Long, sampleToEmit: HistAvgAggTransientRow): Unit = {
    // Since the underlying ChunkedDoubleRangeFunction objects support only two columns using TransientRow,
    // we use a temporary TransientRow ("tr" in this case) instance to get the result and put it back into sampleToEmit.
    // We can optimize this by having ChunkedDoubleRangeFunction accept a column number to set.
    // But this work is deferred for later
    sampleToEmit.setLong(0, windowEnd)
    sumFunc.apply(schema, windowStart, windowEnd, tr)
    sampleToEmit.setDouble(1, tr.getDouble(1))
    countFunc.apply(schema, windowStart, windowEnd, tr)
    sampleToEmit.setDouble(2, tr.getDouble(1))
  }

  override def apply(endTimestamp: Long, sampleToEmit: HistAvgAggTransientRow): Unit = ???

  // scalastyle:off parameter.number
  def addChunks(schema: Schema, tsVectorAcc: MemoryReader, tsVector: BinaryVectorPtr, tsReader: bv.LongVectorDataReader,
                valueVectorAcc: MemoryReader, valueVector: BinaryVectorPtr, valueReader: VectorDataReader,
                startTime: Long, endTime: Long, info: ChunkSetInfoReader, queryConfig: QueryConfig): Unit = {
    // Do BinarySearch for start/end pos only once for all columns == WIN!
    val startRowNum = tsReader.binarySearch(tsVectorAcc, tsVector, startTime) & 0x7fffffff
    val endRowNum = Math.min(tsReader.ceilingIndex(tsVectorAcc, tsVector, endTime), info.numRows - 1)

    // At least one sample is present
    if (startRowNum <= endRowNum) {

      // Get valueVector/reader for max column
      val sumVectAcc = info.vectorAccessor(sumColId)
      val sumVectPtr = info.vectorAddress(sumColId)
      sumFunc.addTimeDoubleChunksWithTimestamp(tsVectorAcc, tsVector, tsReader, sumVectAcc,
        sumVectPtr, bv.DoubleVector(sumVectAcc, sumVectPtr), startRowNum, endRowNum)

      // Get valueVector/reader for min column
      val countVectAcc = info.vectorAccessor(countColId)
      val countVectPtr = info.vectorAddress(countColId)
      countFunc.addTimeDoubleChunksWithTimestamp(tsVectorAcc, tsVector, tsReader, countVectAcc,
        countVectPtr, bv.DoubleVector(countVectAcc, countVectPtr), startRowNum, endRowNum)
    }
  }
}

class RateOverDeltaChunkedFunctionL extends ChunkedLongRangeFunction {
  private val sumFunc = new SumOverTimeChunkedFunctionL

  override final def reset(): Unit = sumFunc.reset()

  final def addTimeLongChunksWithTimestamp(tsVectorAcc: MemoryReader,
                                           tsVector: BinaryVectorPtr,
                                           tsReader: bv.LongVectorDataReader,
                                           longVectAcc: MemoryReader,
                                           longVect: BinaryVector.BinaryVectorPtr,
                                           longReader: bv.LongVectorDataReader,
                                           startRowNum: Int,
                                           endRowNum: Int): Unit =
    sumFunc.addTimeLongChunksWithTimestamp(tsVectorAcc, tsVector, tsReader,
      longVectAcc, longVect, longReader, startRowNum, endRowNum)

  override def apply(schema: Schema, windowStart: Long, windowEnd: Long, sampleToEmit: TransientRow): Unit = {
    val curWindowStart = if (FiloQueryConfig.isInclusiveRange)
                            windowStart
                         else
                            windowStart - 1
    sampleToEmit.setValues(windowEnd, sumFunc.sum / (windowEnd - (curWindowStart)) * 1000)
  }

  override def apply(endTimestamp: Long, sampleToEmit: TransientRow): Unit = ???
}

class RateOverDeltaChunkedFunctionH(var h: bv.MutableHistogram = bv.Histogram.empty)
  extends TimeRangeFunction[TransientHistRow] {

  private val hFunc = new SumOverTimeChunkedFunctionH
  // Guards against apply() being called more than once per window, which would divide the summed values again
  private var applied = false

  override final def reset(): Unit = {
    hFunc.reset()
    applied = false
  }

  /**
   * Must be called exactly once per window, after addChunks and before reset().
   * Converts the accumulated sum to a rate in place, so the emitted histogram aliases this function's internal
   * buffer: it is overwritten by the next window and must be used or copied before advancing.
   */
  override def apply(schema: Schema, windowStart: Long, windowEnd: Long, sampleToEmit: TransientHistRow): Unit = {
    assert(!applied, "RateOverDeltaChunkedFunctionH.apply() called twice for the same window without reset()")
    applied = true
    val summed = hFunc.h
    if (summed.numBuckets == 0) {
      // Nothing summed in this window; summed may be the shared Histogram.empty, so never mutate or emit it
      sampleToEmit.setValues(windowEnd, bv.MutableHistogram(summed.buckets, new Array[Double](0)))
    } else {
      // summed is hFunc's reusable window buffer: reset() detaches it and the next window's addChunks overwrites it,
      // so convert it to a rate in place and emit it instead of allocating a new histogram per window
      val values = summed.values
      cforRange {
        0 until summed.numBuckets
      } { b =>
        values(b) = values(b) / (windowEnd - windowStart) * 1000
      }
      sampleToEmit.setValues(windowEnd, summed)
    }
  }

  final def addTimeChunksWithTimestamp(tsVectorAcc: MemoryReader,
                                       tsVector: BinaryVectorPtr,
                                       tsReader: bv.LongVectorDataReader,
                                       vectAcc: MemoryReader,
                                       vectPtr: BinaryVector.BinaryVectorPtr,
                                       reader: VectorDataReader,
                                       startRowNum: Int,
                                       endRowNum: Int): Unit =
    hFunc.addTimeChunksWithTimestamp(tsVectorAcc, tsVector, tsReader, vectAcc, vectPtr, reader, startRowNum, endRowNum)

  def apply(endTimestamp: Long, sampleToEmit: TransientHistRow): Unit = ???
}

// Histogram Range Functions using extrapolatedRate

class IncreaseFunctionH extends RangeFunction[TransientHistRow] {
  // Reused across windows: the emitted histogram is valid until the iterator advances
  private val increaseHist = bv.MutableHistogram.reusable()

  override def needsCounterCorrection: Boolean = true
  def addedToWindow(row: TransientHistRow, window: Window[TransientHistRow]): Unit = {}
  def removedFromWindow(row: TransientHistRow, window: Window[TransientHistRow]): Unit = {}

  def apply(startTimestamp: Long,
            endTimestamp: Long,
            window: Window[TransientHistRow],
            sampleToEmit: TransientHistRow,
            queryConfig: QueryConfig): Unit = {
    val result = RateFunctions.extrapolatedRateH(startTimestamp,
      endTimestamp, window, true, false, increaseHist)
    sampleToEmit.setValues(endTimestamp, result)
  }
}
