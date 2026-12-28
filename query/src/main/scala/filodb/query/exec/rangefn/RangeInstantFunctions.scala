package filodb.query.exec.rangefn

import spire.syntax.cfor._

import filodb.core.query.{QueryConfig, TransientHistRow, TransientRow}
import filodb.memory.format.{vectors => bv}
import filodb.query.exec.StaticFuncArgs

object RangeInstantFunctions {
  def derivFunction(window: Window[TransientRow]): Double = {
    if (window.size < 2) {
      Double.NaN  // cannot calculate result without 2 samples
    } else {
      // We pass in an arbitrary timestamp that is near the values in use
      // to avoid floating point accuracy issues
      linearRegression(window, window(0).timestamp)._1
    }
  }

  /**
    * Predicts the value of time series at a future time using linear regression.
    * @param window the window of samples to use for regression
    * @param duration the number of seconds into the future to predict
    * @param interceptTime the reference timestamp for the intercept calculation (typically the window end time)
    * @return the predicted value, or NaN if less than 2 samples
    *
    * NOTE: This implementation uses interceptTime (window end timestamp) to match the behavior of
    * PredictLinearChunkedFunctionD. This should be verified for compatibility with Prometheus
    * predict_linear semantics, which may use the last sample's timestamp instead.
    */
  def predictLinearFunction(window: Window[TransientRow], duration: Double, interceptTime: Long): Double = {
    if (window.size < 2) {
      Double.NaN  // cannot calculate result without 2 samples
    } else {
      val (slope, intercept) = linearRegression(window, interceptTime)
      slope * duration + intercept
    }
  }

  /**
    * Logic is kept consistent with Prometheus' linearRegression function in order to get consistent results.
    * We can look at optimizations (if any) later.
    * @return tuple of (slope, intercept)
    */
  private def linearRegression(window: Window[TransientRow],
                                                      interceptTime: Long): (Double, Double) = {
    var n = 0.0
    var sumX = 0.0
    var sumY = 0.0
    var sumXY = 0.0
    var sumX2 = 0.0
    for (i <- 0 until window.size) {
      val sample = window(i)
      val x = (sample.timestamp-interceptTime).toDouble / 1000.0
      n += 1.0
      sumY += sample.value
      sumX += x
      sumXY += x * sample.value
      sumX2 += x * x
    }
    val covXY = sumXY - sumX*sumY/n
    val varX = sumX2 - sumX*sumX/n
    val slope = covXY / varX
    val intercept = sumY/n - slope*sumX/n
    (slope, intercept)
  }

  def instantValue(startTimestamp: Long,
                   endTimestamp: Long,
                   window: Window[TransientRow],
                   isRate: Boolean): Double = {
    if (window.size < 2) {
      Double.NaN  // cannot calculate result without 2 samples
    } else {
      require(window.head.timestamp >= startTimestamp, "Possible internal error, found samples < startTimestamp")
      require(window.last.timestamp <= endTimestamp, "Possible internal error, found samples > endTimestamp")
      var lastSample = window.last.value
      var prevSampleRow = window(window.size - 2)
      var resultValue = lastSample - prevSampleRow.value

      if (isRate && lastSample < prevSampleRow.value) {
        resultValue = lastSample
      }

      if (isRate) {
        val sampledInterval = (window.last.timestamp - prevSampleRow.timestamp).toDouble
        if (sampledInterval == 0) {
          return Double.NaN // Avoid dividing by 0
        }
        // Convert to per-second.
        resultValue = resultValue/sampledInterval*1000
      }
      resultValue
    }
  }

  /**
   * Histogram version of instantValue.
   * Writes the result into `into`, reusing its storage, and returns it; or returns the shared empty histogram when
   * there is no result. The caller owns `into`, so the returned histogram is overwritten by the next call.
   */
  def instantValueH(startTimestamp: Long,
                    endTimestamp: Long,
                    window: Window[TransientHistRow],
                    isRate: Boolean,
                    into: bv.MutableHistogram): bv.HistogramWithBuckets = {
    if (window.size < 2) {
      bv.HistogramWithBuckets.empty  // cannot calculate result without 2 samples
    } else {
      require(window.head.timestamp >= startTimestamp, "Possible internal error, found samples < startTimestamp")
      require(window.last.timestamp <= endTimestamp, "Possible internal error, found samples > endTimestamp")

      val lastSample = window.last.value
      val prevSampleRow = window(window.size - 2)
      val prevSample = prevSampleRow.value

      // Check if histograms have compatible bucket schemes
      if (prevSample.buckets == lastSample.buckets && lastSample.numBuckets > 0) {
        into.reshape(lastSample.buckets)
        val resultBucketValues = into.values
        cforRange { 0 until into.numBuckets } { b =>
          val lastValue = lastSample.bucketValue(b)
          val prevValue = prevSample.bucketValue(b)
          var bucketResult = lastValue - prevValue

          if (isRate && lastValue < prevValue) {
            bucketResult = lastValue
          }

          if (isRate) {
            val sampledInterval = (window.last.timestamp - prevSampleRow.timestamp).toDouble
            if (sampledInterval == 0) {
              bucketResult = Double.NaN // Avoid dividing by 0
            } else {
              // Convert to per-second.
              bucketResult = bucketResult / sampledInterval * 1000
            }
          }
          resultBucketValues(b) = bucketResult
        }
        into
      } else {
        // Return empty histogram for incompatible bucket schemes
        bv.HistogramWithBuckets.empty
      }
    }
  }

  // instant value for a period-counter is the last value in a window.
  def instantValueDeltaCounter(startTimestamp: Long,
                               endTimestamp: Long,
                               window: Window[TransientRow],
                               isRate: Boolean): Double = {
    if (window.size < 2) {
      Double.NaN // cannot calculate result without 2 samples
    } else {
      require(window.head.timestamp >= startTimestamp, "Possible internal error, found samples < startTimestamp")
      require(window.last.timestamp <= endTimestamp, "Possible internal error, found samples > endTimestamp")
      var resultValue = window.last.value // instant value for a period-counter is the last value in a window.
      val prevSampleRow = window(window.size - 2)
      if (isRate) {
        val sampledInterval = (window.last.timestamp - prevSampleRow.timestamp).toDouble
        resultValue = if (sampledInterval == 0) {
                        Double.NaN // Avoid dividing by 0
                      } else {
                        // Convert to per-second.
                        resultValue / sampledInterval * 1000
                      }
      }
      resultValue
    }
  }
}

object IRateFunction extends RangeFunction[TransientRow] {

  override def needsCounterCorrection: Boolean = true
  def addedToWindow(row: TransientRow, window: Window[TransientRow]): Unit = {}
  def removedFromWindow(row: TransientRow, window: Window[TransientRow]): Unit = {}

  def apply(startTimestamp: Long,
            endTimestamp: Long,
            window: Window[TransientRow],
            sampleToEmit: TransientRow,
            queryConfig: QueryConfig): Unit = {
    val result = RangeInstantFunctions.instantValue(startTimestamp,
      endTimestamp, window, true)
    sampleToEmit.setValues(endTimestamp, result)
  }
}

class IRateFunctionH extends RangeFunction[TransientHistRow] {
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
    val result = RangeInstantFunctions.instantValueH(startTimestamp,
      endTimestamp, window, isRate = true, rateHist)
    sampleToEmit.setValues(endTimestamp, result)
  }
}

object IDeltaFunction extends RangeFunction[TransientRow] {

  def addedToWindow(row: TransientRow, window: Window[TransientRow]): Unit = {}

  def removedFromWindow(row: TransientRow, window: Window[TransientRow]): Unit = {}

  def apply(startTimestamp: Long,
            endTimestamp: Long,
            window: Window[TransientRow],
            sampleToEmit: TransientRow,
            queryConfig: QueryConfig): Unit = {
    val result = RangeInstantFunctions.instantValue(startTimestamp,
      endTimestamp, window, false)
    sampleToEmit.setValues(endTimestamp, result)
  }
}

object IRatePeriodicFunction extends RangeFunction[TransientRow] {

  var lastFunc = LastSampleFunction
  def addedToWindow(row: TransientRow, window: Window[TransientRow]): Unit = {}
  def removedFromWindow(row: TransientRow, window: Window[TransientRow]): Unit = {}

  def apply(startTimestamp: Long,
            endTimestamp: Long,
            window: Window[TransientRow],
            sampleToEmit: TransientRow,
            queryConfig: QueryConfig): Unit = {
    if (window.size < 1) {
      sampleToEmit.setValues(endTimestamp, Double.NaN) // cannot calculate result without at least 1 sample
      return
    }
    //If there is only one sample, default the sample interval to 60 seconds
    var sampledInterval: Double = 60
    lastFunc.apply(startTimestamp, endTimestamp, window, sampleToEmit, queryConfig)
    if (window.size >= 2) {
      val prevSampleRow = window(window.size - 2)
      sampledInterval = (window.last.timestamp - prevSampleRow.timestamp).toDouble
    }
    val result = if (sampledInterval == 0) {
      Double.NaN // Avoid dividing by 0
    } else sampleToEmit.value / sampledInterval * 1000
    sampleToEmit.setValues(endTimestamp, result)
  }
}

class IRatePeriodicFunctionH extends RangeFunction[TransientHistRow] {

  private val lastFunc = new LastSampleFunctionH()
  // Reused across windows: the emitted histogram is valid until the iterator advances.
  // Never the same object as lastHist below, which belongs to a window row.
  private val rateHist = bv.MutableHistogram.reusable()
  def addedToWindow(row: TransientHistRow, window: Window[TransientHistRow]): Unit = {}
  def removedFromWindow(row: TransientHistRow, window: Window[TransientHistRow]): Unit = {}

  def apply(startTimestamp: Long,
            endTimestamp: Long,
            window: Window[TransientHistRow],
            sampleToEmit: TransientHistRow,
            queryConfig: QueryConfig): Unit = {
    if (window.size < 1) {
      // cannot calculate result without at least 1 sample
      sampleToEmit.setValues(endTimestamp, bv.HistogramWithBuckets.empty)
      return
    }
    //If there is only one sample, default the sample interval to 60 seconds
    var sampledInterval: Double = 60000
    lastFunc.apply(startTimestamp, endTimestamp, window, sampleToEmit, queryConfig)
    if (window.size >= 2) {
      val prevSampleRow = window(window.size - 2)
      sampledInterval = (window.last.timestamp - prevSampleRow.timestamp).toDouble
    }

    val lastHist = sampleToEmit.value
    if (lastHist.numBuckets == 0 || sampledInterval == 0) {
      // Return empty for empty histogram or zero interval
      sampleToEmit.setValues(endTimestamp, bv.HistogramWithBuckets.empty)
      return
    }

    // Calculate rate for each bucket
    rateHist.reshape(lastHist.buckets)
    val rateArray = rateHist.values
    cforRange { 0 until rateHist.numBuckets } { b =>
      rateArray(b) = lastHist.bucketValue(b) / sampledInterval * 1000
    }
    sampleToEmit.setValues(endTimestamp, rateHist)
  }
}

object IDeltaPeriodicFunction extends RangeFunction[TransientRow] {

  def addedToWindow(row: TransientRow, window: Window[TransientRow]): Unit = {}
  def removedFromWindow(row: TransientRow, window: Window[TransientRow]): Unit = {}

  def apply(startTimestamp: Long,
            endTimestamp: Long,
            window: Window[TransientRow],
            sampleToEmit: TransientRow,
            queryConfig: QueryConfig): Unit = {
    val result = RangeInstantFunctions.instantValueDeltaCounter(startTimestamp,
      endTimestamp, window, false)
    sampleToEmit.setValues(endTimestamp, result)
  }
}

object DerivFunction extends RangeFunction[TransientRow] {

  def addedToWindow(row: TransientRow, window: Window[TransientRow]): Unit = {}
  def removedFromWindow(row: TransientRow, window: Window[TransientRow]): Unit = {}

  def apply(startTimestamp: Long,
            endTimestamp: Long,
            window: Window[TransientRow],
            sampleToEmit: TransientRow,
            queryConfig: QueryConfig): Unit = {
    val result = RangeInstantFunctions.derivFunction(window)
    sampleToEmit.setValues(endTimestamp, result) // TODO need to use a NA instead of NaN
  }
}

/**
  * Iterator-based implementation of predict_linear function.
  * Predicts the value of time series t seconds from now based on linear regression of the window.
  * @param funcParams sequence containing the duration parameter (number of seconds to predict into the future)
  *
  * NOTE: This implementation uses endTimestamp (window end time) as the intercept time to match
  * PredictLinearChunkedFunctionD behavior. This should be verified for compatibility with Prometheus
  * predict_linear semantics.
  */
class PredictLinearFunction(funcParams: Seq[Any]) extends RangeFunction[TransientRow] {
  require(funcParams.size == 1, "predict_linear function needs a duration argument")
  require(funcParams.head.isInstanceOf[StaticFuncArgs], "duration parameter must be a number")

  def addedToWindow(row: TransientRow, window: Window[TransientRow]): Unit = {}
  def removedFromWindow(row: TransientRow, window: Window[TransientRow]): Unit = {}

  def apply(startTimestamp: Long,
            endTimestamp: Long,
            window: Window[TransientRow],
            sampleToEmit: TransientRow,
            queryConfig: QueryConfig): Unit = {
    val duration = funcParams.head.asInstanceOf[StaticFuncArgs].scalar
    val result = RangeInstantFunctions.predictLinearFunction(window, duration, endTimestamp)
    sampleToEmit.setValues(endTimestamp, result)
  }
}

/**
 * Resets function based on
 * prometheus impl at
 * https://github.com/prometheus/prometheus/blob/54e010926b0a270cadb22be1113ad45fe9bcb90a/promql/functions.go#L1791
 */
class ResetsFunction extends RangeFunction[TransientRow] {
  var resets = Double.NaN // NaN for windows that do not have data

  def addedToWindow(row: TransientRow, window: Window[TransientRow]): Unit = {
    val size = window.size
    if (resets.isNaN && size > 0) resets = 0
    if (size > 1) {
      val prevValue = window(size - 2).value
      val currValue = row.value
      // Only compare when both samples are real — skip NaN entirely
      if (!currValue.isNaN && !prevValue.isNaN && currValue < prevValue)
        resets += 1
    }
  }

  def removedFromWindow(row: TransientRow, window: Window[TransientRow]): Unit = {
    if (window.size > 0) {
      val removedValue = row.value
      val nextValue    = window.head.value
      // Only undo a reset that was actually counted (both must have been real)
      if (!removedValue.isNaN && !nextValue.isNaN && removedValue > nextValue)
        resets -= 1
    } else resets = Double.NaN
  }

  def apply(startTimestamp: Long,
            endTimestamp: Long,
            window: Window[TransientRow],
            sampleToEmit: TransientRow,
            queryConfig: QueryConfig): Unit = {
    sampleToEmit.setValues(endTimestamp, resets)
  }
}
