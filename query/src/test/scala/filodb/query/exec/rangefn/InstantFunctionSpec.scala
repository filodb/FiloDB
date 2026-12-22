package filodb.query.exec.rangefn

import scala.util.Random

import monix.execution.Scheduler.Implicits.global
import monix.reactive.Observable
import org.scalatest.concurrent.ScalaFutures

import filodb.core.{MetricsTestData, MachineMetricsData => MMD}
import filodb.core.query._
import filodb.memory.format.{ZeroCopyUTF8String, vectors => bv}
import filodb.query._
import filodb.query.exec.StaticFuncArgs

class InstantFunctionSpec extends RawDataWindowingSpec with ScalaFutures {

  val resultSchema = ResultSchema(MetricsTestData.timeseriesSchema.infosFromIDs(0 to 1), 1)
  val histSchema = ResultSchema(MMD.histDataset.schema.infosFromIDs(Seq(0, 3)), 1)
  val histMaxMinSchema = ResultSchema(MMD.histMaxMinDS.schema.infosFromIDs(Seq(0, 3, 5, 4)), 1, colIDs=Seq(0, 3, 5, 4))
  val ignoreKey = CustomRangeVectorKey(
    Map(ZeroCopyUTF8String("ignore") -> ZeroCopyUTF8String("ignore")))
  val sampleBase: Array[RangeVector] = Array(
    new RangeVector {
      override def key: RangeVectorKey = ignoreKey
      import filodb.core.query.NoCloseCursor._
      override def rows(): RangeVectorCursor = Seq(
        new TransientRow(1L, 3.3d),
        new TransientRow(2L, 5.1d)).iterator
      override def outputRange: Option[RvRange] = None
    },
    new RangeVector {
      override def key: RangeVectorKey = ignoreKey
      import filodb.core.query.NoCloseCursor._
      override def rows(): RangeVectorCursor = Seq(
        new TransientRow(3L, 3239.3423d),
        new TransientRow(4L, 94935.1523d)).iterator
      override def outputRange: Option[RvRange] = None
    })
  val rand = new Random()
  val error = 0.00000001d
  val rangeParams =  RangeParams(100, 20, 200)

  it("should work with instant function mapper") {
    val ignoreKey = CustomRangeVectorKey(
      Map(ZeroCopyUTF8String("ignore") -> ZeroCopyUTF8String("ignore")))

    val samples: Array[RangeVector] = Array.fill(100)(new RangeVector {
      val data: LazyList[TransientRow] = LazyList.from(0).map { n =>
        new TransientRow(n.toLong, rand.nextDouble())
      }.take(20)

      override def key: RangeVectorKey = ignoreKey

      import filodb.core.query.NoCloseCursor._
      override def rows(): RangeVectorCursor = data.iterator
      override def outputRange: Option[RvRange] = None
    })
    fireInstantFunctionTests(samples)
  }

  it ("should handle NaN") {
    val ignoreKey = CustomRangeVectorKey(
      Map(ZeroCopyUTF8String("ignore") -> ZeroCopyUTF8String("ignore")))

    val samples: Array[RangeVector] = Array(
      new RangeVector {
        import filodb.core.query.NoCloseCursor._
        override def key: RangeVectorKey = ignoreKey
        override def rows(): RangeVectorCursor = Seq(
          new TransientRow(1L, Double.NaN),
          new TransientRow(2L, 5.6d)).iterator
        override def outputRange: Option[RvRange] = None
      },
      new RangeVector {
        override def key: RangeVectorKey = ignoreKey
        import filodb.core.query.NoCloseCursor._
        override def rows(): RangeVectorCursor = Seq(
          new TransientRow(1L, 4.6d),
          new TransientRow(2L, 4.4d)).iterator
        override def outputRange: Option[RvRange] = None
      },
      new RangeVector {
        override def key: RangeVectorKey = ignoreKey
        import filodb.core.query.NoCloseCursor._
        override def rows(): RangeVectorCursor = Seq(
          new TransientRow(1L, 0d),
          new TransientRow(2L, 5.4d)).iterator
        override def outputRange: Option[RvRange] = None
      }
    )
    fireInstantFunctionTests(samples)
  }

  it ("should handle special cases") {
    val ignoreKey = CustomRangeVectorKey(
      Map(ZeroCopyUTF8String("ignore") -> ZeroCopyUTF8String("ignore")))

    val samples: Array[RangeVector] = Array(
      new RangeVector {
        override def key: RangeVectorKey = ignoreKey

        import filodb.core.query.NoCloseCursor._
        override def rows(): RangeVectorCursor = Seq(
          new TransientRow(1L, 2.0d/0d),
          new TransientRow(2L, 4.5d),
          new TransientRow(2L, 0d),
          new TransientRow(2L, -2.1d),
          new TransientRow(2L, -0.1d),
          new TransientRow(2L, 0.3d),
          new TransientRow(2L, 5.9d),
          new TransientRow(2L, Double.NaN),
          new TransientRow(2L, 3.3d)).iterator
        override def outputRange: Option[RvRange] = None
      }
    )
    fireInstantFunctionTests(samples)
  }

  private def fireInstantFunctionTests(samples: Array[RangeVector]): Unit = {
    // Abs
    val expected = samples.map(_.rows().map(v => scala.math.abs(v.getDouble(1))))
    applyFunctionAndAssertResult(samples, expected, InstantFunctionId.Abs)
    // Ceil
    val expected2 = samples.map(_.rows().map(v => scala.math.ceil(v.getDouble(1))))
    applyFunctionAndAssertResult(samples, expected2, InstantFunctionId.Ceil)
    // ClampMax
    val expected3 = samples.map(_.rows().map(v => scala.math.min(v.getDouble(1), 4)))
    applyFunctionAndAssertResult(samples, expected3, InstantFunctionId.ClampMax, Seq(4.toDouble))
    // ClampMin
    val expected4 = samples.map(_.rows().map(v => scala.math.max(v.getDouble(1), 4.toDouble)))
    applyFunctionAndAssertResult(samples, expected4, InstantFunctionId.ClampMin, Seq(4))
    // Floor
    val expected5 = samples.map(_.rows().map(v => scala.math.floor(v.getDouble(1))))
    applyFunctionAndAssertResult(samples, expected5, InstantFunctionId.Floor)
    // Log
    val expected6 = samples.map(_.rows().map(v => scala.math.log(v.getDouble(1))))
    applyFunctionAndAssertResult(samples, expected6, InstantFunctionId.Ln)
    // Log10
    val expected7 = samples.map(_.rows().map(v => scala.math.log10(v.getDouble(1))))
    applyFunctionAndAssertResult(samples, expected7, InstantFunctionId.Log10)
    // Log2
    val expected8 = samples.map(_.rows().map(v => scala.math.log10(v.getDouble(1)) / scala.math.log10(2.0)))
    applyFunctionAndAssertResult(samples, expected8, InstantFunctionId.Log2)
    // Sqrt
    val expected10 = samples.map(_.rows().map(v => scala.math.sqrt(v.getDouble(1))))
    applyFunctionAndAssertResult(samples, expected10, InstantFunctionId.Sqrt)
    // Exp
    val expected11 = samples.map(_.rows().map(v => scala.math.exp(v.getDouble(1))))
    applyFunctionAndAssertResult(samples, expected11, InstantFunctionId.Exp)
    // Sgn
    val expected12 = samples.map(_.rows().map(v => scala.math.signum(v.getDouble(1))))
    applyFunctionAndAssertResult(samples, expected12, InstantFunctionId.Sgn)
    // Round
    testRoundFunction(samples)
  }

  private def testRoundFunction(samples: Array[RangeVector]): Unit = {
    // Round
    val expected9 = samples.map(_.rows().map(v => {
      val value = v.getDouble(1)
      val toNearestInverse = 1.0
      if (value.isNaN || value.isInfinite)
        value
      else
        scala.math.floor(value * toNearestInverse + 0.5) / toNearestInverse
    }))
    applyFunctionAndAssertResult(samples, expected9, InstantFunctionId.Round)
    // Round with param
    val expected10 = samples.map(_.rows().map(v => {
      val value = v.getDouble(1)
      val toNearestInverse = 1.0 / 10
      if (value.isNaN || value.isInfinite)
        value
      else
        scala.math.floor(value * toNearestInverse + 0.5) / toNearestInverse
    }))
    applyFunctionAndAssertResult(samples, expected10, InstantFunctionId.Round, Seq(10))
  }

  it ("should validate invalid function params") {
    // clamp_max
    the[IllegalArgumentException] thrownBy {
      val instantVectorFnMapper1 = exec.InstantVectorFunctionMapper(InstantFunctionId.ClampMax)
      val resultObs = instantVectorFnMapper1(Observable.fromIterable(sampleBase), querySession, 1000, resultSchema, Nil)
      val result = resultObs.toListL.runToFuture.futureValue.map(_.rows().map(_.getDouble(1)).toList)
    } should have message "requirement failed: Cannot use ClampMax without providing a upper limit of max."

   // clamp_min
    the[IllegalArgumentException] thrownBy {
      val instantVectorFnMapper3 = exec.InstantVectorFunctionMapper(InstantFunctionId.ClampMin)
      val resultObs = instantVectorFnMapper3(Observable.fromIterable(sampleBase), querySession, 1000, resultSchema, Nil)
      resultObs.toListL.runToFuture.futureValue.map(_.rows().map(_.getDouble(1)).toList)
    } should have message "requirement failed: Cannot use ClampMin without providing a lower limit of min."

    // sgn
    the[IllegalArgumentException] thrownBy {
      val instantVectorFnMapper5 = exec.InstantVectorFunctionMapper(InstantFunctionId.Sgn,
        Seq(StaticFuncArgs(1, rangeParams)))
      val resultObs = instantVectorFnMapper5(Observable.fromIterable(sampleBase), querySession, 1000, resultSchema, Nil)
      resultObs.toListL.runToFuture.futureValue.map(_.rows().map(_.getDouble(1)).toList)
    } should have message "requirement failed: No additional parameters required for the instant function."

    // sqrt
    the[IllegalArgumentException] thrownBy {
      val instantVectorFnMapper5 = exec.InstantVectorFunctionMapper(InstantFunctionId.Sqrt,
        Seq(StaticFuncArgs(1, rangeParams)))
      val resultObs = instantVectorFnMapper5(Observable.fromIterable(sampleBase), querySession, 1000, resultSchema, Nil)
      resultObs.toListL.runToFuture.futureValue.map(_.rows().map(_.getDouble(1)).toList)
    } should have message "requirement failed: No additional parameters required for the instant function."

    // round
    the[IllegalArgumentException] thrownBy {
      val instantVectorFnMapper5 = exec.InstantVectorFunctionMapper(InstantFunctionId.Round,
        Seq(StaticFuncArgs(1, rangeParams), StaticFuncArgs(2, rangeParams)))
      val resultObs = instantVectorFnMapper5(Observable.fromIterable(sampleBase), querySession, 1000, resultSchema, Nil)
      resultObs.toListL.runToFuture.futureValue.map(_.rows().map(_.getDouble(1)).toList)
    } should have message "requirement failed: Only one optional parameters allowed for Round."

    // histogram quantile
    the[IllegalArgumentException] thrownBy {
      val (data, histRV) = histogramRV(numSamples = 10)
      val ivMapper = exec.InstantVectorFunctionMapper(InstantFunctionId.HistogramQuantile)
      val resultObs = ivMapper(Observable.fromIterable(Array(histRV)), querySession, 1000, histSchema, Nil)
      resultObs.toListL.runToFuture.futureValue.map(_.rows().map(_.getDouble(1)).toList)
    } should have message "requirement failed: Quantile (between 0 and 1) required for histogram quantile"

    // histogram bucket
    the[IllegalArgumentException] thrownBy {
      val (data, histRV) = histogramRV(numSamples = 10)
      val ivMapper = exec.InstantVectorFunctionMapper(InstantFunctionId.HistogramBucket)
      val resultObs = ivMapper(Observable.fromIterable(Array(histRV)), querySession, 1000, histSchema, Nil)
      resultObs.toListL.runToFuture.futureValue.map(_.rows().map(_.getDouble(1)).toList)
    } should have message "requirement failed: Bucket/le required for histogram bucket"
  }

  it ("should return timeseries of static values for orVectorDouble function when source is empty") {
    val staticVal = 1.0D
    val fixedDoublePlan = ScalarFixedDoublePlan(staticVal, rangeParams)
    val staticFuncArgs = Seq(StaticFuncArgs(fixedDoublePlan.scalar,fixedDoublePlan.timeStepParams))
    val instantVectorFnMapper = exec.InstantVectorFunctionMapper(
      InstantFunctionId.OrVectorDouble, staticFuncArgs)
    val resultObs = instantVectorFnMapper(
      Observable.fromIterable(new Array[RangeVector](0)),
      querySession,
      1000,
      resultSchema,
      Nil)
    val resultRows = resultObs.toListL.runToFuture.futureValue.flatMap(_.rows())

    // st timestamp = 100s, end timestamp = 200s, step = 20s
    // so we are expecting 6 TS (100,120,140,160,180,200), with static value of 1
    resultRows.size should equal(6)
    var st = rangeParams.startSecs
    for(row <- resultRows){
      val castTS = row.asInstanceOf[TransientRow]
      castTS.timestamp shouldEqual (st*1000)
      castTS.value shouldEqual staticVal
      st = st + rangeParams.stepSecs
    }
  }

  it("should return empty when source is empty for any other function other than vector(static_val)") {
    val staticVal = 1.0D
    val fixedDoublePlan = ScalarFixedDoublePlan(staticVal, rangeParams)
    val staticFuncArgs = Seq(StaticFuncArgs(fixedDoublePlan.scalar, fixedDoublePlan.timeStepParams))
    val instantVectorFnMapper = exec.InstantVectorFunctionMapper(
      InstantFunctionId.Ceil, staticFuncArgs)
    val resultObs = instantVectorFnMapper(
      Observable.fromIterable(new Array[RangeVector](0)),
      querySession,
      1000,
      resultSchema,
      Nil)
    val resultRows = resultObs.toListL.runToFuture.futureValue.flatMap(_.rows())

    // we are using a ceil function and the input source is empty. result returned should be empty
    resultRows.size should equal(0)
  }

  it("should return transformed TS from source is not empty even when function is vector(static_val)") {
    val staticVal = 1.0D
    val fixedDoublePlan = ScalarFixedDoublePlan(staticVal, rangeParams)
    val staticFuncArgs = Seq(StaticFuncArgs(fixedDoublePlan.scalar, fixedDoublePlan.timeStepParams))
    val instantVectorFnMapper = exec.InstantVectorFunctionMapper(
      InstantFunctionId.OrVectorDouble, staticFuncArgs)

    val resultObs = instantVectorFnMapper(
      Observable.fromIterable(sampleBase),
      querySession,
      1000,
      resultSchema,
      Nil)
    val resultRows = resultObs.toListL.runToFuture.futureValue.flatMap(_.rows())

    // result should return 4 TS with required transformation as sampleBase (source) had 4 TS
    resultRows.size should equal(4)
  }

  it ("should fail with wrong calculation") {
    // ceil
    val expectedVal = sampleBase.map(_.rows().map(v => scala.math.floor(v.getDouble(1))))
    val instantVectorFnMapper = exec.InstantVectorFunctionMapper(InstantFunctionId.Ceil)
    val resultObs = instantVectorFnMapper(Observable.fromIterable(sampleBase), querySession, 1000, resultSchema, Nil)
    val result = resultObs.toListL.runToFuture.futureValue.map(_.rows().map(_.getDouble(1)))
    expectedVal.zip(result).foreach {
      case (ex, res) =>  {
        ex.zip(res).foreach {
          case (val1, val2) =>
            val1 should not equal val2
        }
      }
    }
  }

  it("should compute histogram_quantile on Histogram RV") {
    val (data, histRV) = histogramRV(numSamples = 10)
    val expected = Seq(0.8, 1.6, 2.4, 3.2, 4.0, 5.6, 7.2, 9.6)
    applyFunctionAndAssertResult(Array(histRV), Array(expected.iterator),
                                 InstantFunctionId.HistogramQuantile, Seq(0.4), histSchema)

    // check output schema
    val instantVectorFnMapper = exec.InstantVectorFunctionMapper(InstantFunctionId.HistogramQuantile,
                                                                 Seq(StaticFuncArgs(0.99, rangeParams)))
    val outSchema = instantVectorFnMapper.schema(histSchema)
    outSchema.columns.map(_.colType) shouldEqual resultSchema.columns.map(_.colType)
  }

  it("should compute histogram_max_quantile on Histogram RV") {
    val (data, histRV) = MMD.histMaxMinRV(100000L, numSamples = 7)
    // Compute expected values by calling histogram.quantile(q, 0, max) directly
    val expected = data.map { row =>
      val _hist = row(3).asInstanceOf[bv.LongHistogram]
      val _max = row(5).asInstanceOf[Double]
      _hist.quantile(0.9, 0, _max)
    }
    applyFunctionAndAssertResult(Array(histRV), Array(expected.iterator),
                                 InstantFunctionId.HistogramMaxQuantile, Seq(0.9), histMaxMinSchema)
  }

  it("should return proper schema after applying histogram_max_quantile") {
    val instantVectorFnMapper = exec.InstantVectorFunctionMapper(InstantFunctionId.HistogramMaxQuantile,
                                                                 Seq(StaticFuncArgs(0.99, rangeParams)))
    val outSchema = instantVectorFnMapper.schema(histMaxMinSchema)
    outSchema.columns.map(_.colType) shouldEqual resultSchema.columns.map(_.colType)
  }

  it("should compute histogram_max_quantile_even with mode=0 (linear) same as histogram_max_quantile") {
    val (data, histRV) = MMD.histMaxMinRV(100000L, numSamples = 7)
    val expected = data.map { row =>
      val _hist = row(3).asInstanceOf[bv.LongHistogram]
      val _max = row(5).asInstanceOf[Double]
      _hist.quantile(0.9, 0, _max, evenDistribution = false)
    }
    applyFunctionAndAssertResult(Array(histRV), Array(expected.iterator),
                                 InstantFunctionId.HistogramMaxQuantileEven, Seq(0.9, 0.0), histMaxMinSchema)
  }

  it("should compute histogram_max_quantile_even with mode=1 (even distribution)") {
    val (data, histRV) = MMD.histMaxMinRV(100000L, numSamples = 7)
    val expected = data.map { row =>
      val _hist = row(3).asInstanceOf[bv.LongHistogram]
      val _max = row(5).asInstanceOf[Double]
      _hist.quantile(0.9, 0, _max, evenDistribution = true)
    }
    applyFunctionAndAssertResult(Array(histRV), Array(expected.iterator),
                                 InstantFunctionId.HistogramMaxQuantileEven, Seq(0.9, 1.0), histMaxMinSchema)
  }

  it("should route histogram_max_quantile_even mode=2 to the float-rounded quantile") {
    val counts = Array[Long](243, 5) ++ Array.fill(62)(0L)
    val hist = bv.LongHistogram(bv.GeometricBuckets(2, 2, 64, minusOne = true), counts.scanLeft(0L)(_ + _).tail)
    val fn = HistogramMaxQuantileEvenImpl()
    fn(hist, 2.0, Double.NaN, Seq(0.9, 2.0)) shouldEqual 1.92
    fn(hist, 2.0, Double.NaN, Seq(0.9, 2.0)) should not equal fn(hist, 2.0, Double.NaN, Seq(0.9, 1.0))
  }

  it("should treat an invalid histogram_max_quantile_even mode as linear (mode=0)") {
    val (data, _) = MMD.histMaxMinRV(100000L, numSamples = 7)
    val expected = data.map { row =>
      val _hist = row(3).asInstanceOf[bv.LongHistogram]
      val _max = row(5).asInstanceOf[Double]
      _hist.quantile(0.9, 0, _max)
    }
    Seq(3.0, -1.0, 1.5).foreach { mode =>
      val (_, rv) = MMD.histMaxMinRV(100000L, numSamples = 7)
      applyFunctionAndAssertResult(Array(rv), Array(expected.iterator),
                                   InstantFunctionId.HistogramMaxQuantileEven, Seq(0.9, mode), histMaxMinSchema)
    }
  }

  it("should return proper schema after applying histogram_max_quantile_even") {
    val instantVectorFnMapper = exec.InstantVectorFunctionMapper(InstantFunctionId.HistogramMaxQuantileEven,
                                                                 Seq(StaticFuncArgs(0.99, rangeParams),
                                                                     StaticFuncArgs(1.0, rangeParams)))
    val outSchema = instantVectorFnMapper.schema(histMaxMinSchema)
    outSchema.columns.map(_.colType) shouldEqual resultSchema.columns.map(_.colType)
  }

  it("should compute histogram_bucket on Histogram RV") {
    val (data, histRV) = histogramRV(numSamples = 10, infBucket = true)
    val expected = Seq(1.0, 2.0, 3.0, 4.0, 4.0, 4.0, 4.0, 4.0)
    applyFunctionAndAssertResult(Array(histRV), Array(expected.iterator),
                                 InstantFunctionId.HistogramBucket, Seq(16.0), histSchema)

    val infExpected = (1 to 10).map(_.toDouble)
    applyFunctionAndAssertResult(Array(histRV), Array(infExpected.iterator),
                                 InstantFunctionId.HistogramBucket, Seq(Double.PositiveInfinity), histSchema)

    // Specifying a nonexistant bucket returns NaN
    applyFunctionAndAssertResult(Array(histRV), Array(Seq.fill(8)(Double.NaN).iterator),
                                 InstantFunctionId.HistogramBucket, Seq(9.0), histSchema)
  }

  it("histogram_bucket(+Inf) should return NaN instead of failing for empty histograms") {
    // rate/increase over a histogram returns an empty histogram when the window has < 2 samples or the bucket
    // scheme changes; extracting +Inf from it used to throw "+Inf bucket not in the last position!"
    val bucketImpl = HistogramBucketImpl()
    bucketImpl(bv.HistogramWithBuckets.empty, Seq(Double.PositiveInfinity)).isNaN shouldEqual true
    bucketImpl(bv.HistogramWithBuckets.empty, Seq(16.0)).isNaN shouldEqual true
  }

  it("histogram_bucket(+Inf) should return NaN when the top bucket is not +Inf") {
    val finiteTopBuckets = bv.CustomBuckets(Array(1.0, 2.0, 4.0))
    val hist = bv.LongHistogram(finiteTopBuckets, Array(1L, 3L, 5L))
    val bucketImpl = HistogramBucketImpl()
    bucketImpl(hist, Seq(Double.PositiveInfinity)).isNaN shouldEqual true
    // finite buckets still resolve as before
    bucketImpl(hist, Seq(4.0)) shouldEqual 5.0
  }

   it("should preserve temporality of histogram column when applying hist to double functions") {
    import filodb.core.metadata.Column.ColumnType
    val tsCol = ColumnInfo("timestamp", ColumnType.TimestampColumn)
    val deltaHistSchema = ResultSchema(Seq(tsCol, ColumnInfo("h", ColumnType.HistogramColumn,
                                                             isCumulative = false)), 1)
    val cumulHistSchema = ResultSchema(Seq(tsCol, ColumnInfo("h", ColumnType.HistogramColumn,
                                                             isCumulative = true)), 1)
    val deltaExpHistSchema = ResultSchema(Seq(tsCol, ColumnInfo("h", ColumnType.HistogramColumn,
                                                                isCumulative = false, isExponential = true)), 1)

    val histToDoubleFuncs = Seq(
      exec.InstantVectorFunctionMapper(InstantFunctionId.HistogramBucket, Seq(StaticFuncArgs(16.0, rangeParams))),
      exec.InstantVectorFunctionMapper(InstantFunctionId.HistogramQuantile, Seq(StaticFuncArgs(0.99, rangeParams))),
      exec.InstantVectorFunctionMapper(InstantFunctionId.HistogramFraction,
                                       Seq(StaticFuncArgs(0.0, rangeParams), StaticFuncArgs(16.0, rangeParams))))

    histToDoubleFuncs.foreach { mapper =>
      val deltaOut = mapper.schema(deltaHistSchema)
      deltaOut.columns.map(_.colType) shouldEqual Seq(ColumnType.TimestampColumn, ColumnType.DoubleColumn)
      deltaOut.columns(1).isCumulative shouldEqual false
      deltaOut.columns(1).isExponential shouldEqual false

      val cumulOut = mapper.schema(cumulHistSchema)
      cumulOut.columns.map(_.colType) shouldEqual Seq(ColumnType.TimestampColumn, ColumnType.DoubleColumn)
      cumulOut.columns(1).isCumulative shouldEqual true

      val deltaExpOut = mapper.schema(deltaExpHistSchema)
      deltaExpOut.columns(1).isCumulative shouldEqual false
      deltaExpOut.columns(1).isExponential shouldEqual false
    }
  }

  it("should preserve temporality of histogram column when applying hist max/min to double functions") {
    import filodb.core.metadata.Column.ColumnType
    val mapper = exec.InstantVectorFunctionMapper(InstantFunctionId.HistogramMaxQuantile,
                                                  Seq(StaticFuncArgs(0.99, rangeParams)))
    // histMaxMinDS histogram column is configured with delta=true
    histMaxMinSchema.columns(1).isCumulative shouldEqual false
    val deltaOut = mapper.schema(histMaxMinSchema)
    deltaOut.columns.map(_.colType) shouldEqual Seq(ColumnType.TimestampColumn, ColumnType.DoubleColumn)
    deltaOut.columns(1).isCumulative shouldEqual false

    val cumulHistMaxMinSchema = histMaxMinSchema.copy(columns = histMaxMinSchema.columns.map {
      case c if c.colType == ColumnType.TimestampColumn => c
      case c => c.copy(isCumulative = true)
    })
    val cumulOut = mapper.schema(cumulHistMaxMinSchema)
    cumulOut.columns(1).isCumulative shouldEqual true
  }

  it("should test date time functions") {
    val samples: Array[RangeVector] = Array(
      new RangeVector {
        override def key: RangeVectorKey = ignoreKey
        import filodb.core.query.NoCloseCursor._
        override def rows(): RangeVectorCursor = Seq(
          new TransientRow(1L, 1456790399), // 2016-02-29 23:59:59 February 29th
          new TransientRow(2L, 1456790400), // 2016-03-01 00:00:00 March 1st
          new TransientRow(3L, 1230768000), // 2009-01-01 00:00:00 just after leap second
          new TransientRow(4L, 1230767999), // 2008-12-31 23:59:59 just before leap second.
          new TransientRow(5L, 1569179748)  // 2019-09-22 19:15:48 Sunday
        ).iterator
        override def outputRange: Option[RvRange] = None
      }
    )
    applyFunctionAndAssertResult(samples, Array(List(2.0, 3.0, 1.0, 12.0, 9.0).iterator), InstantFunctionId.Month)
    applyFunctionAndAssertResult(samples, Array(List(2016.0, 2016.0, 2009.0, 2008.0, 2019.0).iterator), InstantFunctionId.Year)
    applyFunctionAndAssertResult(samples, Array(List(59.0, 0.0, 0.0, 59.0, 15.0).iterator), InstantFunctionId.Minute)
    applyFunctionAndAssertResult(samples, Array(List(23.0, 0.0, 0.0, 23.0, 19.0).iterator), InstantFunctionId.Hour)
    applyFunctionAndAssertResult(samples, Array(List(29.0, 31.0, 31.0, 31.0, 30.0).iterator), InstantFunctionId.DaysInMonth)
    applyFunctionAndAssertResult(samples, Array(List(29.0, 1.0, 1.0, 31.0, 22.0).iterator), InstantFunctionId.DayOfMonth)
    applyFunctionAndAssertResult(samples, Array(List(1.0, 2.0, 4.0, 3.0, 0.0).iterator), InstantFunctionId.DayOfWeek)
  }

  it("should handle NaN for date time functions") {
    val samples: Array[RangeVector] = Array(
      new RangeVector {
        override def key: RangeVectorKey = ignoreKey
        import filodb.core.query.NoCloseCursor._
        override def rows(): RangeVectorCursor = Seq(
          new TransientRow(1L, Double.NaN),
          new TransientRow(2L, Double.NaN)
        ).iterator
        override def outputRange: Option[RvRange] = None
      }
    )
    applyFunctionAndAssertResult(samples, Array(List(Double.NaN, Double.NaN).iterator), InstantFunctionId.Month)
    applyFunctionAndAssertResult(samples, Array(List(Double.NaN, Double.NaN).iterator), InstantFunctionId.Year)
    applyFunctionAndAssertResult(samples, Array(List(Double.NaN, Double.NaN).iterator), InstantFunctionId.Minute)
    applyFunctionAndAssertResult(samples, Array(List(Double.NaN, Double.NaN).iterator), InstantFunctionId.Hour)
    applyFunctionAndAssertResult(samples, Array(List(Double.NaN, Double.NaN).iterator), InstantFunctionId.DaysInMonth)
    applyFunctionAndAssertResult(samples, Array(List(Double.NaN, Double.NaN).iterator), InstantFunctionId.DayOfMonth)
    applyFunctionAndAssertResult(samples, Array(List(Double.NaN, Double.NaN).iterator), InstantFunctionId.DayOfWeek)
  }

  private def applyFunctionAndAssertResult(samples: Array[RangeVector], expectedVal: Array[Iterator[Double]],
                                           instantFunctionId: InstantFunctionId, funcParams: Seq[Double] = Nil,
                                           schema: ResultSchema = resultSchema): Unit = {
    val instantVectorFnMapper = exec.InstantVectorFunctionMapper(instantFunctionId,
      funcParams.map(x => StaticFuncArgs(x, RangeParams(100, 10, 200))))
    val resultObs = instantVectorFnMapper(Observable.fromIterable(samples), querySession, 1000, schema, Nil)
    val result = resultObs.toListL.runToFuture.futureValue.map(_.rows())
    expectedVal.zip(result).foreach {
      case (ex, res) =>  {
        ex.zip(res).foreach {
          case (val1, val2) => {
            val val2Num = val2.getDouble(1)
            if (val1.isInfinity) val2Num.isInfinity shouldEqual true
            else if (val1.isNaN) val2Num.isNaN shouldEqual true
            else val1 shouldEqual val2Num +- 0.0001
          }
        }
        // Ensure that locks are released from DoubleInstantFuncIterator. A couple of the tests
        // don't feed in enough expected data for the iterator to reach the end naturally and
        // close itself.
        res.close();
      }
    }
  }
}
