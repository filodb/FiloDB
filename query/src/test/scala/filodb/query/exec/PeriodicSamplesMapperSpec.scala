package filodb.query.exec

import monix.execution.Scheduler.Implicits.global
import monix.reactive.Observable
import org.scalatest.concurrent.ScalaFutures
import filodb.core.{MachineMetricsData, MetricsTestData, TestData}
import filodb.core.binaryrecord2.RecordBuilder
import filodb.core.metadata.Schemas
import filodb.core.query._
import filodb.memory.format.ZeroCopyUTF8String
import filodb.query._
import filodb.query.exec.InternalRangeFunction.{Increase, Resets}
import filodb.query.exec.rangefn.RawDataWindowingSpec
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

class PeriodicSamplesMapperSpec extends AnyFunSpec with Matchers with ScalaFutures with RawDataWindowingSpec {

  val resultSchema = ResultSchema(MetricsTestData.timeseriesSchema.infosFromIDs(0 to 1), 1)

  val samples = Seq(
    100000L -> 100d,
    153000L -> 160d,
    200000L -> 200d
  )

  val rv = timeValueRVPk(samples)

  val histMaxMinSchema = ResultSchema(
    MachineMetricsData.histMaxMinDS.schema.infosFromIDs(Seq(0, 3, 5, 4)), 1, colIDs = Seq(0, 3, 5, 4))

  val rvHistMaxMin = MachineMetricsData.histMaxMinRV(100000L, numSamples = 3, numBuckets = 4)._2

  it("should return value present at time - staleSampleAfterMs") {

    val expectedResults = List(100000L -> 100d,
      200000L -> 200d,
      300000L -> 200d,
      400000L -> 200d,
      500000L -> 200d
    )
    val periodicSamplesVectorFnMapper = exec.PeriodicSamplesMapper(100000L, 100000, 600000L, None, None)
    val resultObs = periodicSamplesVectorFnMapper(Observable.fromIterable(Seq(rv)),
      querySession, 1000, resultSchema, Nil)

    val resultRows = resultObs.toListL.runToFuture.futureValue.map(_.rows().map
    (r => (r.getLong(0), r.getDouble(1))).filter(!_._2.isNaN))

    resultRows.foreach(_.toList shouldEqual expectedResults)

    val outSchema = periodicSamplesVectorFnMapper.schema(resultSchema)
    outSchema.columns shouldEqual resultSchema.columns
    outSchema.fixedVectorLen shouldEqual Some(6)
  }

  it("should work with offset") {

    val expectedResults = List(100100L -> 100d,
      200100L -> 200d,
      300100L -> 200d,
      400100L -> 200d,
      500100L -> 200d
    )

    val periodicSamplesVectorFnMapper = exec.PeriodicSamplesMapper(100100L, 100000, 600100L, None, None,
      false, Nil, Some(100))
    val resultObs = periodicSamplesVectorFnMapper(Observable.fromIterable(Seq(rv)), querySession,
      1000, resultSchema, Nil)

    val resultRows = resultObs.toListL.runToFuture.futureValue.map(_.rows().map
    (r => (r.getLong(0), r.getDouble(1))).filter(!_._2.isNaN))

    resultRows.foreach(_.toList shouldEqual expectedResults)

    val outSchema = periodicSamplesVectorFnMapper.schema(resultSchema)
    outSchema.columns shouldEqual resultSchema.columns
    outSchema.fixedVectorLen shouldEqual Some(6)
  }

  it("should shift output timestamps by offset identically on chunked and sliding window paths") {
    // windows are evaluated over [t - 100, t]; output timestamps must be reported as t + 100 (query time)
    val expectedResults = List(100100L -> 100d,
      200100L -> 460d,
      300100L -> 200d
    )
    Seq(true, false).foreach { rawSource =>
      val mapper = exec.PeriodicSamplesMapper(100100L, 100000, 600100L, Some(100000),
        Some(InternalRangeFunction.SumOverTime), false, Nil, Some(100), rawSource = rawSource)
      val resultObs = mapper(Observable.fromIterable(Seq(rv)), querySession, 1000, resultSchema, Nil)
      val resultRows = resultObs.toListL.runToFuture.futureValue.map(_.rows().map
      (r => (r.getLong(0), r.getDouble(1))).filter(!_._2.isNaN).toList)
      withClue(s"rawSource=$rawSource") {
        resultRows shouldEqual List(expectedResults)
      }
    }
  }

  it("should work with offset for HistogramMaxMin") {
    val expected: List[(Long, Map[Double, Double])] = List(
      100100L -> Map(2.0 -> 1.0, 4.0 -> 2.0, 8.0 -> 3.0, 16.0 -> 3.0),
      200100L -> Map(2.0 -> 1.0, 4.0 -> 2.0, 8.0 -> 3.0, 16.0 -> 3.0),
      300100L -> Map(2.0 -> 1.0, 4.0 -> 2.0, 8.0 -> 3.0, 16.0 -> 3.0),
      400100L -> Map(2.0 -> 1.0, 4.0 -> 2.0, 8.0 -> 3.0, 16.0 -> 3.0),
      500100L -> Map(),
      600100L -> Map()
    )

    val expectedResults = expected.map { case (key, value) =>
      s"($key,buckets[${value.keys.map {k => s"$k"}.mkString(", ")}]:" +
        s" {${value.map { case (k, v) => s"$k=$v" }.mkString(", ")}})"
    }.mkString("List(", ", ", ")")

    val periodicSamplesVectorFnMapper = exec.PeriodicSamplesMapper(100100L, 100000, 600100L, None, None,
      false, Nil, Some(100))
    val resultObs = periodicSamplesVectorFnMapper(Observable.fromIterable(Seq(rvHistMaxMin)), querySession,
      1000, histMaxMinSchema, Nil)

    val resultRows = resultObs.toListL.runToFuture.futureValue.map(_.rows().map
    (r => (r.getLong(0), r.getHistogram(1))))

    resultRows.map(_.toList).mkString shouldEqual expectedResults

    val outSchema = periodicSamplesVectorFnMapper.schema(histMaxMinSchema)
    outSchema.columns shouldEqual histMaxMinSchema.columns
    outSchema.fixedVectorLen shouldEqual Some(6)
  }

  it("should add publish interval to lookback when step factor notation and counter function is used") {
    val samples = Seq(
      100000L -> 100d,
      200000L -> 170d,
      300000L -> 180d,
      400000L -> 190d,
      500000L -> 200d,
      600000L -> 220d,
      700000L -> 240d,
      800000L -> 260d,
      900000L -> 280d,
      1000000L -> 300d,
      1100000L -> 400d,
      1200000L -> 500d,
      1300000L -> 600d
    )
    import ZeroCopyUTF8String._

    // step tag with 100s publish interval is important here
    val seriesTags = Map("_ws_".utf8 -> "my_ws".utf8, "_ns_".utf8 -> "my_ns".utf8, "_step_".utf8 -> "100".utf8)
    val partBuilder = new RecordBuilder(TestData.nativeMem)
    val partKey = partBuilder.partKeyFromObjects(Schemas.promCounter, "counterName".utf8, seriesTags)

    val rv = timeValueRVPk(samples, partKey)

    val expectedResults = List(
      500000L -> 100d,
      900000L -> 80d,
      1300000 -> 320d
    )

    // step == lookback here
    // stepMultipleNotationUsed = true when step factor notation is used.
    val periodicSamplesVectorFnMapper = exec.PeriodicSamplesMapper(500000L, 400000L, 1300000L,
      Some(400000L), Some(Increase),
      stepMultipleNotationUsed = true, Nil, None)
    val resultObs = periodicSamplesVectorFnMapper.apply(Observable.fromIterable(Seq(rv)), querySession,
      1000, resultSchema, Nil)

    val resultRows = resultObs.toListL.runToFuture.futureValue.map(_.rows().map
    (r => (r.getLong(0), r.getDouble(1))).filter(!_._2.isNaN))

    resultRows.foreach(_.toList shouldEqual expectedResults)
  }

  it("should not increase resets for NaN") {

    val samples = Seq(
      100000L -> Double.NaN,
      120000L -> 100d,
      153000L -> 20d,
      253000L -> Double.NaN,
      600000L -> 100d
    )

    val rv = timeValueRVPk(samples)

    val periodicSamplesVectorFnMapper = exec.PeriodicSamplesMapper(600000L, 100000, 600000L, Some(600000), Some(Resets))
    val resultObs = periodicSamplesVectorFnMapper(Observable.fromIterable(Seq(rv)),
      querySession, 1000, resultSchema, Nil)

    val resultRows = resultObs.toListL.runToFuture.futureValue.map(_.rows().map
    (r => (r.getLong(0), r.getDouble(1))).toList)

    resultRows.head.head._2 shouldEqual(1) // 20d to NaN should not increase for NaN
  }

  it("should not increase resets consecutive NaN's") {

    val samples = Seq(
      100000L -> Double.NaN,
      120000L -> 100d,
      153000L -> 20d,
      253000L -> Double.NaN,
      600000L -> Double.NaN
    )

    val rv = timeValueRVPk(samples)

    val periodicSamplesVectorFnMapper = exec.PeriodicSamplesMapper(600000L, 100000, 600000L, Some(600000), Some(Resets))
    val resultObs = periodicSamplesVectorFnMapper(Observable.fromIterable(Seq(rv)),
      querySession, 1000, resultSchema, Nil)

    val resultRows = resultObs.toListL.runToFuture.futureValue.map(_.rows().map
    (r => (r.getLong(0), r.getDouble(1))).toList)

    // 1 for 100 -> 20.  Not for 1 for 20 -> Double.NaN. Should not increase for Double.NaN -> Double.NaN
    resultRows.head.head._2 shouldEqual(1)
  }

  it("should enforce QueryConfig.minStepMs when no per-query minStep override is provided") {
    // cluster-wide default min-step of 5s (as configured in filodb-defaults.conf); no per-query override.
    val session = QuerySession(QueryContext(), queryConfig.copy(minStepMs = 5000))
    // range query with a 1s step is below the 5s floor and must be rejected
    val mapper = exec.PeriodicSamplesMapper(100000L, 1000L, 200000L, None, None)
    val ex = intercept[BadQueryException] {
      mapper(Observable.fromIterable(Seq(rv)), session, 100000, resultSchema, Nil)
    }
    ex.getMessage should include ("at least 5s")
  }

  it("should honor per-query minStepMsOpt override, allowing a step smaller than QueryConfig.minStepMs") {
    // cluster default is 5s, but the query service passes an explicit 1s override
    val session = QuerySession(
      QueryContext(plannerParams = PlannerParams(minStepMsOpt = Some(1000L))),
      queryConfig.copy(minStepMs = 5000))
    // step (1s) < QueryConfig.minStepMs (5s) but == override (1s): should NOT throw
    val mapper = exec.PeriodicSamplesMapper(100000L, 1000L, 200000L, None, None)
    val resultObs = mapper(Observable.fromIterable(Seq(rv)), session, 100000, resultSchema, Nil)
    val resultRows = resultObs.toListL.runToFuture.futureValue
    resultRows should not be empty
  }

  it("should reject a step smaller than the per-query minStepMsOpt override even when QueryConfig.minStepMs is lower") {
    // override raises the floor above the (lower) cluster default, proving the override takes precedence
    val session = QuerySession(
      QueryContext(plannerParams = PlannerParams(minStepMsOpt = Some(2000L))),
      queryConfig.copy(minStepMs = 1))
    val mapper = exec.PeriodicSamplesMapper(100000L, 1000L, 200000L, None, None)
    val ex = intercept[BadQueryException] {
      mapper(Observable.fromIterable(Seq(rv)), session, 100000, resultSchema, Nil)
    }
    ex.getMessage should include ("at least 2s")
  }

  it("should not enforce minStep for instant queries (startMs == endMs)") {
    // instant query: the min-step floor does not apply regardless of the configured/override value
    val session = QuerySession(QueryContext(), queryConfig.copy(minStepMs = 5000))
    val mapper = exec.PeriodicSamplesMapper(200000L, 0L, 200000L, None, None)
    noException should be thrownBy {
      mapper(Observable.fromIterable(Seq(rv)), session, 100000, resultSchema, Nil)
    }
  }

  it("should preserve delta temporality of the value column in the output schema") {
    import filodb.core.metadata.Column.ColumnType
    val tsCol = ColumnInfo("timestamp", ColumnType.TimestampColumn)
    // No range function: the mapper only resamples raw values onto the step grid (e.g. the inner part of a
    // subquery), so values stay delta. A later rate()/increase() picks its algorithm from isCumulative.
    val mapper = exec.PeriodicSamplesMapper(100000L, 10000L, 200000L, None, None)

    Seq(ColumnType.DoubleColumn, ColumnType.LongColumn, ColumnType.IntColumn).foreach { colType =>
      val deltaOut = mapper.schema(ResultSchema(Seq(tsCol, ColumnInfo("value", colType, isCumulative = false)), 1))
      deltaOut.columns(1).colType shouldEqual ColumnType.DoubleColumn
      withClue(s"delta $colType source: ") { deltaOut.columns(1).isCumulative shouldEqual false }

      val cumulOut = mapper.schema(ResultSchema(Seq(tsCol, ColumnInfo("value", colType, isCumulative = true)), 1))
      withClue(s"cumulative $colType source: ") { cumulOut.columns(1).isCumulative shouldEqual true }
    }
  }
}
