package filodb.gatling

import scala.concurrent.duration.{DurationInt, FiniteDuration}

import ch.qos.logback.classic.{Level, LoggerContext}
import io.gatling.core.Predef._
import io.gatling.http.Predef._
import io.gatling.http.check.HttpCheck
import org.slf4j.LoggerFactory


/**
 * Label values metadata query simulation that runs `api/v1/label/<labelName>/values` queries against a
 * FiloDB server. Parallel to [[QueryRangeSimulation]].
 */
trait LabelValuesSimulation extends Simulation {

  /**
   * Number of concurrent users per second to simulate
   */
  def numUsers: Int

  /**
   * The name of the query being run
   */
  def queryName: String

  /**
   * The label whose values are requested
   */
  def labelName: String

  /**
   * The `filter` param: comma separated, unquoted equality matchers (e.g. `_ws_=demo,_ns_=App-0`).
   * Quoted values are matched literally (quotes included) and regex (`=~`) is not supported, so both
   * silently return empty results. When `_ns_="App-$appNum"` is used,
   * the variable will be replaced with actual application number from 0 to numApps-1.
   */
  def filter: String

  /**
   * Warmup requests are marked silent, so they warm up the JVMs without being included in the reported
   * latencies. See [[QueryRangeSimulation.warmupRampDuration]] for why warmup ramps to the measured rate.
   */
  def warmupRampDuration: FiniteDuration = 20.seconds

  /**
   * Duration for which warmup holds at the full measured rate (numUsers per second) after the ramp.
   */
  def warmupHoldDuration: FiniteDuration = 30.seconds

  /**
   * Whether each response must contain at least one label value. Override to false for queries that are
   * expected to return an empty result.
   */
  def expectNonEmptyResult: Boolean = true

  def runLoadTest(): Unit = {
    //val baseUrl = "http://localhost:8080/promql/promperf/"
    val baseUrl = "http://localhost:9900"
    val numApps = 1
    val testDuration = 3.minutes
    // Before each run, change this to the right timestamp relevant to data stored in server
    val startSecs = 1797188508L
    val context: LoggerContext = LoggerFactory.getILoggerFactory.asInstanceOf[LoggerContext]
    context.getLogger("io.gatling").setLevel(Level.INFO)

    val filterFeeder = for {
      x <- 0 until numApps
    } yield {
      Seq(Map("filter" -> filter.replace("$appNum", x.toString)))
    }
    print(s"filterFeeder: $filterFeeder")
    val feeder = Iterator.continually(filterFeeder.flatten).flatten
    val endSecs = startSecs + 3 * 60 * 60 // 3hrs

    val httpConfig = http.baseUrl(s"$baseUrl/")
    val baseChecks: Seq[HttpCheck] = Seq(status is 200, jsonPath("$.status") is "success")
    val responseChecks: Seq[HttpCheck] =
      if (expectNonEmptyResult) baseChecks :+ (jsonPath("$.data[*]").count.gte(1): HttpCheck)
      else baseChecks
    def labelValuesRequest(requestName: String) =
      http(requestName)
        .get(s"api/v1/label/values")
        .queryParam("filter", "#{filter}")
        .queryParam("start", startSecs)
        .queryParam("end", endSecs)
        .queryParam("labels", labelName)
        .check(responseChecks: _*)

    // Silent requests are excluded from the stats and reports
    val warmupScenario =
      scenario(s"Warmup-$queryName")
        .feed(feeder)
        .exec(labelValuesRequest("warmup_label_values").silent)

    val labelValuesScenario =
      scenario(s"LabelValues-$queryName")
        .feed(feeder)
        .exec(labelValuesRequest("label_values"))

    // The measured scenario starts only after all warmup users have completed
    setUp(
      warmupScenario.inject(
        rampUsersPerSec(1).to(numUsers).during(warmupRampDuration),
        constantUsersPerSec(numUsers).during(warmupHoldDuration)
      ).andThen(
        labelValuesScenario.inject(
          constantUsersPerSec(numUsers).during(testDuration)
        )
      )
    ).protocols(httpConfig.shareConnections)
  }
}

class MetricNamesLabelValuesSimulation extends LabelValuesSimulation {
  override val queryName = "MetricNames"
  override val labelName = "_metric_"
  override val filter = "_ws_=demo,_ns_=App-$appNum"
  override val numUsers = 50
  runLoadTest()
}

class InstanceLabelValuesSimulation extends LabelValuesSimulation {
  override val queryName = "Instance"
  override val labelName = "instance"
  override val filter = "_ws_=demo"
  override val numUsers = 100
  runLoadTest()
}

class ZeroResultLabelValuesSimulation extends LabelValuesSimulation {
  override val queryName = "ZeroResult"
  override val labelName = "host"
  override val filter = "_ws_=demo,_ns_=does_not_exist,_metric_=does_not_exist"
  override val numUsers = 50
  override val expectNonEmptyResult = false
  runLoadTest()
}
