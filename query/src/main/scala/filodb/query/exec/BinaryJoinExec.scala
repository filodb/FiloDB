package filodb.query.exec

import java.util.concurrent.TimeUnit

import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer

import kamon.Kamon
import monix.eval.Task
import monix.reactive.Observable

import filodb.core.Utils
import filodb.core.metrics.FilodbMetrics
import filodb.core.query._
import filodb.memory.format.{RowReader, ZeroCopyUTF8String => Utf8Str}
import filodb.memory.format.ZeroCopyUTF8String._
import filodb.query._
import filodb.query.Query.qLogger
import filodb.query.exec.binaryOp.BinaryOperatorFunction


trait BinaryJoinLikeExec {
  val lhs: Seq[ExecPlan]
  val rhs: Seq[ExecPlan]
  val on: Option[Seq[String]]
  val ignoring: Seq[String]   // TODO: Should this be an option too?
  val metricColumn: String

  require(on == None || ignoring == Nil, "Cannot specify both 'on' and 'ignoring' clause")
  require(on.map(!_.contains(metricColumn)).getOrElse(true), "On cannot contain metric name")

  lazy val onLabels: Option[Set[Utf8Str]] = on.map(_.map(Utf8Str(_)).toSet)
  val ignoringLabels = ignoring.map(Utf8Str(_)).toSet
  val ignoringLabelsForJoin = ignoringLabels + metricColumn.utf8

  // Arrays rather than Sets: clauses typically name a handful of labels, which RangeVectorKey.selectLabels
  // matches by a linear scan directly against the binary key
  @transient protected lazy val onLabelsArr: Array[Utf8Str] = onLabels.map(_.toArray).getOrElse(Array.empty)
  @transient protected lazy val ignoringLabelsArr: Array[Utf8Str] = ignoringLabels.toArray
  @transient protected lazy val ignoringLabelsForJoinArr: Array[Utf8Str] = ignoringLabelsForJoin.toArray

  /**
   * Labels the two sides are matched on. Uses selectLabels, which for binary record backed keys decodes only the
   * selected labels, rather than decoding all labels with labelValues and then filtering.
   */
  def joinKeys(rvk: RangeVectorKey): Map[Utf8Str, Utf8Str] =
    if (on.isDefined) rvk.selectLabels(onLabelsArr, include = true)
    else rvk.selectLabels(ignoringLabelsForJoinArr, include = false)
}
/**
  * Binary join operator between results of lhs and rhs plan.
  *
  * This ExecPlan accepts two sets of RangeVectors lhs and rhs from child plans.
  * It then does a join of the RangeVectors based on the fields of their keys as
  * dictated by `on` or `ignoring` fields passed as params.
  *
  * Joins can be one-to-one or one-to-many. One-to-One is currently supported using a hash based join.
  *
  * The performance is going to be not-so-optimal since it will involve moving possibly lots of matching range vector
  * data across machines. Histogram based joins can and will be optimized by co-location of bucket, count and sum
  * data and will be joined close to the source using another "HistogramBinaryJoinExec" exec plan.
  *
  * @param lhs ExecPlan that will return results of LHS expression
  * @param rhs ExecPlan that will return results of RHS expression
  * @param binaryOp the binary operator
  * @param cardinality the cardinality of the join relationship as a hint
  * @param on fields from range vector keys to include while performing the join
  * @param ignoring fields from range vector keys to exclude while performing the join
  * @param include labels specified in group_left/group_right to be included from one side
  */
final case class BinaryJoinExec(queryContext: QueryContext,
                                dispatcher: PlanDispatcher,
                                lhs: Seq[ExecPlan],
                                rhs: Seq[ExecPlan],
                                binaryOp: BinaryOperator,
                                cardinality: Cardinality,
                                on: Option[Seq[String]],
                                ignoring: Seq[String],
                                include: Seq[String],
                                metricColumn: String,
                                outputRvRange: Option[RvRange]) extends NonLeafExecPlan with BinaryJoinLikeExec {

  import BinaryJoinExec._

  require(cardinality != Cardinality.ManyToMany,
    "Many To Many cardinality is not supported for BinaryJoinExec")

  // if onLabels is non-empty, we are doing matching based on on-label, otherwise we are
  // doing matching based on ignoringLabels even if it is empty

  def children: Seq[ExecPlan] = lhs ++ rhs

  @transient private lazy val binFunc = BinaryOperatorFunction.factoryMethod(binaryOp)
  @transient private lazy val isMathOperator = binaryOp.isInstanceOf[MathOperator]
  @transient private lazy val metricColumnArr: Array[Utf8Str] = Array(Utf8Str(metricColumn))
  @transient private lazy val includeLabelsArr: Array[Utf8Str] = include.distinct.map(Utf8Str(_)).toArray

  private def oneSideRv(rv: RangeVector): OneSideRv = {
    val baseToDrop = if (isMathOperator) metricColumnArr else Array.empty[Utf8Str]
    val includeLabels =
      if (cardinality == Cardinality.OneToOne) Array.empty[Utf8Str] else includeLabelsArr
    new OneSideRv(rv, includeLabels, baseToDrop)
  }

  protected def args: String = s"binaryOp=$binaryOp, on=$on, ignoring=$ignoring"

  protected def composeStreaming(childResponses: Observable[(Observable[RangeVector], Int)],
                                 schemas: Observable[(ResultSchema, Int)],
                                 querySession: QuerySession): Observable[RangeVector] = ???

  //scalastyle:off method.length
  protected[exec] def compose(childResponses: Observable[(QueryResult, Int)],
                              firstSchema: Task[ResultSchema],
                              querySession: QuerySession): Observable[RangeVector] = {
    val span = Kamon.currentSpan()
    val taskOfResults = childResponses.map {
      tuple : (QueryResult, Int) => {
        val result : Seq[RangeVector] = tuple._1.result
        val joinQueryEnforcedCardinalityLimit = queryContext.plannerParams.enforcedLimits.joinQueryCardinality
        if (result.size > joinQueryEnforcedCardinalityLimit && cardinality == Cardinality.OneToOne) {
          val msg = s"Exceeded enforced binary join input cardinality limit ${joinQueryEnforcedCardinalityLimit}," +
            s" encountered input cardinality ${result.size}"
          val logline = queryContext.getQueryLogLine(msg)
          qLogger.warn(logline)
          throw QueryLimitException(s"The join in this query has input cardinality of ${result.size} which" +
            s" is more than limit of ${queryContext.plannerParams.enforcedLimits.joinQueryCardinality}." +
            s" Try applying more filters or reduce time range.", queryContext.queryId)
        }
        val joinQueryWarnCardinalityLimit = queryContext.plannerParams.warnLimits.joinQueryCardinality
        if (result.size > joinQueryWarnCardinalityLimit && cardinality == Cardinality.OneToOne) {
          querySession.warnings.updateJoinQueryCardinality(result.size)
          qLogger.info(queryContext.getQueryLogLine(
            s"Exceeded warning binary join input cardinality limit=${joinQueryWarnCardinalityLimit}, " +
              s" encountered input cardinality ${result.size}"
          ))
        }
        (result, tuple._2)
      }
    }.toListL.map { resp =>
      val startNs = Utils.currentThreadCpuTimeNanos
      try {
        span.mark("binary-join-child-results-available")
        FilodbMetrics.timeHistogram("query-execute-time-elapsed-step1-child-results-available", TimeUnit.MILLISECONDS,
          Map("plan" -> getClass.getSimpleName))
          .record(Math.max(0, System.currentTimeMillis - queryContext.submitTime))
        // NOTE: We can't require this any more, as multischema queries may result in not a QueryResult if the
        //       filter returns empty results.  The reason is that the schema will be undefined.
        // require(resp.size == lhs.size + rhs.size, "Did not get sufficient responses for LHS and RHS")
        val numLhs = lhs.size
        val lhsRvs = new ArrayBuffer[RangeVector]()
        val rhsRvs = new ArrayBuffer[RangeVector]()
        resp.foreach { case (rvs, i) => if (i < numLhs) lhsRvs ++= rvs else rhsRvs ++= rvs }
        // figure out which side is the "one" side
        val (oneSide, otherSide, lhsIsOneSide) =
          if (cardinality == Cardinality.OneToMany) (lhsRvs, rhsRvs, true)
          else (rhsRvs, lhsRvs, false)
        val period = oneSide.headOption.flatMap(_.outputRange)
        // load "one" side keys in a hashmap
        val oneSideMap = new mutable.HashMap[Map[Utf8Str, Utf8Str], OneSideRv](hashMapCapacity(oneSide.size),
                                                                                mutable.HashMap.defaultLoadFactor)
        oneSide.foreach { rv =>
          val jk = joinKeys(rv.key)
          // When spread changes, we need to account for multiple Range Vectors
          // with same key coming from different shards
          // Each of these range vectors would contain data for different time ranges
          oneSideMap.get(jk) match {
            case Some(dupe) =>
              val rvDupe = dupe.rv
              if (rv.key.labelValues == rvDupe.key.labelValues) {
                // same labels, so the include labels of the existing entry still apply
                oneSideMap.put(jk, dupe.withRv(StitchRvsExec.stitch(rv, rvDupe, outputRvRange)))
              } else {
                throw new BadQueryException(s"Cardinality $cardinality was used, but many found instead of one " +
                  s"for $jk. ${rvDupe.key.labelValues} and ${rv.key.labelValues} were the violating keys on many side")
              }
            case None =>
              oneSideMap.put(jk, oneSideRv(rv))
          }
        }
        // keep a hashset of result range vector keys to help ensure uniqueness of result range vectors
        val results = new mutable.HashMap[RangeVectorKey, ResultVal](hashMapCapacity(otherSide.size),
                                                                    mutable.HashMap.defaultLoadFactor)
        // iterate across the the "other" side which could be one or many and perform the binary operation
        otherSide.foreach { rvOther =>
          val jk = joinKeys(rvOther.key)
          oneSideMap.get(jk).foreach { one =>
            val rvOne = one.rv
            val resKey = resultKey(jk, one, rvOther.key)
            val rvOtherCorrect = results.get(resKey) match {
              case Some(resVal) =>
                if (resVal.stitchedOtherSide.key.labelValues == rvOther.key.labelValues) {
                  StitchRvsExec.stitch(rvOther, resVal.stitchedOtherSide, outputRvRange)
                } else {
                  throw new BadQueryException(s"Non-unique result vectors " +
                    s"${resVal.stitchedOtherSide.key.labelValues} and ${rvOther.key.labelValues} found for " +
                    s"$resKey . Use grouping to create unique matching")
                }
              case None =>
                rvOther
            }

            // OneToOne cardinality case is already handled. this condition handles OneToMany case
            if (results.size >= queryContext.plannerParams.enforcedLimits.joinQueryCardinality)
              throw new QueryLimitException(s"The result of this join query has cardinality ${results.size} and has " +
                s"reached the limit of ${queryContext.plannerParams.enforcedLimits.joinQueryCardinality}. " +
                s"Try applying more filters.", queryContext.queryId)

            val res = if (lhsIsOneSide) binOp(rvOne.rows(), rvOtherCorrect.rows())
            else binOp(rvOtherCorrect.rows(), rvOne.rows())
            results.put(resKey, ResultVal(IteratorBackedRangeVector(resKey, res, period), rvOtherCorrect))
          }
        }
        // check for timeout after dealing with metadata, before dealing with numbers
        querySession.qContext.checkQueryTimeout(this.getClass.getName)
        Observable.fromIterable(results.values.view.map(_.resultRv))
      } finally {
        // Adding CPU time here since dealing with metadata join is not insignificant
        querySession.queryStats.getCpuNanosCounter(Nil).addAndGet(Utils.currentThreadCpuTimeNanos - startNs)
      }
    }
    Observable.fromTask(taskOfResults).flatten
  }

  private def hashMapCapacity(numEntries: Int): Int =
    Math.max(16, (numEntries / mutable.HashMap.defaultLoadFactor).toInt + 1)

  /**
   * Key of the result range vector, starting from the labels of otherSideKey, which could be the "many" side or
   * the "one" side.
   *
   * @param joinKey the join key of the other side range vector, i.e. joinKeys(otherSideKey)
   */
  private def resultKey(joinKey: Map[Utf8Str, Utf8Str],
                        oneSide: OneSideRv,
                        otherSideKey: RangeVectorKey): RangeVectorKey = {
    val result = cardinality match {
      case Cardinality.OneToOne =>
        // With on(), retain only the on labels; since on cannot contain the metric name, this is the join key.
        // With ignoring(), drop the ignoring labels, and also the metric name for math operators; for math operators
        // this again is the join key, which already excludes the ignoring labels and the metric name.
        if (on.isDefined || isMathOperator) joinKey
        else otherSideKey.selectLabels(ignoringLabelsArr, include = false)
      case Cardinality.OneToMany | Cardinality.ManyToOne =>
        // For group_left/group_right the result has all labels of the many side, except the metric name for math
        // operators, with the include labels taken from the one side
        val manySideLabels =
          if (oneSide.includeToDrop.isEmpty) otherSideKey.labelValues
          else otherSideKey.selectLabels(oneSide.includeToDrop, include = false)
        if (oneSide.includeToAdd.isEmpty) manySideLabels else manySideLabels ++ oneSide.includeToAdd
      case _ =>
        if (isMathOperator) otherSideKey.selectLabels(metricColumnArr, include = false) else otherSideKey.labelValues
    }
    CustomRangeVectorKey(result)
  }

  private def binOp(lhsRows: RangeVectorCursor,
                    rhsRows: RangeVectorCursor): RangeVectorCursor = {
    val binFunc = this.binFunc
    new RangeVectorCursor {
      val cur = new TransientRow()
      override def hasNext: Boolean = lhsRows.hasNext && rhsRows.hasNext
      override def next(): RowReader = {
        val lhsRow = lhsRows.next()
        val rhsRow = rhsRows.next()
        cur.setValues(lhsRow.getLong(0), binFunc.calculate(lhsRow.getDouble(1), rhsRow.getDouble(1)))
        cur
      }

      override def close(): Unit = {
        lhsRows.close()
        rhsRows.close()
      }
    }
  }

}

object BinaryJoinExec {
  /**
   * A range vector of the "one" side of the join.
   *
   * The include labels are decoded lazily, once per "one" side range vector on its first match rather than once per
   * match, so that "one" side range vectors that never match anything pay nothing.
   *
   * @param includeLabels group_left/group_right labels; empty for one-to-one joins
   * @param baseToDrop    labels to always drop from the "many" side key: the metric name for math operators
   */
  private final class OneSideRv(val rv: RangeVector,
                                includeLabels: Array[Utf8Str],
                                baseToDrop: Array[Utf8Str]) {
    private lazy val included: Map[Utf8Str, Utf8Str] =
      if (includeLabels.isEmpty) Map.empty else rv.key.selectLabels(includeLabels, include = true)

    /**
     * Labels to drop from the "many" side key when computing the result key: the metric name for math operators,
     * and the group_left/group_right labels present on this range vector
     */
    lazy val includeToDrop: Array[Utf8Str] =
      if (included.isEmpty) baseToDrop else baseToDrop ++ included.keys

    /**
     * group_left/group_right labels with non empty values on this range vector, to be added to the result key.
     * If label value is empty do not propagate to result and also delete from result.
     */
    lazy val includeToAdd: Map[Utf8Str, Utf8Str] = included.filter(_._2.numBytes > 0)

    /** Same labels, so the include labels still apply; only called while building the map, before any match */
    def withRv(newRv: RangeVector): OneSideRv = new OneSideRv(newRv, includeLabels, baseToDrop)
  }

  private final case class ResultVal(resultRv: RangeVector, stitchedOtherSide: RangeVector)
}
