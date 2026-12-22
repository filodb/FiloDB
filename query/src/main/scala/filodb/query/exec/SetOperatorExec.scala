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
import filodb.query._
import filodb.query.BinaryOperator.{LAND, LOR, LUnless}

/**
  * Set operator between results of lhs and rhs plan.
  *
  * This ExecPlan accepts two sets of RangeVectors lhs and rhs from child plans.
  * It then does a join of the RangeVectors based on the fields of their keys as
  * dictated by `on` or `ignoring` fields passed as params.
  *
  * Joins can be Many-to-Many.
  *
  * @param lhs ExecPlan that will return results of LHS expression
  * @param rhs ExecPlan that will return results of RHS expression
  * @param binaryOp the binary operator
  * @param on fields from range vector keys to include while performing the join
  * @param ignoring fields from range vector keys to exclude while performing the join
  */
final case class SetOperatorExec(queryContext: QueryContext,
                                 dispatcher: PlanDispatcher,
                                 lhs: Seq[ExecPlan],
                                 rhs: Seq[ExecPlan],
                                 binaryOp: BinaryOperator,
                                 on: Option[Seq[String]],
                                 ignoring: Seq[String],
                                 metricColumn: String,
                                 outputRvRange: Option[RvRange]) extends NonLeafExecPlan with BinaryJoinLikeExec {

  def children: Seq[ExecPlan] = lhs ++ rhs

  protected def args: String = s"binaryOp=$binaryOp, on=$on, ignoring=$ignoring"

  protected def composeStreaming(childResponses: Observable[(Observable[RangeVector], Int)],
                                 schemas: Observable[(ResultSchema, Int)],
                                 querySession: QuerySession): Observable[RangeVector] = ???

  protected[exec] def compose(childResponses: Observable[(QueryResult, Int)],
                              firstSchema: Task[ResultSchema],
                              querySession: QuerySession): Observable[RangeVector] = {
    val span = Kamon.currentSpan()
    val taskOfResults = childResponses.map {
      case (QueryResult(_, schema, result, _, _, _, _), i) => (schema, result, i)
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
        // Resp is segregated based on index of child plans
        val lhsRvs = resp.filter(_._3 < lhs.size).flatMap(_._2)
        val rhsResp = resp.filter(_._3 >= lhs.size)
        val rhsRvs = rhsResp.flatMap(_._2)

        val results: Iterator[RangeVector] = binaryOp match {
          case LAND => val rhsSchema = if (rhsResp.nonEmpty) rhsResp.head._1 else ResultSchema.empty
            setOpAnd(lhsRvs, rhsRvs, rhsSchema, querySession)
          case LOR => setOpOr(lhsRvs, rhsRvs)
          case LUnless => setOpUnless(lhsRvs, rhsRvs)
          case _ => throw new IllegalArgumentException("requirement failed: Only and, or and unless are supported ")
        }
        // check for timeout after dealing with metadata, before dealing with numbers
        querySession.qContext.checkQueryTimeout(this.getClass.getName)
        Observable.fromIteratorUnsafe(results)
      } finally {
        // Adding CPU time here since dealing with metadata join is not insignificant
        querySession.queryStats.getCpuNanosCounter(Nil).addAndGet(Utils.currentThreadCpuTimeNanos - startNs)
      }
    }
    Observable.fromTask(taskOfResults).flatten
  }



  /***
    * Returns true when range vector does not have any values
    */
  private[exec] def isEmpty(rv: RangeVector, schema: ResultSchema) = {
    if (schema.isHistogram) rv.rows().forall(_.getHistogram(1).numBuckets == 0)
    else rv.rows().forall(x => java.lang.Double.isNaN(x.getDouble(1)))
  }

  // TODO: Note that these SetOperations don't work well with histograms
  //  Check behavior in prometheus and accordingly implement

  /***
   * Add LHS range vector in result which have matching join keys in RHS.
   * LHS row should only be added if corresponding row exists in RHS
   */
  // scalastyle:off method.length
  private[exec] def setOpAnd(lhsRvs: List[RangeVector], rhsRvs: List[RangeVector],
                       rhsSchema: ResultSchema, querySession: QuerySession): Iterator[RangeVector] = {

    lazy val builder = SerializedRangeVector.newBuilder()
    lazy val recSchema = SerializedRangeVector.toSchema(rhsSchema.columns, rhsSchema.brSchemas)
    lazy val execPlanName = queryWithPlanName(queryContext)
    val mappedRhsRvs = rhsRvs.map {
      case srv: SerializableRangeVector  => srv
      case rv: RangeVector               => SerializedRangeVector.apply(rv, builder,
                                            recSchema, execPlanName, querySession.queryStats)
    }

    val result = new mutable.HashMap[Map[Utf8Str, Utf8Str], JoinKeyGroup]()
    val rhsMap = new mutable.HashMap[Map[Utf8Str, Utf8Str], RangeVector]()

    val period = lhsRvs.headOption.flatMap(_.outputRange)

    mappedRhsRvs.foreach { rv =>
      val jk = joinKeys(rv.key)
      // Don't add range vector if it contains no rows
      // TODO: isEmpty is expensive and iterates all the rows, we need a performant implementation, we may very well not
      //  keep this check and it will do less iterations in case where we dont have several empty Range vectors
      if (!isEmpty(rv, rhsSchema)) {
        // When spread changes, we need to account for multiple Range Vectors with same key coming from different shards
        // Each of these range vectors would contain data for different time ranges
        rhsMap.get(jk) match {
          case Some(resVal) =>
            if (resVal.key.labelValues == rv.key.labelValues) {
              rhsMap.put(jk, StitchRvsExec.stitch(rv, resVal, outputRvRange) )
            } else {
              // TODO: Is it ok to overwrite the rhs of multiple RVs match the joinKey
              //  Consider the case where two Range vectors match the join key and one of them has a non NaN value while
              //  while other one has a NaN value for a given time step and the one with a non NaN value is the final RV
              //  in the map. When we run this logic
              //    val res = if (rhsRow.getDouble(1).isNaN) Double.NaN else lhsRow.getDouble(1) the rhs is not NaN and
              //  assuming LHS is non NaN too, we will have a result for that given timestep but one of trhe matching
              //  RHS timeseries for that time is NaN. Test this case with prometheus and revisit
              rhsMap.put(jk, rv)
            }
          case None => rhsMap.put(jk, rv)
        }
      }
    }

    lhsRvs.foreach { lhs =>
      val jk = joinKeys(lhs.key)
      // Add range vectors from lhs which are present in lhs and rhs both or when jk is empty
      rhsMap.get(jk).foreach { rhs =>
        // If the same LHS series is already in the result, stitch it with this one: this happens when spread
        // changes and the same time series comes from two different shards
        result.getOrElseUpdate(jk, new JoinKeyGroup).upsert(lhs) { existing =>
          val lhsStitched = existing.map(StitchRvsExec.stitch(lhs, _, outputRvRange)).getOrElse(lhs)
          IteratorBackedRangeVector(lhs.key, andRows(lhsStitched.rows(), rhs.rows()), period)
        }
      }
    }
    result.valuesIterator.flatMap(_.rangeVectors)
  }
  // scalastyle:on method.length

  // LHS row should not be added to result if corresponding RHS row does not exist
  private def andRows(lhsRows: RangeVectorCursor, rhsRows: RangeVectorCursor): RangeVectorCursor = {
    new RangeVectorCursor {
      val cur = new TransientRow()
      override def hasNext: Boolean = lhsRows.hasNext && rhsRows.hasNext
      override def next(): RowReader = {
        val lhsRow = lhsRows.next()
        val rhsRow = rhsRows.next()
        val res = if (java.lang.Double.isNaN(rhsRow.getDouble(1))) Double.NaN else lhsRow.getDouble(1)
        cur.setValues(lhsRow.getLong(0), res)
        cur
      }
      override def close(): Unit = {
        lhsRows.close()
        rhsRows.close()
      }
    }
  }


  //scalastyle:off method.length
  /***
   * Add all LHS range vector in result. From RHS only only add the range vectors which have join key not
   * present in result
   */
  private def setOpOr(lhsRvs: List[RangeVector]
                      , rhsRvs: List[RangeVector]): Iterator[RangeVector] = {

    val lhsResult = groupAndStitchRangeVectors(lhsRvs)
    val rhsResult = groupAndStitchRangeVectors(rhsRvs)
    // All lhsResults should be considered
    // All rhsResults whose joinKey is not present in lhsResults should be considered
    // While iterating all lhs rangevectors for a time instant where none of the lhs range vectors are having a value
    // all RHS range vectors for that time instant having a matching join key will have a value in o/p

    //lhsResult.valuesIterator.map(_.toIterator).flatten ++ rhsResult.valuesIterator.map(_.toIterator).flatten

    // Create a Map of join key as key and value is a two tuple where _1 is all LHS Rvs for the join key and _2
    // are all RHS Rvs for that same join key

    case class OrSetOpIteratorWrapper(lhs: Seq[RangeVector], rhs: Seq[RangeVector]) {
      // Has a side effect where LHS are consumed first and a bit is set to indicate the time instant where there
      // is at least one non Nan value. the rhs values are then iterated over and emitted only where the given timestep
      // has no value in any of the LHS timeseries
      assert(outputRvRange.isDefined, "Expected to see a non null outputRvRange")
      val (start, end, step) = (outputRvRange.get.startMs, outputRvRange.get.endMs, outputRvRange.get.stepMs)
      // 64 bits in one word (long), 1 bit per step
      assert(start == end || step > 0, "Expected to see a non 0 step size when start and end are not same")
      val wordsRequired = if (start == end) 1 else ((((end - start) / step) >> 6) + 1).toInt
      val bitSet = new mutable.BitSet(wordsRequired)

      def joined(): Seq[RangeVector] = {
        val lhsRvs: Seq[RangeVector] = lhs.map(x => {
          var idx = 0
          val rows = x.rows()
          val rowsCursor: RangeVectorCursor = new RangeVectorCursor {
            val cur = new TransientRow()

            override def hasNext: Boolean = rows.hasNext

            override def next(): RowReader = {
              val reader = rows.next()
              // TODO: What is the expected behavior for Histograms?
              val value = reader.getDouble(1)
              val res = if (java.lang.Double.isNaN(value)) {
                Double.NaN
              } else {
                bitSet += idx
                value
              }
              idx += 1
              cur.setValues(reader.getLong(0), res)
              cur
            }

            override def close(): Unit = {
              rows.close()
            }
          }
          IteratorBackedRangeVector(x.key, rowsCursor, x.outputRange)
        })

        val rhsRvs: Seq[RangeVector] = rhs.map(x => {
          var idx = 0
          val rows = x.rows()
          val rowsCursor: RangeVectorCursor = new RangeVectorCursor {
            val cur = new TransientRow()

            override def hasNext: Boolean = rows.hasNext

            override def next(): RowReader = {
              val reader = rows.next()
              // TODO: What is the expected behavior for Histograms?
              val res = if (bitSet.contains(idx)) {
                Double.NaN
              } else {
                reader.getDouble(1)
              }
              idx += 1
              cur.setValues(reader.getLong(0), res)
              cur
            }

            override def close(): Unit = {
              rows.close()
            }
          }
          IteratorBackedRangeVector(x.key, rowsCursor, x.outputRange)
        })

        // Labels of each range vector are decoded once
        val mergedGroupedRvs = new mutable.LinkedHashMap[Map[Utf8Str, Utf8Str], List[RangeVector]]()
        lhsRvs.foreach { rv =>
          val key = rv.key.labelValues
          mergedGroupedRvs.put(key, rv :: mergedGroupedRvs.getOrElse(key, Nil))
        }

        // Dedupe the LHS and RHS rvs by keys, if same key is found for multiple RVs, stitch them
        // For e.g sum(foo{}) OR sum(bar{}), both have empty RV Key, we want them to return one RV
        // instead of two both with empty RV Keys
        val unmatchedRhsRvs = new ArrayBuffer[RangeVector]()
        rhsRvs.foreach { rv =>
          val key = rv.key.labelValues
          mergedGroupedRvs.get(key) match {
            case Some(lhsRvs)   => mergedGroupedRvs.put(key, rv :: lhsRvs)
            case None           => unmatchedRhsRvs += rv
          }
        }

        mergedGroupedRvs.iterator.map {
          case (_, rv :: Nil)   => rv
          case (key, rvs)       => IteratorBackedRangeVector(CustomRangeVectorKey(key),
                                        StitchRvsExec.merge(rvs.reverse.map(_.rows()), outputRvRange),
                                        outputRvRange)
        }.toSeq ++ unmatchedRhsRvs
      }
    }


    lhsResult.iterator.flatMap { case (jk, lhs) =>
      rhsResult.get(jk) match {
        // Case where only lhs rvs are present but no matching Rvs on rhs, just return the lhs
        case None      => lhs.rangeVectors
        // More involved case where the there will be a value for a time instant for rhs ONLY IF ALL rvs on lhs have
        // no value defined for that time instant
        case Some(rhs) => OrSetOpIteratorWrapper(lhs.rangeVectors.toSeq, rhs.rangeVectors.toSeq).joined()
      }
    } ++ rhsResult.iterator.collect {
      // Case where only rhs rvs are present but no matching Rvs on lhs, just return the rhs
      case (jk, rhs) if !lhsResult.contains(jk) => rhs.rangeVectors
    }.flatten
  }
  //scalastyle:on method.length

  /**
   * Takes a List of rangevectors and groups them in Map grouped by the join key, if the Range vector with same labels
   * is encountered multiple times (possibly diuring spread change), the two range vectors will be deduplicated by
   * stitching
   *
   * @param rangeVectors List of range vectors
   * @return Map grouped by the joinKey and the value is a list of range vectors sharing the same join key
   */
  private def groupAndStitchRangeVectors(rangeVectors: List[RangeVector]):
    mutable.HashMap[Map[Utf8Str, Utf8Str], JoinKeyGroup] = {
    val results = new mutable.HashMap[Map[Utf8Str, Utf8Str], JoinKeyGroup]()
    rangeVectors.foreach { rv =>
      results.getOrElseUpdate(joinKeys(rv.key), new JoinKeyGroup).upsert(rv) { existing =>
        existing.map(StitchRvsExec.stitch(rv, _, outputRvRange)).getOrElse(rv)
      }
    }
    results
  }

  /***
   * Return LHS range vector which have join keys not present in RHS
   */
  private[exec] def setOpUnless(lhsRvs: List[RangeVector],
                          rhsRvs: List[RangeVector]): Iterator[RangeVector] = {

    val rhsKeysSet = new mutable.HashSet[Map[Utf8Str, Utf8Str]]()
    rhsRvs.foreach { rv =>
      val jk = joinKeys(rv.key)
      rhsKeysSet += jk
    }
    // Add range vectors which are not present in rhs

    val result = new mutable.HashMap[Map[Utf8Str, Utf8Str], JoinKeyGroup]()
    lhsRvs.foreach { lhs =>
      val jk = joinKeys(lhs.key)
      if (!rhsKeysSet.contains(jk)) {
        result.getOrElseUpdate(jk, new JoinKeyGroup).upsert(lhs) { existing =>
          existing.map(StitchRvsExec.stitch(lhs, _, outputRvRange)).getOrElse(lhs)
        }
      }
    }
    result.valuesIterator.flatMap(_.rangeVectors)
  }

}

/**
 * Range vectors sharing a join key, one per distinct set of labels.
 *
 * Range vectors with the same labels are only expected when spread changes and the same time series comes from two
 * different shards, but many range vectors with different labels share a join key with a coarse on(...) or
 * ignoring(...). Labels are matched with a hash map rather than by scanning the group, which would be quadratic in
 * the group size. Most groups hold a single range vector, so the map is only created once a range vector with
 * different labels joins the group, since decoding all labels of a binary record backed key is expensive.
 * The map holds the range vectors themselves, in insertion order, to avoid boxing an index per entry.
 */
private[exec] final class JoinKeyGroup {
  // The only range vector in the group, until one with different labels joins it
  private var single: Option[RangeVector] = None
  private var byLabels: Option[mutable.LinkedHashMap[Map[Utf8Str, Utf8Str], RangeVector]] = None

  /**
   * Adds a range vector computed from the range vector already in the group with the same labels as `rv`, if any.
   * The computed range vector must have the same labels as `rv`.
   */
  def upsert(rv: RangeVector)(compute: Option[RangeVector] => RangeVector): Unit = byLabels match {
    case Some(map) =>
      val labels = rv.key.labelValues
      map.update(labels, compute(map.get(labels)))
    case None => single match {
      case None => single = Some(compute(None))
      case Some(existing) =>
        val labels = rv.key.labelValues
        val existingLabels = existing.key.labelValues
        if (labels == existingLabels) {
          single = Some(compute(single))
        } else {
          val map = new mutable.LinkedHashMap[Map[Utf8Str, Utf8Str], RangeVector]()
          map.put(existingLabels, existing)
          map.put(labels, compute(None))
          byLabels = Some(map)
          single = None
        }
    }
  }

  def rangeVectors: Iterator[RangeVector] = byLabels match {
    case Some(map) => map.valuesIterator
    case None      => single.iterator
  }
}
