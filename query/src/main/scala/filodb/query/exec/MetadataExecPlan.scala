package filodb.query.exec

import scala.collection.mutable

import com.typesafe.scalalogging.StrictLogging
import monix.eval.Task
import monix.execution.Scheduler
import monix.reactive.Observable
import org.apache.datasketches.cpc.{CpcSketch, CpcUnion}

import filodb.core.{DatasetRef, GlobalConfig}
import filodb.core.binaryrecord2.{BinaryRecordRowReader, MapItemConsumer}
import filodb.core.memstore.{TimeSeriesMemStore, TimeSeriesStore}
import filodb.core.memstore.ratelimit.CardinalityStore
import filodb.core.metadata.Column.ColumnType
import filodb.core.metadata.Column.ColumnType.{MapColumn, StringColumn}
import filodb.core.query._
import filodb.core.query.NoCloseCursor.NoCloseCursor
import filodb.core.store.ChunkSource
import filodb.memory.{UTF8StringMedium, UTF8StringShort}
import filodb.memory.format._
import filodb.memory.format.ZeroCopyUTF8String._
import filodb.query._
import filodb.query.Query.qLogger
import filodb.query.exec.TsCardExec.MAX_RESULT_SIZE

trait MetadataExecPlan

trait MetadataDistConcatExec extends NonLeafExecPlan with MetadataExecPlan {

  require(children.nonEmpty)

  override def enforceSampleLimit: Boolean = false

  /**
   * Args to use for the ExecPlan for printTree purposes only.
   * DO NOT change to a val. Increases heap usage.
   */
  override protected def args: String = ""

  protected def composeStreaming(childResponses: Observable[(Observable[RangeVector], Int)],
                                 schemas: Observable[(ResultSchema, Int)],
                                 querySession: QuerySession): Observable[RangeVector] = ???

  /**
    * Compose the sub-query/leaf results here.
    */
  protected def compose(childResponses: Observable[(QueryResult, Int)],
                        firstSchema: Task[ResultSchema],
                        querySession: QuerySession): Observable[RangeVector] = {
    qLogger.debug(s"NonLeafMetadataExecPlan: Concatenating results")
    val taskOfResults = childResponses.map(_._1.result).toListL.map { resp =>
      val metadataResult = scala.collection.mutable.Set.empty[Map[ZeroCopyUTF8String, ZeroCopyUTF8String]]
      resp.filter(_.nonEmpty).foreach { rv =>
        metadataResult ++= rv.head.rows().map { rowReader =>
          val binaryRowReader = rowReader.asInstanceOf[BinaryRecordRowReader]
          rv.head match {
            case srv: SerializedRangeVector =>
              srv.schema.toStringPairs(binaryRowReader.recordBase, binaryRowReader.recordOffset)
                .map (pair => pair._1.utf8 -> pair._2.utf8).toMap
            case srv: ArrowSerializedRangeVector =>
              srv.schema.toStringPairs(binaryRowReader.recordBase, binaryRowReader.recordOffset)
                .map (pair => pair._1.utf8 -> pair._2.utf8).toMap
            case _ => throw new UnsupportedOperationException("Metadata query currently needs SRV results")
          }
        }
      }
      IteratorBackedRangeVector(new CustomRangeVectorKey(Map.empty),
        UTF8MapIteratorRowReader(metadataResult.iterator), None)
    }
    Observable.fromTask(taskOfResults)
  }
}

final case class PartKeysDistConcatExec(queryContext: QueryContext,
                                        dispatcher: PlanDispatcher,
                                        children: Seq[ExecPlan]) extends MetadataDistConcatExec

/**
  * Aggregates output from TsCardExec.
  * All (group -> cardinalities) pairs are summed across children, then ranked by active
  *   cardinality (descending; ties broken by shortTerm, then group). Only the top `resultSize`
  *   groups are returned; the remaining groups (and any overflow groups reported by children)
  *   are summed into one overflow group per dataset with prefix OVERFLOW_PREFIX, emitted last.
  */
final case class TsCardReduceExec(queryContext: QueryContext,
                                  dispatcher: PlanDispatcher,
                                  children: Seq[ExecPlan],
                                  resultSize: Int = MAX_RESULT_SIZE) extends NonLeafExecPlan {
  import TsCardExec._

  override protected def args: String = ""

  private def mapFold(acc: mutable.HashMap[ZeroCopyUTF8String, CardCounts], rv: RangeVector):
      mutable.HashMap[ZeroCopyUTF8String, CardCounts] = {
    rv.rows().foreach{ r =>
      val data = RowData.fromRowReader(r)
      acc.get(data.group) match {
        case Some(counts) => acc.update(data.group, counts.add(data.counts))
        case None => acc.update(data.group, data.counts)
      }
    }
    acc
  }

  private def datasetOf(group: ZeroCopyUTF8String): String = {
    val groupArray = group.toString.split(TsCardExec.PREFIX_DELIM)
    groupArray(groupArray.length - 1)
  }

  private def isOverflowGroup(group: ZeroCopyUTF8String): Boolean =
    group.toString.split(TsCardExec.PREFIX_DELIM).dropRight(1).toSeq == CardinalityStore.OVERFLOW_PREFIX

  /**
   * Ranks the aggregated groups by active cardinality, keeps the top `resultSize`, and
   * folds everything else into per-dataset overflow groups (appended after the ranked groups).
   */
  private[exec] def topByActive(aggMap: collection.Map[ZeroCopyUTF8String, CardCounts]):
      Seq[(ZeroCopyUTF8String, CardCounts)] = {
    val (overflowGroups, regularGroups) = aggMap.toSeq.partition { case (group, _) => isOverflowGroup(group) }
    val ranked = regularGroups.sortBy { case (group, counts) => (-counts.active, -counts.shortTerm, group.toString) }
    val (kept, dropped) = ranked.splitAt(math.max(resultSize, 0))
    val overflow = mutable.LinkedHashMap[ZeroCopyUTF8String, CardCounts]()
    (overflowGroups ++ dropped).foreach { case (group, counts) =>
      val overflowGroup = prefixToGroupWithDataset(CardinalityStore.OVERFLOW_PREFIX, datasetOf(group))
      overflow.update(overflowGroup, overflow.getOrElse(overflowGroup, CardCounts(0, 0, 0)).add(counts))
    }
    kept ++ overflow.toSeq.sortBy { case (group, counts) => (-counts.active, -counts.shortTerm, group.toString) }
  }

  protected def composeStreaming(childResponses: Observable[(Observable[RangeVector], Int)],
                                 schemas: Observable[(ResultSchema, Int)],
                                 querySession: QuerySession): Observable[RangeVector] = ???

  override protected def compose(childResponses: Observable[(QueryResult, Int)],
                                 firstSchema: Task[ResultSchema],
                                 querySession: QuerySession): Observable[RangeVector] = {

    // capture the result schema of responses
    val flatMapData = childResponses.flatMap(res => {
      Observable.fromIterable(res._1.result)
    })
    val taskOfResults = flatMapData
      .foldLeftL(new mutable.HashMap[ZeroCopyUTF8String, CardCounts])((x, y) => mapFold(x, y))
      .map{ aggMap =>
        val it = topByActive(aggMap).map{ case (group, counts) =>
          CardRowReader(group, counts)
        }.iterator
        IteratorBackedRangeVector(new CustomRangeVectorKey(Map.empty), NoCloseCursor(it), None)
      }
    Observable.fromTask(taskOfResults)
  }
}

final case class LabelValuesDistConcatExec(queryContext: QueryContext,
                                           dispatcher: PlanDispatcher,
                                           children: Seq[ExecPlan]) extends MetadataDistConcatExec {
  /**
   * Compose the sub-query/leaf results here.
   */
  override final def compose(childResponses: Observable[(QueryResult, Int)],
                        firstSchema: Task[ResultSchema],
                        querySession: QuerySession): Observable[RangeVector] = {
    qLogger.debug(s"NonLeafMetadataExecPlan: Concatenating results")
    val taskOfResults = childResponses.map {
      case (QueryResult(_, schema, result, _, _, _, _), _) => (schema, result)
    }.toListL.map { resp =>
      val colType = resp.head._1.columns.head.colType
      if (colType == MapColumn) {
        val metadataResult = scala.collection.mutable.Set.empty[Map[ZeroCopyUTF8String, ZeroCopyUTF8String]]
        resp.foreach { result =>
          val rv = result._2
          metadataResult ++= transformRVs(rv.head, colType)
            .asInstanceOf[Iterator[Map[ZeroCopyUTF8String, ZeroCopyUTF8String]]]
        }
        IteratorBackedRangeVector(new CustomRangeVectorKey(Map.empty),
          UTF8MapIteratorRowReader(metadataResult.iterator), None)
      } else {
        val metadataResult = scala.collection.mutable.Set.empty[String]
        resp.foreach { result =>
          val rv = result._2
          metadataResult ++= transformRVs(rv.head, colType)
            .asInstanceOf[Iterator[String]]
        }
        IteratorBackedRangeVector(new CustomRangeVectorKey(Map.empty),
          NoCloseCursor(StringArrayRowReader(metadataResult.toSeq)), None)
      }
    }
    Observable.fromTask(taskOfResults)
  }

  private def transformRVs(rv: RangeVector, colType: ColumnType): Iterator[Any] = {
    val metadataResult = rv.rows().map { rowReader =>
      val binaryRowReader = rowReader.asInstanceOf[BinaryRecordRowReader]
      rv match {
        case srv: SerializedRangeVector if colType == MapColumn =>
          srv.schema.toStringPairs (binaryRowReader.recordBase, binaryRowReader.recordOffset)
            .map (pair => pair._1.utf8 -> pair._2.utf8).toMap
        case srv: SerializedRangeVector if colType == StringColumn =>
          srv.schema.toStringPairs (binaryRowReader.recordBase, binaryRowReader.recordOffset)
            .map (_._2).head
        case srv: ArrowSerializedRangeVector if colType == StringColumn =>
          srv.schema.toStringPairs(binaryRowReader.recordBase, binaryRowReader.recordOffset)
            .map (_._2).head
        case srv: ArrowSerializedRangeVector if colType == MapColumn =>
          srv.schema.toStringPairs(binaryRowReader.recordBase, binaryRowReader.recordOffset)
            .map (pair => pair._1.utf8 -> pair._2.utf8).toMap
        case _ => throw new UnsupportedOperationException("Metadata query currently needs SRV results")
      }
    }
    metadataResult
  }

}

final class LabelCardinalityPresenter(val funcParams: Seq[FuncArgs]  = Nil) extends RangeVectorTransformer {

  override def apply(source: Observable[RangeVector],
                     querySession: QuerySession,
                     limit: Int,
                     sourceSchema: ResultSchema,
                     paramsResponse: Seq[Observable[ScalarRangeVector]]): Observable[RangeVector] = {

    source.filter(!_.rows().isEmpty).map(rv => {
      // the sketches may be split across rows, see LabelCardinalityExecPlan.sketchRows
      val sketchMap = rv.rows().map(_.getAny(columnNo = 0).asInstanceOf[Map[ZeroCopyUTF8String, ZeroCopyUTF8String]])
        .foldLeft(Map.empty[ZeroCopyUTF8String, ZeroCopyUTF8String])(_ ++ _)
          // .view.mapValues: Scala 2.13 deprecated Map.mapValues (returns lazy view); use explicit .view first
          val sketchMapIterator = (sketchMap.view.mapValues {
            sketch => ZeroCopyUTF8String(Math.round(CpcSketch.heapify(sketch.bytes).getEstimate).toInt.toString)}.toMap
            :: Nil).iterator
      IteratorBackedRangeVector(rv.key, UTF8MapIteratorRowReader(sketchMapIterator), None)
      })
  }

  override protected[exec] def args: String = s"LabelCardinalityPresenter"
}

final case class LabelNamesDistConcatExec(queryContext: QueryContext,
                                           dispatcher: PlanDispatcher,
                                           children: Seq[ExecPlan]) extends MetadataDistConcatExec {

  override protected def composeStreaming(childResponses: Observable[(Observable[RangeVector], Int)],
                                 schemas: Observable[(ResultSchema, Int)],
                                 querySession: QuerySession): Observable[RangeVector] = ???

  /**
   * Pick first non empty result from child.
   */
  override final def compose(childResponses: Observable[(QueryResult, Int)],
                        firstSchema: Task[ResultSchema],
                        querySession: QuerySession): Observable[RangeVector] = {
    qLogger.debug(s"NonLeafMetadataExecPlan: Concatenating results")
    childResponses.map(_._1.result)
                  .filter(s => s.nonEmpty && s.head.numRows.getOrElse(1) > 0)
                  .head.map(_.head)
  }
}

trait LabelCardinalityExecPlan extends MetadataExecPlan {
  /**
   * Parameter deciding the sketch size to be used for approximating cardinality
   */
  val logK = 10

  /**
   * Max number of labels whose cardinality is returned when reading the labels of the matching part keys
   */
  val maxLabels = 200

  /**
   * Splits the label to sketch bytes entries into rows, each one map in its own record.  A record has to fit in a
   * container, and RecordSchema.consumeMapItems reads the map length as a signed short.
   */
  protected def sketchRows(sketches: collection.Map[ZeroCopyUTF8String, CpcSketch],
                           containerSize: Int): Iterator[Map[ZeroCopyUTF8String, ZeroCopyUTF8String]] = {
    val maxRowBytes = math.min(Short.MaxValue, containerSize - 64)
    val rows = mutable.ArrayBuffer(Map.empty[ZeroCopyUTF8String, ZeroCopyUTF8String])
    var rowBytes = 0
    sketches.foreach { case (label, sketch) =>
      val sketchBytes = ZeroCopyUTF8String(sketch.toByteArray)
      val entryBytes = 1 + label.numBytes + 2 + sketchBytes.numBytes // UTF8StringShort key, UTF8StringMedium value
      if (rowBytes > 0 && rowBytes + entryBytes > maxRowBytes) {
        rows += Map.empty
        rowBytes = 0
      }
      rows(rows.size - 1) = rows.last + (label -> sketchBytes)
      rowBytes += entryBytes
    }
    rows.iterator
  }
}
final case class LabelCardinalityReduceExec(queryContext: QueryContext,
                                            dispatcher: PlanDispatcher,
                                            children: Seq[ExecPlan]) extends NonLeafExecPlan
                                            with LabelCardinalityExecPlan {

  import scala.collection.mutable.{Map => MutableMap}

  protected def args: String = ""

  private def mapConsumer(sketchMap: MutableMap[ZeroCopyUTF8String, CpcSketch]) = new MapItemConsumer {
    def consume(keyBase: Any, keyOffset: Long, valueBase: Any, valueOffset: Long, index: Int): Unit = {
      val key = new ZeroCopyUTF8String(keyBase, keyOffset + 1, UTF8StringShort.numBytes(keyBase, keyOffset))
      val numBytes = UTF8StringMedium.numBytes(valueBase, valueOffset)
      val sketchBytes = ZeroCopyUTF8String(
        valueBase.asInstanceOf[Array[Byte]], valueOffset.toInt + 2 - UnsafeUtils.arayOffset, numBytes).bytes
      val newSketch = sketchMap.get(key) match {
        case Some(existing: CpcSketch) =>
          // TODO: Again, hardcoding, lgK need this needs to be configurable
          val union = new CpcUnion(logK)
          union.update(existing)
          union.update(CpcSketch.heapify(sketchBytes))
          union.getResult

        case None => CpcSketch.heapify(sketchBytes)
      }
      sketchMap += (key -> newSketch)
    }
  }

  protected def composeStreaming(childResponses: Observable[(Observable[RangeVector], Int)],
                                 schemas: Observable[(ResultSchema, Int)],
                                 querySession: QuerySession): Observable[RangeVector] = ???

  override protected def compose(childResponses: Observable[(QueryResult, Int)],
                                 firstSchema: Task[ResultSchema],
                                 querySession: QuerySession): Observable[RangeVector] = {
      qLogger.debug(s"LabelCardinalityDistConcatExec: Concatenating results")
      val taskOfResults: Task[Observable[RangeVector]] = childResponses.map(_._1.result)
        .filter(_.nonEmpty)
        .foldLeftL(MutableMap.empty[RangeVectorKey, MutableMap[ZeroCopyUTF8String, CpcSketch]])
      { case (metadataResult, rv) =>
          val rangeVector = rv.head
          val key = rangeVector.key
          val sketchMap = metadataResult.getOrElseUpdate(key, MutableMap.empty[ZeroCopyUTF8String, CpcSketch])
          rangeVector.rows().foreach { rowReader =>
            val binaryRowReader = rowReader.asInstanceOf[BinaryRecordRowReader]
            rv.head match {
              case srv: SerializedRangeVector =>
                srv.schema.consumeMapItems(binaryRowReader.recordBase, binaryRowReader.recordOffset, index = 0,
                  mapConsumer(sketchMap))
              case srv: ArrowSerializedRangeVector =>
                srv.schema.consumeMapItems(binaryRowReader.recordBase, binaryRowReader.recordOffset, index = 0,
                  mapConsumer(sketchMap))
              case _ => throw new UnsupportedOperationException("Metadata query currently needs SRV results")
            }
          }
          metadataResult
      }.map (metaDataMutableMap => {
          // metaDataMutableMap is a Map of [RangeVectorKey, MutableMap[ZeroCopyUTF8String, CpcSketch]]
          // Since the key query is specific to one ws/ns/metric, we see no more than one entry in the Map
          // The value of the map is a MutableMap[ZeroCopyUTF8String, CPCSketch], we map its values to get a
          // MutableMap[ZeroCopyUTF8String, ZeroCopyUTF8String] where the value represents the sketch bytes. The toMap
          // is called to get an  ImmutableMap. This on-heap Map then needs to be converted to a range vector by getting
          // an Iterator and then using it with IteratorBackedRangeVector.
          //TODO: There is a lot of boiler plate to convert a heap based Map to RangeVector. We either need to avoid
          // using heap data structures or get a clean oneliner to achieve it.
          if (metaDataMutableMap.isEmpty) {
            Observable.now(IteratorBackedRangeVector(CustomRangeVectorKey(Map.empty),
              UTF8MapIteratorRowReader(List.empty.iterator), None))
          } else {
            val x = for ((key, sketchMap) <- metaDataMutableMap) yield {
              val labelSketchMapIterator = sketchRows(sketchMap, maxRecordContainerSize(querySession.queryConfig))
              IteratorBackedRangeVector(key, UTF8MapIteratorRowReader(labelSketchMapIterator), None)
            }
            Observable.fromIterable(x)
          }
        }
      )
      Observable.fromTask(taskOfResults).flatten
  }
}

final case class PartKeysExec(queryContext: QueryContext,
                              dispatcher: PlanDispatcher,
                              dataset: DatasetRef,
                              shard: Int,
                              filters: Seq[ColumnFilter],
                              fetchFirstLastSampleTimes: Boolean,
                              start: Long,
                              end: Long) extends MetadataLeafExecPlan {

  override def enforceSampleLimit: Boolean = false


  def doExecute(source: ChunkSource,
                querySession: QuerySession)
               (implicit sched: Scheduler): ExecResult = {
    source.checkReadyForQuery(dataset, shard, querySession)
    source.acquireSharedLock(dataset, shard, querySession)
    val rvs = source match {
      case memStore: TimeSeriesStore =>
        val response = memStore.partKeysWithFilters(dataset, shard, filters,
          fetchFirstLastSampleTimes, end, start, queryContext.plannerParams.enforcedLimits.execPlanLeafSamples,
          querySession)
        Observable.now(IteratorBackedRangeVector(
          new CustomRangeVectorKey(Map.empty), UTF8MapIteratorRowReader(response), None))
      case _ => Observable.empty
    }
    val sch = ResultSchema(Seq(ColumnInfo("metadataMap", ColumnType.MapColumn)), 1)
    ExecResult(rvs, Task.eval(sch))
  }

  def args: String =
    s"shard=$shard, filters=$filters, limit=${queryContext.plannerParams.enforcedLimits.execPlanSamples}"
}

final case class LabelValuesExec(queryContext: QueryContext,
                                 dispatcher: PlanDispatcher,
                                 dataset: DatasetRef,
                                 shard: Int,
                                 filters: Seq[ColumnFilter],
                                 columns: Seq[String],
                                 startMs: Long,
                                 endMs: Long) extends MetadataLeafExecPlan {

  override def enforceSampleLimit: Boolean = false

  def doExecute(source: ChunkSource,
                querySession: QuerySession)
               (implicit sched: Scheduler): ExecResult = {
    source.checkReadyForQuery(dataset, shard, querySession)
    source.acquireSharedLock(dataset, shard, querySession)
    val execResult = if (source.isInstanceOf[TimeSeriesStore]) {
      val memStore = source.asInstanceOf[TimeSeriesStore]
      filters.isEmpty match {
        // retrieves label values for a single label - no column filter
        case true if (columns.size == 1) =>
          val limit = queryContext.plannerParams.enforcedLimits.execPlanSamples
          val labels = memStore.labelValues(dataset, shard, columns.head, limit).map(_.term.toString)
          if (labels.size == limit) {
            querySession.resultCouldBePartial = true
            querySession.partialResultsReason = Some(
              s"Some shards returned a result size greater than $limit;" +
                " apply more filters or reduce the query time-range.")
          }
          val resp = Observable.now(IteratorBackedRangeVector(new CustomRangeVectorKey(Map.empty),
            StringArrayRowReader(labels), None))
          val sch = if (labels.isEmpty) ResultSchema.empty
                    else ResultSchema(Seq(ColumnInfo("Labels", ColumnType.StringColumn)), 1)
          ExecResult(resp, Task.eval(sch))
        case true => throw new BadQueryException("either label name is missing " +
          "or there are multiple label names without filter")
        case false if (columns.size == 1) =>
          val labelsIter = memStore.singleLabelValueWithFilters(dataset, shard, filters, columns.head, endMs, startMs,
            querySession, queryContext.plannerParams.enforcedLimits.execPlanSamples)
          val resp = Observable.now(IteratorBackedRangeVector(new CustomRangeVectorKey(Map.empty),
            UTF8StringRowReader(labelsIter), None))
          val sch = if (labelsIter.isEmpty) ResultSchema.empty
            else ResultSchema(Seq(ColumnInfo("Labels", ColumnType.StringColumn)), 1)
          ExecResult(resp, Task.eval(sch))
        case false =>
          val metadataMap = memStore.labelValuesWithFilters(dataset, shard, filters, columns, endMs, startMs,
            querySession, queryContext.plannerParams.enforcedLimits.execPlanSamples)
          val resp = Observable.now(IteratorBackedRangeVector(new CustomRangeVectorKey(Map.empty),
            UTF8MapIteratorRowReader(metadataMap), None))
          val sch = if (metadataMap.isEmpty) ResultSchema.empty
                    else ResultSchema(Seq(ColumnInfo("metadataMap", ColumnType.MapColumn)), 1)
          ExecResult(resp, Task.eval(sch))
      }
    } else {
      val resp = Observable.empty
      val sch = ResultSchema.empty
      ExecResult(resp, Task.eval(sch))
    }
    execResult
  }

  def args: String = s"shard=$shard, filters=$filters, col=$columns, " +
    s"limit=${queryContext.plannerParams.enforcedLimits.execPlanSamples}," +
    s" startMs=$startMs, endMs=$endMs"
}

final case class LabelCardinalityExec(queryContext: QueryContext,
                                 dispatcher: PlanDispatcher,
                                 dataset: DatasetRef,
                                 shard: Int,
                                 filters: Seq[ColumnFilter],
                                 startMs: Long,
                                 endMs: Long) extends MetadataLeafExecPlan with LabelCardinalityExecPlan {

  override def enforceSampleLimit: Boolean = false

  // scalastyle:off
  def doExecute(source: ChunkSource,
                querySession: QuerySession)
               (implicit sched: Scheduler): ExecResult = {
    source.checkReadyForQuery(dataset, shard, querySession)
    source.acquireSharedLock(dataset, shard, querySession)
    val rvs = source match {
      case memstore: TimeSeriesMemStore if querySession.queryConfig.labelCardinalityPartKeyScanEnabled =>
        // add the labels of each matching part key to the sketches while searching the index, instead of facets
        val sketchMap = scala.collection.mutable.Map[ZeroCopyUTF8String, CpcSketch]()
        memstore.foreachPartKeyLabelWithFilters(dataset, shard, filters, endMs, startMs) { (label, value) =>
          // label and value point into buffers reused across part keys, so copy what is kept
          if (value.numBytes > 0) {
            var sketch = sketchMap.getOrElse(label, null)
            if (sketch == null && sketchMap.size < maxLabels) {
              sketch = new CpcSketch(logK)
              sketchMap.put(ZeroCopyUTF8String(label.asNewByteArray), sketch)
            }
            if (sketch != null) {
              sketch.update(value.asNewByteArray)
            } else {
              querySession.resultCouldBePartial = true
              querySession.partialResultsReason = Some(s"Matching time series have more than $maxLabels labels")
            }
          }
        }
        if (sketchMap.isEmpty) Observable.empty else Observable.now(IteratorBackedRangeVector(
          CustomRangeVectorKey.empty,
          UTF8MapIteratorRowReader(sketchRows(sketchMap, maxRecordContainerSize(querySession.queryConfig))), None))
      case memstore: TimeSeriesStore =>
        // first get the list of label names, then fetch each label value and add to CPC sketch
        val labelNames = memstore.labelNames(dataset, shard, filters, endMs, startMs)
        if (labelNames.nonEmpty) {
          val sketchMap = scala.collection.mutable.Map[String, CpcSketch]()
          val leafLimit = queryContext.plannerParams.enforcedLimits.execPlanLeafSamples
          labelNames.foreach { case label =>
            // GOTCHA: This approach will not catch cardinality of labels which are disabled for faceting
            // since their value lengths are > 1000. We expect the gateway to reject (or shorten) that data early on.
            var count = 0
            memstore.singleLabelValueWithFilters(dataset, shard, filters, label.toString,
              endMs, startMs, querySession,
              leafLimit).foreach { labelValue =>
              sketchMap.getOrElseUpdate(label, new CpcSketch(logK)).update(labelValue.toString)
              count += 1
            }
            if (count == leafLimit) {
              querySession.resultCouldBePartial = true
              querySession.partialResultsReason = Some(
                s"Some shards returned a result size greater than $leafLimit;" +
                  " apply more filters or reduce the query time-range.")
            }
          }

          val rv = IteratorBackedRangeVector(CustomRangeVectorKey.empty,
            UTF8MapIteratorRowReader(sketchRows(sketchMap.map { case (label, sketch) => (label.utf8, sketch) },
              maxRecordContainerSize(querySession.queryConfig))),
            None)
          Observable.now(rv)
        } else {
          Observable.empty
        }
      case _ => Observable.empty
    }
    val sch = ResultSchema(Seq(ColumnInfo("metadataMap", ColumnType.MapColumn)), 1)
    ExecResult(rvs, Task.eval(sch))
  }

  def args: String = s"shard=$shard, filters=$filters," +
    s" limit=${queryContext.plannerParams.enforcedLimits.execPlanSamples}," +
    s" startMs=$startMs, endMs=$endMs"
}

/**
 * Contains utilities for all TsCardinality materialize() derivatives.
 */
final case object TsCardExec {
  import filodb.core.memstore.ratelimit.CardinalityStore

  // Results from TsCardReduceExec are clipped to this size. Configurable via
  // `filodb.ts-cardinality-max-result-size`; falls back to the per-shard scan cap if unset.
  val MAX_RESULT_SIZE: Int =
    if (GlobalConfig.systemConfig.hasPath("filodb.ts-cardinality-max-result-size")) {
      GlobalConfig.systemConfig.getInt("filodb.ts-cardinality-max-result-size")
    } else CardinalityStore.MAX_RESULT_SIZE

  val PREFIX_DELIM = ","

  // key in query context traceInfo map. Used for checking if the query is intended for the given filodb partition
  val FILODB_PARTITION_KEY = "filodb.partition"

  /**
   * V2 schema version of QueryResult for TSCardinalities query. One more additional column `longterm` is added
   * to represent the cardinality count of downsample clusters
   */
  val RESULT_SCHEMA = ResultSchema(Seq(ColumnInfo("group", ColumnType.StringColumn),
                                       ColumnInfo("active", ColumnType.LongColumn),
                                       ColumnInfo("shortTerm", ColumnType.LongColumn),
                                       ColumnInfo("longTerm", ColumnType.LongColumn),
                                       ColumnInfo("billable", ColumnType.LongColumn)), 1)

  /**
   * @param prefix ShardKeyPrefix from the Cardinality Record
   * @param datasetName FiloDB dataset name
   * @return concatenation of ShardKeyPrefix and filodb dataset
   */
  def prefixToGroupWithDataset(prefix: Seq[String], datasetName: String):ZeroCopyUTF8String = {
    s"${prefix.mkString(PREFIX_DELIM)}$PREFIX_DELIM$datasetName".utf8
  }

  /**
   * @param active Actively (1 hourt) Ingesting Cardinality Count
   * @param billable Series ingested within the last 1h (same as "active"), but where each series' cardinality
   *                 is scaled by the multipliers defined in
   *                 [[filodb.core.memstore.TimeSeriesShard.schemaNameToBillableCardinalityPerActiveSeries]]
   * @param shortTerm This is the 7 day running Cardinality Count
   * @param longTerm upto 6 month running Cardinality Count
   */
  case class CardCounts(active: Long, billable: Long, shortTerm: Long, longTerm: Long = 0) {
    if (shortTerm < active) {
      qLogger.warn(s"CardCounts created with total < active; shortTerm: $shortTerm, active: $active")
    }
    def add(other: CardCounts): CardCounts = {
      CardCounts(active + other.active,
                 billable + other.billable,
                 shortTerm + other.shortTerm,
                 longTerm + other.longTerm)
    }
  }

  case class CardRowReader(group: ZeroCopyUTF8String, counts: CardCounts) extends RowReader {
    override def notNull(columnNo: Int): Boolean = ???
    override def getBoolean(columnNo: Int): Boolean = ???
    override def getInt(columnNo: Int): Int = ???
    override def getLong(columnNo: Int): Long = columnNo match {
      case 1 => counts.active
      case 2 => counts.shortTerm
      case 3 => counts.longTerm
      case 4 => counts.billable
      case _ => throw new IllegalArgumentException(s"illegal getInt columnNo: $columnNo")
    }
    override def getDouble(columnNo: Int): Double = ???
    override def getFloat(columnNo: Int): Float = ???
    override def getString(columnNo: Int): String = {
      throw new RuntimeException("for group: call getAny and cast to ZeroCopyUtf8String")
    }
    override def getAny(columnNo: Int): Any = columnNo match {
      case 0 => group
      case _ => throw new IllegalArgumentException(s"illegal getAny columnNo: $columnNo")
    }
    override def getBlobBase(columnNo: Int): Any = ???
    override def getBlobOffset(columnNo: Int): Long = ???
    override def getBlobNumBytes(columnNo: Int): Int = ???
  }

  /**
   * Convenience class for interpreting RowReader data.
   */
  case class RowData(group: ZeroCopyUTF8String, counts: CardCounts)
  object RowData {
    def fromRowReader(rr: RowReader): RowData = {
      val group = rr.getAny(0).asInstanceOf[ZeroCopyUTF8String]
      val active = rr.getLong(1)
      val shortTerm = rr.getLong(2)
      val longTerm = rr.getLong(3)
      val billable = rr.getLong(4)
      val counts = CardCounts(active, billable, shortTerm, longTerm)
      RowData(group, counts)
    }
  }
}

/**
  * Creates a map of (prefix -> cardinalities) according to the TsCardinalities LogicalPlan.
  *   See TsCardinalities for more details.
  */
final case class TsCardExec(queryContext: QueryContext,
                            dispatcher: PlanDispatcher,
                            dataset: DatasetRef,
                            shard: Int,
                            shardKeyPrefix: Seq[String],
                            numGroupByFields: Int,
                            clusterName: String) extends LeafExecPlan with StrictLogging {
  require(numGroupByFields >= 1,
    "numGroupByFields must be positive")
  require(numGroupByFields >= shardKeyPrefix.size,
    s"numGroupByFields ($numGroupByFields) must indicate at least as many " +
    s"fields as shardKeyPrefix.size (${shardKeyPrefix.size})")

  // Making the passed cluster name to lowercase to avoid case complexities for string comparisions
  val clusterNameLowercase = clusterName.toLowerCase()

  override def enforceSampleLimit: Boolean = false

  // scalastyle:off method.length
  def doExecute(source: ChunkSource,
                querySession: QuerySession)
               (implicit sched: Scheduler): ExecResult = {
    import TsCardExec._

    source.checkReadyForQuery(dataset, shard, querySession)
    source.acquireSharedLock(dataset, shard, querySession)

    val rvs = source match {
      case tsMemStore: TimeSeriesStore =>
        Observable.eval {
          val cards = tsMemStore.scanTsCardinalities(
            queryContext, dataset, Seq(shard), shardKeyPrefix, numGroupByFields)
          val it = cards.map { card =>
            val groupKey = prefixToGroupWithDataset(card.prefix, dataset.dataset)
            // NOTE: cardinality data from downsample cluster is stored as total count in CardinalityStore. But for the
            // user perspective, the cardinality data in downsample is a longterm data. Hence, we are forking the
            // data path based on the cluster the data is being served from
            if (clusterNameLowercase.contains("downsample")) {
              CardRowReader(
                groupKey,
                CardCounts(0, 0, 0, card.value.tsCount))
            }
            else {
              CardRowReader(
                groupKey,
                CardCounts(card.value.activeTsCount, card.value.billableTsCount, card.value.tsCount))
            }
          }.iterator
          IteratorBackedRangeVector(new CustomRangeVectorKey(Map.empty), NoCloseCursor(it), None)
        }
      case _ =>
        Observable.empty
    }
    ExecResult(rvs, Task.eval(RESULT_SCHEMA))
  }
  // scalastyle:on method.length

  def args: String = s"shard=$shard, shardKeyPrefix=$shardKeyPrefix, " +
    s"limit=${queryContext.plannerParams.enforcedLimits.execPlanSamples}"
}

final case class LabelNamesExec(queryContext: QueryContext,
                                 dispatcher: PlanDispatcher,
                                 dataset: DatasetRef,
                                 shard: Int,
                                 filters: Seq[ColumnFilter],
                                 startMs: Long,
                                 endMs: Long) extends MetadataLeafExecPlan {

  override def enforceSampleLimit: Boolean = false

  def doExecute(source: ChunkSource,
                querySession: QuerySession)
               (implicit sched: Scheduler): ExecResult = {
    source.checkReadyForQuery(dataset, shard, querySession)
    source.acquireSharedLock(dataset, shard, querySession)
    val rvs = if (source.isInstanceOf[TimeSeriesStore]) {
      val memStore = source.asInstanceOf[TimeSeriesStore]
      val response = memStore.labelNames(dataset, shard, filters, endMs, startMs)

      Observable.now(IteratorBackedRangeVector(new CustomRangeVectorKey(Map.empty),
        NoCloseCursor(StringArrayRowReader(response)), None))
    } else {
      Observable.empty
    }
    val sch = ResultSchema(Seq(ColumnInfo("Labels", ColumnType.StringColumn)), 1)
    ExecResult(rvs, Task.eval(sch))
  }

  def args: String = s"shard=$shard, filters=$filters, limit=5," +
    s" startMs=$startMs, endMs=$endMs"
}
