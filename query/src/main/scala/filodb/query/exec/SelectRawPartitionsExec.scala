package filodb.query.exec

import monix.eval.Task
import monix.execution.Scheduler
import monix.reactive.Observable

import filodb.core.{DatasetRef, Types}
import filodb.core.memstore.PartLookupResult
import filodb.core.metadata.{Column, Schema, Schemas}
import filodb.core.query.{QueryContext, QuerySession, ResultSchema}
import filodb.core.store._
import filodb.query.AggregationOperator.HistogramAvg
import filodb.query.Query
import filodb.query.Query.qLogger
import filodb.query.exec.rangefn.RangeFunction

object SelectRawPartitionsExec extends {

  import Column.ColumnType._

  // Returns Some(colID) the ID of a "max" column if one of given colIDs is a histogram.
  def histMaxColumn(schema: Schema, colIDs: Seq[Types.ColumnId]): Option[Int] = {
    colIDs.find { id => schema.data.columns(id).columnType == HistogramColumn }
      .flatMap { histColID =>
        schema.data.columns.find(c => c.name == "max" && c.columnType == DoubleColumn).map(_.id)
      }
  }

  // Returns Some(colID) the ID of a "min" column if one of given colIDs is a histogram.
  def histMinColumn(schema: Schema, colIDs: Seq[Types.ColumnId]): Option[Int] = {
    colIDs.find { id => schema.data.columns(id).columnType == HistogramColumn }
      .flatMap { histColID =>
        schema.data.columns.find(c => c.name == "min" && c.columnType == DoubleColumn).map(_.id)
      }
  }

  /**
   * Checks if the given schema is histogram and has max and min columns
   *
   * @param schema Schema
   * @param colIDs ColumnIds associated with the schema
   * @return
   */
  def histMaxMinColumns(schema: Schema, colIDs: Seq[Types.ColumnId]): Boolean = {
    val isHistogramSchema = colIDs.find { id => schema.data.columns(id).columnType == HistogramColumn }
    if (isHistogramSchema.isDefined) {
      val ids = schema.data.columns.filter(
        c => (c.name == "min" || c.name == "max") && c.columnType == DoubleColumn).map(_.id)
      ids.size == 2
    }
    else false
  }

  /**
   * Checks if an AggregateMapReduce Transformer is attached
   * to the MSPE and has the aggrOp argument equal to hAvg.
   * This method is typically used to select sum and count columns for SelectRawPartitionsExec
   * @param transformers RVTs attached to the ExecPlan node.
   */
  def checkHAvgAggExists(transformers: Seq[RangeVectorTransformer]): Boolean =
    transformers.exists {
      case avghAmr: AggregateMapReduce =>  avghAmr.aggrOp == HistogramAvg
      case _ =>                            false
    }

  def findFirstRangeFunction(transformers: Seq[RangeVectorTransformer]): Option[InternalRangeFunction] =
    transformers.collectFirst { case p: PeriodicSamplesMapper => p.functionId }.flatten

  def replaceRangeFunction(transformers: Seq[RangeVectorTransformer],
                           oldFunc: Option[InternalRangeFunction],
                           newFunc: Option[InternalRangeFunction]): Seq[RangeVectorTransformer] =
    transformers.map {
      case p: PeriodicSamplesMapper if p.functionId == oldFunc => p.copy(functionId = newFunc)
      case other: RangeVectorTransformer => other
    }

  // Transform transformers, replacing range functions for downsampled gauge queries if needed
  def newXFormersForDownsample(schema: Schema,
                               transformers: Seq[RangeVectorTransformer]): Seq[RangeVectorTransformer] = {
    if (schema == Schemas.dsGauge) {
      val origFunc = findFirstRangeFunction(transformers)
      val newFunc = RangeFunction.downsampleRangeFunction(origFunc)
      qLogger.debug(s"Replacing range function $origFunc with $newFunc...")
      replaceRangeFunction(transformers, origFunc, newFunc)
    } else {
      // toList produces a truly immutable copy; toBuffer.toSeq would still be mutable in Scala 2.13
      // since mutable.Buffer already satisfies Seq and .toSeq is a no-op on it.
      transformers.toList
    }
  }

  /**
   * True if the samples that reach the first periodic samples mapper are still a histogram with max and min.
   * Each transformer before that mapper gives the schema of its output, so this works for any transformer.
   * For example, the `_bucket_` selector turns each histogram sample into a double before the range function.
   */
  def histMaxMinReachesRangeFunction(schema: Schema,
                                     colIDs: Seq[Types.ColumnId],
                                     transformers: Seq[RangeVectorTransformer]): Boolean = {
    val rawSchema = ResultSchema(schema.infosFromIDs(colIDs), 1, colIDs = colIDs)
    transformers.takeWhile(!_.isInstanceOf[PeriodicSamplesMapper])
      .foldLeft(rawSchema)((s, t) => t.schema(s))
      .isHistMaxMin
  }

  // Replacing range functions for otel max-min histograms.
  // The max-min range functions need the whole histogram with its max and min, so the range function is kept
  // if the samples are no longer such a histogram when they reach it (for example after `_bucket_`).
  def newXFormersForHistMaxMin(schema: Schema,
                               colIDs: Seq[Types.ColumnId],
                               transformers: Seq[RangeVectorTransformer]): Seq[RangeVectorTransformer] = {
    if (histMaxMinReachesRangeFunction(schema, colIDs, transformers)) {
      // Histogram with max and min column present.  Check for range functions and change if needed
      val origFunc = findFirstRangeFunction(transformers)
      val newFunc = RangeFunction.histMaxMinRangeFunction(origFunc)
      qLogger.debug(s"Replacing range function for histogram max-min $origFunc with $newFunc...")
      replaceRangeFunction(transformers, origFunc, newFunc)
    } else transformers
  }

  // Given optional column names, find the column IDs, adjusting for the schema
  def getColumnIDs(dataSchema: Schema,
                   colNames: Seq[String],
                   transformers: Seq[RangeVectorTransformer]): Seq[Types.ColumnId] = {
    Schemas.rowKeyIDs ++ {
      if (colNames.nonEmpty) {
        // query is selecting specific columns
        val colIds = dataSchema.colIDs(colNames: _*)
        require(colIds.isGood, s"$colNames is not a valid column name.")
        colIds.get
      } else if (checkHAvgAggExists(transformers)) {
        // select sum & count columns
        val hAvgCols = Seq("sum", "count")
        val colIds = dataSchema.colIDs(hAvgCols: _*)
        require(colIds.isGood,
          s"Histogram average can be applied only on types that have both sum & count columns, such as a histogram")
        colIds.get
      } else if (dataSchema != Schemas.dsGauge) {
        // needs to select raw data
        dataSchema.colIDs(dataSchema.data.valueColName).get
      } else {
        // need to select column based on range function for gauge schema
        val names = findFirstRangeFunction(transformers).map { func =>
          RangeFunction.downsampleColsFromRangeFunction(dataSchema, Some(func))
        }.getOrElse(Seq(dataSchema.data.valueColName))

        dataSchema.colIDs(names: _*).get
      }
    }
  }

  // Automatically add column ID for max column if it exists and we picked histogram col already
  // But make sure the max column isn't already included
  def addIDsForHistMaxMin(dataSchema: Schema, colIDs: Seq[Types.ColumnId]): Seq[Types.ColumnId] = {
    val colIdsWithMax = histMaxColumn(dataSchema, colIDs).filter { mId => !(colIDs contains mId) }
      .map { maxColID =>
        colIDs :+ maxColID
      }.getOrElse(colIDs)

    // making sure that we are adding min column, after the max to maintain the order for HistogramMaxMinQuantileImpl
    histMinColumn(dataSchema, colIdsWithMax).filter { mId => !(colIdsWithMax contains mId) }
      .map { minColId =>
        colIdsWithMax :+ minColId
      }.getOrElse(colIdsWithMax)
  }
}
/**
  * ExecPlan to select raw data from partitions.  Specific to a particular schema.
  * This plan should be created with transformers and column IDs exactly as needed to query data given the
  * schema. It does not perform any magic to transform column IDs or range functions further.
  * This plan and its transformers should know exactly what kind of data they are dealing with.
  * Note that it needs to be a separate ExecPlan as its transformers might have been modified by the parent ExecPlan.
  *
  * @param dataSchema normally Some(schema), but may be None if schema cannot be discovered.
  * @param filterSchemas if true, filter the partitions for the given schema.
  *                      if false, the given schema is expected for all partitions, error will be thrown otherwise.
  * @param colIds the exact column IDs that are needed for querying the raw data
  */
final case class SelectRawPartitionsExec(queryContext: QueryContext,
                                         dispatcher: PlanDispatcher,
                                         datasetRef: DatasetRef,
                                         dataSchema: Option[Schema],
                                         lookupRes: Option[PartLookupResult],
                                         filterSchemas: Boolean,
                                         colIds: Seq[Types.ColumnId],
                                         override val planId: String) extends LeafExecPlan {
  def dataset: DatasetRef = datasetRef

  private def schemaOfDoExecute(): ResultSchema = {
    // If the data schema cannot be found, then return empty ResultSchema
    dataSchema.map { sch =>
      val numRowKeyCols = 1
      ResultSchema(sch.infosFromIDs(colIds), numRowKeyCols, colIDs = colIds)
    }.getOrElse(ResultSchema.empty)
  }

  def doExecute(source: ChunkSource,
                querySession: QuerySession)
               (implicit sched: Scheduler): ExecResult = {
    Query.qLogger.debug(s"queryId=${queryContext.queryId} on dataset=$datasetRef shard=" +
      s"${lookupRes.map(_.shard).getOrElse("")} " + s"schema=" +
      s"${dataSchema.map(_.name)} is configured to use columnIDs=$colIds")
    val rvs = dataSchema.map { sch =>
      source.rangeVectors(datasetRef, lookupRes.get, colIds, sch, filterSchemas, querySession)
    }.getOrElse(Observable.empty)
    ExecResult(rvs, Task.eval(schemaOfDoExecute()))
  }

  protected def args: String = s"dataset=$dataset, shard=${lookupRes.map(_.shard).getOrElse(-1)}, " +
                               s"schema=${dataSchema.map(_.name)}, filterSchemas=$filterSchemas, " +
                               s"chunkMethod=${lookupRes.map(_.chunkMethod).getOrElse("")}, colIDs=$colIds"
}
