package filodb.query.exec

import scala.concurrent.duration._

import monix.eval.Task
import monix.execution.Scheduler
import monix.reactive.Observable

import filodb.core.DatasetRef
import filodb.core.binaryrecord2.BinaryRecordRowReader
import filodb.core.metadata.Column.ColumnType
import filodb.core.query._
import filodb.core.query.NoCloseCursor.NoCloseCursor
import filodb.core.store.ChunkSource
import filodb.memory.format.{StringArrayRowReader, UTF8MapIteratorRowReader}
import filodb.memory.format.ZeroCopyUTF8String._

/**
 * A stub child that answers with a fixed list of label names after a fixed delay.
 * It lets a test control which child answers first.
 */
final case class FixedLabelNamesExec(queryContext: QueryContext,
                                     dispatcher: PlanDispatcher,
                                     labels: Seq[String],
                                     delay: FiniteDuration,
                                     dataset: DatasetRef = DatasetRef("test")) extends MetadataLeafExecPlan {
  override def enforceSampleLimit: Boolean = false

  def doExecute(source: ChunkSource, querySession: QuerySession)(implicit sched: Scheduler): ExecResult = {
    val rv = IteratorBackedRangeVector(new CustomRangeVectorKey(Map.empty),
                                       NoCloseCursor(StringArrayRowReader(labels)), None)
    val rvs = Observable.now(rv).delayExecution(delay)
    val sch = ResultSchema(Seq(ColumnInfo("Labels", ColumnType.StringColumn)), 1)
    ExecResult(rvs, Task.eval(sch))
  }

  def args: String = s"labels=$labels, delay=$delay"
}

/**
 * A stub child that answers in the map format (one map column), with the given number of rows.
 * A remote partition on an API version that returns maps would answer like this.
 */
final case class MapFormatLabelsExec(queryContext: QueryContext,
                                     dispatcher: PlanDispatcher,
                                     numRows: Int,
                                     delay: FiniteDuration,
                                     dataset: DatasetRef = DatasetRef("test")) extends MetadataLeafExecPlan {
  override def enforceSampleLimit: Boolean = false

  def doExecute(source: ChunkSource, querySession: QuerySession)(implicit sched: Scheduler): ExecResult = {
    val maps = Iterator.fill(numRows)(Map("label".utf8 -> "value".utf8))
    val rv = IteratorBackedRangeVector(new CustomRangeVectorKey(Map.empty), UTF8MapIteratorRowReader(maps), None)
    val sch = ResultSchema(Seq(ColumnInfo("metadataMap", ColumnType.MapColumn)), 1)
    ExecResult(Observable.now(rv).delayExecution(delay), Task.eval(sch))
  }

  def args: String = s"numRows=$numRows, delay=$delay"
}

object LabelNamesTestUtil {
  /** The label names of a query result: one string per row, in the order they come. */
  def labelNames(rvs: Seq[RangeVector]): Seq[String] = rvs.flatMap { rv =>
    rv.rows().map { row =>
      val br = row.asInstanceOf[BinaryRecordRowReader]
      br.schema.colValues(br.recordBase, br.recordOffset, br.schema.colNames).head
    }.toList
  }
}
