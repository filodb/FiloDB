package filodb.core.memstore

import scala.concurrent.Await
import scala.concurrent.duration._

import com.typesafe.config.ConfigFactory
import monix.eval.Task
import org.scalatest.BeforeAndAfter
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}

import filodb.core._
import filodb.core.metadata.Schemas
import filodb.core.query.{ColumnFilter, Filter, QuerySession}
import filodb.core.store._
import filodb.memory.format.ZeroCopyUTF8String._

/**
 * Regression test for rdar://172852415: a shard stopped serving queries for many minutes once ODP
 * left it with between 1% and 2% free blocks.
 *
 * In that range evictForHeadroom is not forced, so it waited for the exclusive eviction lock for
 * up to (1 - free/ensure) * 90s per attempt, in a doubling series of attempts (about 3 minutes total
 * in production at about 1.2% free). The wait runs on the ingestion thread, and while the exclusive
 * request was queued:
 *  1. new queries couldn't get the shared lock, so they all timed out;
 *  2. a query that already held the shared lock and needed the ingestion thread to create ODP
 *     partitions was stuck until the exclusive attempt gave up: a circular wait.
 * When the attempt gave up, nothing was evicted, free blocks stayed in the 1-2% range, and the
 * headroom task repeated a minute later.
 */
class EvictionLockHeadroomStallSpec extends AnyFunSpec with Matchers with BeforeAndAfter with ScalaFutures {
  implicit val s: monix.execution.Scheduler = monix.execution.Scheduler.Implicits.global
  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(5, Seconds), interval = Span(50, Millis))

  import MachineMetricsData._

  private val config = ConfigFactory.parseString(
    """
      |filodb.memstore.ensure-block-memory-headroom-percent = 5
      |filodb.memstore.ensure-tsp-count-headroom-percent = 5
      |filodb.memstore.ensure-native-memory-headroom-percent = 5
      |""".stripMargin)
    .withFallback(ConfigFactory.load("application_test.conf")).resolve()
    .getConfig("filodb")

  private val schemas1 = Schemas(schema1)
  // Free-block level the ODP burst left behind in the incident (finalTimeoutMillis=68004 => ~1.2% free).
  private val targetFreePercent = 1.5

  private var memStore: TimeSeriesMemStore = _

  before {
    memStore = new TimeSeriesMemStore(config, new NullColumnStore, new NullColumnStore, new InMemoryMetaStore())
    memStore.setup(dataset1.ref, schemas1, 0, TestData.storeConf, 1, TestData.downsampleConf)
    memStore.ingest(dataset1.ref, 0, records(dataset1, linearMultiSeries().take(10)))
    memStore.refreshIndexForTesting(dataset1.ref)
  }

  after {
    memStore.shutdown()
  }

  private def shard = memStore.getShardE(dataset1.ref, 0)

  private def onIngestThread[T](f: => T): Task[T] = Task.eval(f).executeOn(shard.ingestSched)

  /** Allocates (and never frees) ODP blocks until the shard's block store is at targetFreePercent free. */
  private def drainBlockStoreTo(freePercent: Double): Unit = {
    val bm = shard.partitionMaker.blockManager
    val totalBlocks = (bm.totalMemorySizeInBytes / bm.blockSizeInBytes).toInt
    val blocksToTake = bm.numFreeBlocks - Math.ceil(totalBlocks * freePercent / 100).toInt
    bm.requestBlocks(blocksToTake * bm.blockSizeInBytes, odp = true).size shouldEqual blocksToTake
    bm.currentFreePercent should (be > 1.0 and be <= 2.0) // not low enough for forced eviction
  }

  /** A query session holding the shard's shared eviction lock, as MultiSchemaPartitionsExec does. */
  private def queryHoldingLock(): QuerySession = {
    val session = QuerySession.makeForTestingOnly()
    memStore.acquireSharedLock(dataset1.ref, 0, session)
    session
  }

  /** Starts the headroom task's work on the ingestion thread and waits until it queues for the lock. */
  private def startHeadroomEviction() = {
    val f = onIngestThread(shard.evictForHeadroom(runPendingWorkWhileWaiting = true)).runToFuture
    Thread.sleep(200)
    f.isCompleted shouldEqual false // blocked behind the query holding the shared lock
    f
  }

  it("should run runOnIngestThread work on the ingestion thread, and continue off it after asyncBoundary") {
    // ODP partition creation relies on this: it must run on the ingestion thread, and the rest of the
    // query must not. (assertThreadName is disabled in tests, so check the thread names directly.)
    val (workThread, continuationThread) = shard.runOnIngestThread(Thread.currentThread().getName)
      .asyncBoundary
      .map(workThread => (workThread, Thread.currentThread().getName))
      .runToFuture.futureValue
    workThread should startWith (FiloSchedulers.IngestSchedName)
    continuationThread should not startWith FiloSchedulers.IngestSchedName
  }

  it("should let new queries acquire the shared lock while headroom eviction waits for the exclusive lock") {
    drainBlockStoreTo(targetFreePercent)
    val longRunningQuery = queryHoldingLock()
    val headroom = startHeadroomEviction()
    try {
      // Probe the lock like new queries arriving every ~100ms for 6s. Each must get in within 500ms.
      val deadline = System.currentTimeMillis() + 6000
      var probe = 0
      while (System.currentTimeMillis() < deadline) {
        val start = System.currentTimeMillis()
        val acquired = shard.evictionLock.acquireSharedLock(500, s"new-query-$probe", "probe")
        val waited = System.currentTimeMillis() - start
        withClue(s"new-query-$probe waited ${waited}ms, ${(start - deadline + 6000)}ms into the headroom wait: ") {
          acquired shouldEqual true
        }
        shard.evictionLock.releaseSharedLock(s"new-query-$probe")
        probe += 1
        Thread.sleep(100)
      }
    } finally {
      longRunningQuery.close()
      Await.result(headroom, 10.seconds)
    }
  }

  it("should let a query holding the shared lock ODP evicted partitions while headroom eviction is waiting") {
    // Evict partition 0 so a query for it needs ODP, which creates the partition on the ingestion thread.
    shard.markPartAsNotIngesting(shard.partitions.get(0), odp = false)
    onIngestThread(shard.evictPartitions(1)).runToFuture.futureValue shouldEqual true
    val split = memStore.getScanSplits(dataset1.ref, 1).head
    val partScan = FilteredPartitionScan(split, Seq(ColumnFilter("series", Filter.Equals("Series 0".utf8))))

    drainBlockStoreTo(targetFreePercent)
    val query = queryHoldingLock()
    memStore.lookupPartitions(dataset1.ref, partScan, AllChunkScan, query).partIdsNotInMemory.length shouldEqual 1
    val headroom = startHeadroomEviction()
    try {
      // The query already holds the lock; it must not have to wait for the eviction that is waiting for it.
      val parts = memStore.scanPartitions(dataset1.ref, Seq(0, 1), partScan, querySession = query)
        .toListL.runToFuture.futureValue
      parts.map(_.partID) shouldEqual Seq(0)
    } finally {
      query.close()
      Await.result(headroom, 10.seconds)
    }
  }
}
