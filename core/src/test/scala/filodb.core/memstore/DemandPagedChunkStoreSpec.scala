package filodb.core.memstore

import java.nio.ByteBuffer

import scala.concurrent.duration._

import com.kenai.jffi.PageManager
import com.typesafe.config.ConfigFactory

import filodb.core.{AsyncTest, TestData}
import filodb.core.metadata.Schemas
import filodb.core.store.{ColumnStore, InMemoryMetaStore, NullColumnStore, RawChunkSet, RawPartData, StoreConfig}
import filodb.memory.{EvictionLock, MemoryStats, PageAlignedBlockManager, ReclaimListener}
import org.scalatest.funspec.AnyFunSpec

/**
 * Reports `extraFreeBlocks` more free blocks than it has. Lets a test reproduce another allocation taking
 * the free blocks between ODP's free-block check and its allocation.
 */
class OverReportingBlockManager(numBlocks: Int, extraFreeBlocks: Int)
  extends PageAlignedBlockManager(numBlocks.toLong * PageManager.getInstance().pageSize(),
    new MemoryStats(Map("test" -> "over-reporting")),
    new ReclaimListener { def onReclaim(metadata: Long, numBytes: Int): Unit = {} },
    1, new EvictionLock) {
  def actualFreeBlocks: Int = super.numFreeBlocks
  /** Reclaims up to `num` reclaimable blocks (ensureFreeBlocks would trust the over-reported count). */
  def reclaim(num: Int): Int = { lock.lock(); try tryReclaim(num) finally lock.unlock() }
  override def numFreeBlocks: Int = super.numFreeBlocks + extraFreeBlocks
}

class DemandPagedChunkStoreSpec extends AnyFunSpec with AsyncTest {
  import filodb.core.MachineMetricsData._
  import monix.execution.Scheduler.Implicits.global

  val colStore: ColumnStore = new NullColumnStore()
  val chunkRetentionHours = 10

  val config = ConfigFactory.load("application_test.conf").getConfig("filodb").resolve()
  val policy = new FixedMaxPartitionsEvictionPolicy(20)
  val memStore = new TimeSeriesMemStore(config, colStore, colStore, new InMemoryMetaStore(), Some(policy))
  // implicit override val patienceConfig = PatienceConfig(timeout = Span(2, Seconds), interval = Span(50, Millis))

  val sourceConf = ConfigFactory.parseString("""flush-interval = 1h
                                               |shard-mem-size = 200MB""".stripMargin)
                                .withFallback(TestData.sourceConf.getConfig("store"))

  memStore.setup(dataset1.ref, Schemas(schema1), 0, StoreConfig(sourceConf), 1)
  val onDemandPartMaker = memStore.getShardE(dataset1.ref, 0).partitionMaker

  after {
    memStore.reset()
    memStore.metastore.clearAllData()
  }

  it ("should queue and store optimized chunks into demand paged chunk store") {
    val start = System.currentTimeMillis() - chunkRetentionHours.hours.toMillis
    val pageManager = onDemandPartMaker.blockManager.asInstanceOf[PageAlignedBlockManager]
    val initFreeBlocks = pageManager.numFreeBlocks

    // 2 records per series x 10 series
    val initData = records(dataset1, linearMultiSeries(start).take(20))
    memStore.ingest(dataset1.ref, 0, initData)

    memStore.refreshIndexForTesting(dataset1.ref)
    memStore.numPartitions(dataset1.ref, 0) shouldEqual 10

    val rawData = linearMultiSeries(start, timeStep=100000).drop(100).take(900)  // makes 9 chunks per partition?

    // Now try paging RawPartDatas in, and see that DemandPaging can load blocks into the right partitions
    for { partNo <- 0 to 9 } {
      val chunkStream = filterByPartAndMakeStream(rawData, partNo)
      val rawPartition = TestData.toRawPartData(chunkStream).runToFuture.futureValue
      val result = onDemandPartMaker.populateRawChunks(rawPartition).runToFuture.futureValue
      val tsPartition = result.partition

      tsPartition.appendingChunkLen shouldEqual 2   // 2 samples ingested into write buffers
      tsPartition.numChunks shouldEqual 10          // write buffers + 9 chunks above
    }

    pageManager.numFreeBlocks should be >= (initFreeBlocks - 12)

    // try and ODP more data.  Load older data than chunk retention, should still be able to load
    val data2 = linearMultiSeries(start - 2.hours.toMillis, timeStep=100000).take(20)
    val stream2 = filterByPartAndMakeStream(data2, 0)
    val rawPart2 = TestData.toRawPartData(stream2).runToFuture.futureValue
    val result2 = onDemandPartMaker.populateRawChunks(rawPart2).runToFuture.futureValue
    val tsPart2 = result2.partition
  }

  it("should skip a chunk, not halt or keep it half-copied, when blocks run out after the free-block check") {
    val start = System.currentTimeMillis() - chunkRetentionHours.hours.toMillis
    val ms = new TimeSeriesMemStore(config, colStore, colStore, new InMemoryMetaStore())
    ms.setup(dataset1.ref, Schemas(schema1), 0, StoreConfig(sourceConf), 1)
    ms.ingest(dataset1.ref, 0, records(dataset1, linearMultiSeries(start).take(20)))
    ms.refreshIndexForTesting(dataset1.ref)
    val shard = ms.getShardE(dataset1.ref, 0)

    // 3 blocks; the ODP mem factory takes 1 up front, leaving 2 actually free while 102 are reported free
    val blockManager = new OverReportingBlockManager(numBlocks = 3, extraFreeBlocks = 100)
    try {
      val partMaker = new DemandPagedChunkStore(shard, blockManager)
      val rawData = linearMultiSeries(start, timeStep = 100000).drop(100).take(100)
      val realPart = TestData.toRawPartData(filterByPartAndMakeStream(rawData, 0)).runToFuture.futureValue
      // One chunk whose 4 vectors each take most of a block: it needs 4 blocks, but only 3 are available
      val blockSize = blockManager.blockSizeInBytes.toInt
      val bigVectors = Array.fill(4)(ByteBuffer.wrap(new Array[Byte](blockSize * 7 / 10)))
      val bigChunk = RawChunkSet(realPart.chunkSetsTimeOrdered.head.infoBytes, bigVectors)
      val numChunksBefore = shard.getPartition(realPart.partitionKey).get.numChunks

      val result = partMaker.populateRawChunks(RawPartData(realPart.partitionKey, Seq(bigChunk)))
        .runToFuture.futureValue

      result.chunksLoaded shouldEqual 0
      result.chunksSkipped shouldEqual 1
      result.partition.numChunks shouldEqual numChunksBefore
      // The blocks the skipped chunk filled can be reclaimed again; only the factory's current block stays in use
      blockManager.reclaim(2) shouldEqual 2
      blockManager.actualFreeBlocks shouldEqual 2
    } finally {
      blockManager.releaseBlocks()
      ms.shutdown()
    }
  }
}
