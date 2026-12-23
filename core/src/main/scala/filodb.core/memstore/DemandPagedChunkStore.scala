package filodb.core.memstore

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import javax.naming.{ServiceUnavailableException => OutOfOdpBlocksException}

import scala.collection.mutable.ArrayBuffer

import com.typesafe.scalalogging.StrictLogging
import monix.eval.Task
import spire.syntax.cfor._

import filodb.core.store._
import filodb.memory.{BlockManager, BlockMemFactory}
import filodb.memory.data.Shutdown
import filodb.memory.format.BinaryVector.BinaryVectorPtr
import filodb.memory.format.UnsafeUtils

/**
 * Result of populating raw chunks into a partition.
 * Contains the partition and information about whether all chunks were successfully loaded.
 *
 * @param partition The partition with loaded chunks
 * @param chunksSkipped Number of chunks that were skipped (e.g., due to insufficient memory)
 * @param chunksLoaded Number of chunks that were successfully loaded
 */
case class PopulateResult(
  partition: ReadablePartition,
  chunksSkipped: Int = 0,
  chunksLoaded: Int = 0
) {
  def isPartialResult: Boolean = chunksSkipped > 0
  def partialResultReason: Option[String] =
    if (chunksSkipped > 0)
      Some(s"Skipped $chunksSkipped chunks due to insufficient memory")
    else
      None
}

/**
  * This class is responsible for the storage of On-Demand Paged chunks from
  * ChunkSource (example, cassandra) to offheap block memory.  One of these should exist per shard.
  *
  * It is orchestrated via the RawChunkSource and RawToPartitionMaker API.  The makePartition task is called
  * for each incoming RawPartData.  This class will identify the right memstore TSPartition and populate it.
  * NOTE: for now these tasks must be run in serial and not concurrently, due to limitations in BlockManager.
  *
  * Buckets are created on demand depending on the end time of incoming chunks.  One bucket per flush interval.
  * Memory blocks in buckets older than chunkRetentionHours are all marked reclaimable (even if not full) and
  * buckets are cleaned up as memory pressure forces reclamation.  The effect is that there is always guaranteed
  * at least one block for ODP data for chunkRetentionHours.
  *
  * @param tsShard the TimeSeriesShard containing the time series for the given shard
  * @param blockManager The block manager to be used for block allocation
  */
class DemandPagedChunkStore(tsShard: TimeSeriesShard,
                            val blockManager: BlockManager)
extends RawToPartitionMaker with StrictLogging {

  import TimeSeriesShard._

  private val baseContext = Map("dataset" -> tsShard.ref.toString,
                                "shard"   -> tsShard.shardNum.toString)

  /*
   * Only one BlockMemFactory for ODP per shard needed (pooling not needed) since all ODP
   * allocations happen on a single thread
   */
  val memFactory = new BlockMemFactory(blockManager,
    tsShard.maxMetaSize, baseContext ++ Map("odp" -> "true"),
    markFullBlocksAsReclaimable = true)

  // scalastyle:off method.length
  /**
   * Stores raw chunks into offheap memory and populates chunks into partition.
   * Returns PopulateResult containing the partition and information about skipped chunks.
   */
  def populateRawChunks(rawPartition: RawPartData): Task[PopulateResult] = Task.eval { // note this is not async
    FiloSchedulers.assertThreadName(FiloSchedulers.PopulateChunksSched)
    // Find the right partition given the partition key
    tsShard.getPartition(rawPartition.partitionKey).map { tsPart =>
      logger.debug(s"Populating paged chunks for shard=${tsShard.shardNum} partId=${tsPart.partID}")
      tsShard.shardStats.partitionsPagedFromColStore.increment()
      var chunksSkippedDueToMemory = 0
      var chunksSuccessfullyPaged = 0

      // One chunkset at a time, load them into offheap and populate the partition
      // Populate newest chunk first so concurrent queries dont assume all data is populated in to chunk-map already
      rawPartition.chunkSetsTimeOrdered.reverseIterator.foreach { case RawChunkSet(infoBytes, rawVectors) =>
        // If the chunk is empty, skip it. If no call to allocateOffheap is made, then no check
        // is made to ensure that the block has room even for metadata. The call to endMetaSpan
        // might end up returning 0, because the last block doesn't have any room. It's
        // possible to guard against this by forcing an allocation, but it doesn't make sense
        // to allocate a block just for storing an unnecessary metadata entry.
        if (!rawVectors.isEmpty) {
          val chunkID = ChunkSetInfo.getChunkID(infoBytes)
          if (!tsPart.chunkmapContains(chunkID)) {
            // Calculate memory needed OUTSIDE synchronized block
            val estimatedBytesNeeded = rawVectors.map(_.remaining()).sum + tsPart.schema.data.blockMetaSize +
                                       (rawVectors.length * 100) // overhead for alignment, etc
            val blocksNeeded = Math.ceil(estimatedBytesNeeded.toDouble / blockManager.blockSizeInBytes).toInt
            val chunkPtrs = new ArrayBuffer[BinaryVectorPtr](rawVectors.length)
            var metaAddr: Long = 0
            // Chunks are paged newest first. Once one is skipped, skip the older ones too: loading them would
            // leave a gap in memory that later queries can't see and won't page in (odp-gap-free-paging-enabled)
            var shouldSkipChunk = chunksSkippedDueToMemory > 0 && tsShard.odpGapFreePaging
            if (!shouldSkipChunk) memFactory.synchronized {
              // Check availability INSIDE synchronized block for thread safety
              val freeBlocks = blockManager.numFreeBlocks
              // Check if we have enough memory (with safety margin)
              if (freeBlocks < (blocksNeeded + 1)) {
                shouldSkipChunk = true
                tsShard.shardStats.odpMemoryInsufficientBlockCount.increment(blocksNeeded + 1)
                logger.warn(s"Skipping chunk $chunkID for partId=${tsPart.partID} " +
                  s"shard=${tsShard.shardNum}: insufficient memory (need ~$blocksNeeded blocks, " +
                  s"have $freeBlocks). Query will return partial results.")
              } else {
                // Sufficient memory - proceed with allocation
                memFactory.startMetaSpan()
                val copied = try {
                  copyToOffHeap(rawVectors, memFactory, chunkPtrs)
                  true
                } catch {
                  case e: OutOfOdpBlocksException =>
                    // Other allocations (e.g. ingestion) took the free blocks after the check above.
                    // Skip the chunk as if the check had failed; the partly copied chunk is never used.
                    logger.warn(s"Skipping chunk $chunkID for partId=${tsPart.partID} " +
                      s"shard=${tsShard.shardNum}: ran out of blocks while paging it in " +
                      s"(need ~$blocksNeeded blocks, had $freeBlocks). Query will return partial results.", e)
                    false
                  case t: Throwable =>
                    // Any other error during allocation indicates serious problem - halt to avoid corruption
                    logger.error(s"Unexpected error when doing on-demand paging; shutting down.", t)
                    Shutdown.haltAndCatchFire(t)
                    false
                }
                if (copied) {
                  metaAddr = memFactory.endMetaSpan(writeMeta(_, tsPart.partID, infoBytes, chunkPtrs),
                    tsPart.schema.data.blockMetaSize.toShort)
                } else {
                  memFactory.abortMetaSpan()
                  shouldSkipChunk = true
                  tsShard.shardStats.odpMemoryInsufficientBlockCount.increment(blocksNeeded + 1)
                }
              }
            }

            // Process results outside synchronized block
            if (shouldSkipChunk) {
              chunksSkippedDueToMemory += 1
            } else {
              require(metaAddr != 0)
              val infoAddr = metaAddr + 4 // Important: don't point at partID
              val inserted = tsPart.addChunkInfoIfAbsent(chunkID, infoAddr)

              chunksSuccessfullyPaged += 1
              logger.debug(s"Populating paged chunk into memory chunkId=$chunkID inserted=$inserted " +
                s"partId=${tsPart.partID} shard=${tsShard.shardNum} ${tsPart.stringPartition}")
              if (!inserted) {
                logger.error(s"Chunks not copied to partId=${tsPart.partID} ${tsPart.stringPartition}, already has " +
                    s"chunk $chunkID. Chunk time range (${ChunkSetInfo.getStartTime(infoBytes)}, " +
                    s"${ChunkSetInfo.getEndTime(infoBytes)}) partition currentEarliestTime=${tsPart.earliestTime}")
              }
            }
          }
        }
      }

      // Update stats with actual paged chunks
      tsShard.shardStats.numChunksPagedIn.increment(chunksSuccessfullyPaged)
      // Log summary if any chunks were skipped
      if (chunksSkippedDueToMemory > 0) {
        logger.warn(s"ODP completed with partial results for partId=${tsPart.partID} " +
          s"shard=${tsShard.shardNum}: successfully paged $chunksSuccessfullyPaged chunks, " +
          s"skipped $chunksSkippedDueToMemory chunks due to memory constraints")
      }
      PopulateResult(tsPart, chunksSkippedDueToMemory, chunksSuccessfullyPaged)
    }.getOrElse {
      // This should never happen.  The code in OnDemandPagingShard pre-creates partitions before we ODP them.
      throw new RuntimeException(s"Partition [${new String(rawPartition.partitionKey, StandardCharsets.UTF_8)}] " +
        s"not found, this is bad")
    }
  }
  // scalastyle:on method.length

  /**
    * Copies the onHeap contents read from ColStore into off-heap using the given memFactory.
    * If an exception is thrown by this method, the tail of chunkPtrs sequence isn't filled in.
    *
    * @param chunkPtrs filled in by this method
    */
  private def copyToOffHeap(buffers: Array[ByteBuffer],
                            memFactory: BlockMemFactory,
                            chunkPtrs: ArrayBuffer[BinaryVectorPtr]): Unit = {
    cforRange { 0 until buffers.length } { i =>
      val buf = buffers(i)
      val (bufBase, bufOffset, bufLen) = UnsafeUtils.BOLfromBuffer(buf)
      val vectorAddr = memFactory.allocateOffheap(bufLen)
      UnsafeUtils.unsafe.copyMemory(bufBase, bufOffset, UnsafeUtils.ZeroPointer, vectorAddr, bufLen)
      chunkPtrs += vectorAddr
    }
  }

}
