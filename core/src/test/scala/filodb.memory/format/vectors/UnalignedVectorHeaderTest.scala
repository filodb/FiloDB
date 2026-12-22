package filodb.memory.format.vectors

import filodb.memory.{BlockMemFactory, EvictionLock, MemoryStats, PageAlignedBlockManager}
import filodb.memory.format._

/**
 * BlockMemFactory does not align allocations, and DeltaDeltaAppendingVector places an inner
 * IntBinaryVector header at +20. So encoded vectors' length words can land at any address.
 * Header updates must use plain stores: on arm64, a store-release (putOrderedInt) or CAS
 * (getAndAddInt) that crosses a 16-byte boundary faults with java.lang.InternalError, and on
 * x86 a locked RMW across a cache line is a split lock.
 *
 * On x86 this test passes regardless; it guards the arm64 (Apple silicon / Graviton) path.
 */
class UnalignedVectorHeaderTest extends NativeVectorTest {
  it("should encode timestamps into BlockMemFactory at every 16-byte alignment") {
    val blockStore = new PageAlignedBlockManager(10 * 1024 * 1024,
      new MemoryStats(Map("test" -> "test")), null, 16, new EvictionLock)
    val blockFactory = new BlockMemFactory(blockStore, 24, Map("test" -> "test"), true)

    // Irregular timestamps so optimize() yields a DeltaDelta vector with an inner Int appender,
    // rather than a constant-slope vector that has no appendable inner header.
    val timestamps = (0 until 250).map(i => 1000000L + i * 10000L + (i * 7) % 13)

    for { target <- 0 until 16 } {
      // Pad the current block so the next allocation starts at address % 16 == target
      val cur = ((blockFactory.currentBlock.address + blockFactory.currentBlock.position()) % 16).toInt
      val pad = (target - cur + 16) % 16
      if (pad > 0) blockFactory.allocateOffheap(pad)

      val writeBuffer = LongBinaryVector.appendingVectorNoNA(memFactory, timestamps.length)
      timestamps.foreach(ts => writeBuffer.addData(ts) shouldEqual Ack)

      // Errors such as InternalError are VirtualMachineErrors; catch them explicitly so the failure
      // message names the alignment instead of aborting the whole suite.
      val optimized = try {
        writeBuffer.optimize(blockFactory)
      } catch {
        case t: Throwable =>
          fail(s"optimize failed at vector address % 16 == $target " +
               s"(DeltaDelta inner header % 16 == ${(target + 20) % 16}): $t")
      } finally {
        writeBuffer.dispose()
      }

      withClue(s"vector address % 16 == $target: ") {
        (optimized % 16).toInt shouldEqual target
        BinaryVector.vectorType(acc, optimized) shouldEqual
          WireFormat(WireFormat.VECTORTYPE_DELTA2, WireFormat.SUBTYPE_INT_NOMASK)
        LongBinaryVector(acc, optimized).toBuffer(acc, optimized).toList shouldEqual timestamps
      }
    }
  }
}
