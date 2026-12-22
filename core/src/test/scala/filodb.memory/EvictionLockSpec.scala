package filodb.memory

import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.{Await, Future}
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._

import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

class EvictionLockSpec extends AnyFunSpec with Matchers {

  it("should acquire the exclusive lock right away when no query holds it") {
    val lock = new EvictionLock()
    lock.tryExclusiveReclaimLock(1000) shouldEqual true
    lock.releaseExclusive()
  }

  it("should acquire the exclusive lock once queries holding it release") {
    val lock = new EvictionLock()
    lock.acquireSharedLock(100, "q1", "q1") shouldEqual true
    val exclusive = Future(lock.tryExclusiveReclaimLock(5000))
    Thread.sleep(300)
    lock.releaseSharedLock("q1")
    Await.result(exclusive, 5.seconds) shouldEqual true
    lock.releaseExclusive()
  }

  it("should let new queries in within one attempt window while waiting for the exclusive lock") {
    val lock = new EvictionLock()
    lock.acquireSharedLock(100, "long-query", "long") shouldEqual true
    val exclusive = Future(lock.tryExclusiveReclaimLock(4000))
    try {
      Thread.sleep(1500) // past the point where uncapped attempt windows grow beyond a second
      val start = System.currentTimeMillis()
      val acquired = lock.acquireSharedLock(EvictionLock.maxAttemptWaitMillis + 200, "new-query", "new")
      withClue(s"new query waited ${System.currentTimeMillis() - start}ms: ") { acquired shouldEqual true }
      lock.releaseSharedLock("new-query")
    } finally {
      lock.releaseSharedLock("long-query")
    }
    Await.result(exclusive, 10.seconds) shouldEqual true
    lock.releaseExclusive()
  }

  it("should give up once finalTimeoutMillis has elapsed in total") {
    val lock = new EvictionLock()
    lock.acquireSharedLock(100, "long-query", "long") shouldEqual true
    try {
      val start = System.currentTimeMillis()
      lock.tryExclusiveReclaimLock(1000) shouldEqual false
      val elapsed = System.currentTimeMillis() - start
      elapsed should (be >= 1000L and be < 1000L + EvictionLock.maxAttemptWaitMillis + 200)
    } finally {
      lock.releaseSharedLock("long-query")
    }
  }

  it("should run betweenAttempts work while waiting, so a query holding the lock is not stuck behind us") {
    val lock = new EvictionLock()
    lock.acquireSharedLock(100, "query", "q") shouldEqual true
    val runs = new AtomicInteger(0)
    // The query holding the lock is waiting on work that only this (waiting) thread can do.
    val acquired = lock.tryExclusiveReclaimLock(5000, () => {
      if (runs.incrementAndGet() == 3) lock.releaseSharedLock("query")
    })
    acquired shouldEqual true
    runs.get should be >= 3
    lock.releaseExclusive()
  }
}
