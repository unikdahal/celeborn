/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.celeborn.client

import java.util.concurrent.TimeUnit

import scala.concurrent.{Future, Promise}

import org.apache.celeborn.CelebornFunSuite

class RpcCompletionSuite extends CelebornFunSuite {
  test("retained task routing leaves control cold and never rolls back a revived location") {
    import org.apache.celeborn.common.CelebornConf
    import org.apache.celeborn.common.identity.UserIdentifier
    import org.apache.celeborn.common.protocol.PartitionLocation
    val app = "rha1_ha00000000000000000000000000000001_1"
    val conf = new CelebornConf()
    conf.set("celeborn.auth.enabled", "true")
    conf.set("celeborn.client.shuffle.integrityCheck.enabled", "false")
    val user = new UserIdentifier("tenant", "test")
    val client = new RetainedTaskClient(app, conf, user, java.util.UUID.randomUUID().toString,
      "localhost", 1)
    def location(epoch: Int) = new PartitionLocation(0, epoch, "localhost",
      1111, 1112, 1113, 1114, PartitionLocation.Mode.PRIMARY, null)
    try {
      intercept[IllegalArgumentException](client.seedSingle(app + "1", 1, location(1)))
      assert(client.reducePartitionMap.isEmpty)
      client.seedSingle(app, 1, location(1))
      val slots = client.getPartitionLocation(1, 2, 1)
      slots.put(0, location(2))
      client.seedSingle(app, 1, location(1))
      assert(client.getPartitionLocation(1, 2, 1).get(0).getEpoch == 2)
      client.drainRetainedAttempt(1, 0, 9)
      assert(!client.managerOpened)
      val bytes = new java.io.ByteArrayOutputStream()
      val out = new java.io.ObjectOutputStream(bytes)
      try intercept[java.io.NotSerializableException](out.writeObject(client.lifecycleManagerRef))
      finally out.close()
    } finally client.shutdown()
    assert(!client.managerOpened)
  }

  test("split commits drain on last completion and retain errors after the count reaches zero") {
    import java.io.IOException
    import java.util.concurrent.{Callable, CountDownLatch, Executors, TimeoutException}

    def pending(n: Int) = {
      val info = CommitManager.newCommittedInfo()
      info.allInFlightCommitRequestNum.set(n)
      info
    }
    val executor = Executors.newSingleThreadExecutor()
    try {
      val partial = pending(2)
      val started = new CountDownLatch(1)
      val result = executor.submit(new Callable[Unit] {
        override def call(): Unit = partial.synchronized {
          started.countDown()
          partial.awaitBatches(30000)
        }
      })
      assert(started.await(5, TimeUnit.SECONDS))
      partial.completeBatch(1)
      assert(!result.isDone)
      partial.completeBatch(1)
      result.get(5, TimeUnit.SECONDS)
      partial.awaitBatches(0)
      val failed = pending(1)
      val broken = new IOException("failed to commit a split file")
      failed.failBatch(broken)
      failed.failBatch(new IOException("second failure"))
      failed.completeBatch(1)
      assert(intercept[IOException](failed.awaitBatches(0)).getCause eq broken)
      val late = pending(1)
      assert(intercept[IOException](late.awaitBatches(1)).getCause.isInstanceOf[TimeoutException])
      late.completeBatch(1)
      assert(intercept[IOException](late.awaitBatches(1)).getCause.isInstanceOf[TimeoutException])
      val cancelled = pending(1)
      Thread.currentThread().interrupt()
      try {
        assert(intercept[IOException](cancelled.awaitBatches(30000)).getCause
          .isInstanceOf[InterruptedException])
        assert(Thread.currentThread().isInterrupted)
      } finally Thread.interrupted()
    } finally executor.shutdownNow()
  }

  test("retained winner election is complete, exclusive and isolated from late attempts") {
    import java.util.concurrent.{Callable, CyclicBarrier, Executors, ThreadPoolExecutor}
    import org.apache.celeborn.client.commit.ReducePartitionCommitHandler
    import org.apache.celeborn.common.CelebornConf

    val pool = Executors.newFixedThreadPool(2).asInstanceOf[ThreadPoolExecutor]
    try {
      val stages = new CommitManager.CommittedPartitionInfo
      val workers = new LifecycleManager.ShuffleAllocatedWorkers
      def handler(integrity: Boolean) = {
        val conf = new CelebornConf()
        conf.set("celeborn.client.shuffle.integrityCheck.enabled", integrity.toString)
        new ReducePartitionCommitHandler("rha1_ha00000000000000000000000000000001_1",
          conf, workers, stages, null, pool, null, null)
      }
      val h = handler(false)
      val crc = handler(true)
      crc.registerShuffle(1, 2, false, 1)
      intercept[IllegalArgumentException](crc.acceptRetainedWinners(1, Array(1, 2)))
      intercept[IllegalArgumentException](h.acceptRetainedWinners(1, Array(1, 2)))
      h.registerShuffle(1, 2, false, 1)
      intercept[IllegalArgumentException](h.acceptRetainedWinners(1, Array(1)))
      intercept[IllegalArgumentException](h.acceptRetainedWinners(1, Array(1, -1)))
      assert(h.getMapperAttempts(1).sameElements(Array(-1, -1)))
      val barrier = new CyclicBarrier(2)
      val votes = Seq(Array(1, 2), Array(3, 4)).map { ids =>
        pool.submit(new Callable[Option[Array[Int]]] {
          override def call(): Option[Array[Int]] = {
            barrier.await(5, TimeUnit.SECONDS)
            try {
              h.acceptRetainedWinners(1, ids)
              val saved = ids.clone()
              ids(0) = 99
              Some(saved)
            } catch {
              case _: IllegalArgumentException => None
            }
          }
        })
      }
      val accepted = votes.flatMap(_.get(10, TimeUnit.SECONDS))
      assert(accepted.length == 1)
      assert(h.areAllMapperAttemptsFinished(1))
      def vote(id: Int) = h.finishMapperAttempt(id, 0, 71, 2,
        -1, null, _ => (), 1, Array.empty[Int], Array.empty[Long])
      assert(vote(1) == (false, false))
      assert(h.getMapperAttempts(1).sameElements(accepted.head))
      h.registerShuffle(2, 2, false, 1)
      assert(vote(2) == (true, false))
      intercept[IllegalArgumentException](h.acceptRetainedWinners(2, Array(1, 2)))
      assert(h.getMapperAttempts(2).sameElements(Array(71, -1)))
      // All outstanding split requests already returned. The background
      // failure must still reach stage end and every later reader.
      val stage = CommitManager.newCommittedInfo()
      stages.put(1, stage)
      val lost = new java.io.IOException("failed batch")
      stage.failBatch(lost)
      assert(intercept[java.io.IOException](h.tryFinalCommit(1, _ => ())).getCause eq lost)
      assert(h.isStageEnd(1) && h.isStageDataLost(1))
      assert(!h.tryFinalCommit(1, _ => ()))
      assert(!h.waitStageEnd(1)._1)
    } finally pool.shutdownNow()
  }

  test("on-demand timers start once and cannot restart after concurrent cancellation") {
    import java.util.concurrent.{Callable, CountDownLatch, Executors}
    import java.util.concurrent.atomic.AtomicInteger

    val executor = Executors.newSingleThreadScheduledExecutor()
    val workers = Executors.newFixedThreadPool(8)
    try {
      val started = new AtomicInteger()
      val ticked = new CountDownLatch(1)
      def task() = new OnDemandTask({
        started.incrementAndGet()
        Some(executor.scheduleWithFixedDelay(new Runnable {
          override def run(): Unit = ticked.countDown()
        }, 0, 1, TimeUnit.DAYS))
      })
      val running = task()
      val cancelled = task()
      cancelled.cancel()
      cancelled.ensureStarted()
      assert(started.get() == 0)
      val first = (1 to 32).map(_ => workers.submit(new Callable[Unit] {
        override def call(): Unit = running.ensureStarted()
      }))
      first.foreach(_.get(10, TimeUnit.SECONDS))
      assert(ticked.await(10, TimeUnit.SECONDS) && started.get() == 1)
      running.cancel()
      val racing = task()
      val calls = (1 to 32).map(i => workers.submit(new Callable[Unit] {
        override def call(): Unit = if (i % 3 == 0) racing.cancel() else racing.ensureStarted()
      }))
      calls.foreach(_.get(10, TimeUnit.SECONDS))
      val count = started.get()
      racing.ensureStarted()
      assert(count <= 2 && count == started.get())
      executor.shutdown()
      assert(executor.awaitTermination(10, TimeUnit.SECONDS))
    } finally {
      workers.shutdownNow()
      executor.shutdownNow()
    }
  }


  test("a reused listener fences the preceding authenticated connection") {
    import org.apache.celeborn.common.CelebornConf
    import org.apache.celeborn.common.metrics.source.Role
    import org.apache.celeborn.common.protocol.{RetainedApplication, RpcNameConstants, TransportModuleConstants}
    import org.apache.celeborn.common.rpc._

    val conf = new CelebornConf(false)
    def id(term: Int) = RetainedApplication.name("ha" + "3" * 32, term.toLong)
    def key(term: Int) = "test-password-" + term
    def acquire(term: Int) = {
      val lease = RetainedListeners.acquire("localhost", conf, id(term), key(term))
      val ref = lease.env.setupEndpoint(id(term), new RpcEndpoint {
        override val rpcEnv: RpcEnv = lease.env
        override def receiveAndReply(ctx: RpcCallContext): PartialFunction[Any, Unit] = {
          case "get" => ctx.reply(term)
        }
      })
      (lease, ref)
    }
    def client(term: Int) = RpcEnv.create("client", TransportModuleConstants.RPC_APP_CLIENT_MODULE,
      "localhost", 0, conf, Role.CLIENT, Some(RpcSecurityContext(clientSaslContext = Some(
        new ClientSaslContextBuilder().withAppId(id(term)).withSaslUser(id(term))
          .withSaslPassword(key(term)).build()))))
    val (first, firstRef) = acquire(1)
    val old = client(1)
    try {
      val stale = old.setupEndpointRef(first.env.address, RpcNameConstants.LIFECYCLE_MANAGER_EP)
      assert(stale.askSync[Int]("get") == 1)
      first.env.stop(firstRef)
      first.release()
      val (second, secondRef) = acquire(2)
      val current = client(2)
      try {
        assert(first.env eq second.env)
        val fresh = current.setupEndpointRef(second.env.address, RpcNameConstants.LIFECYCLE_MANAGER_EP)
        assert(fresh.askSync[Int]("get") == 2)
        intercept[Exception] { stale.askSync[Int]("get") }
        assert(fresh.askSync[Int]("get") == 2)
      } finally {
        current.shutdown()
        second.env.stop(secondRef)
        second.release()
      }
    } finally {
      old.shutdown()
      first.release()
    }
  }


  test("local prefetch and remote mappers share a registration with independent response cursors") {
    import java.nio.ByteBuffer
    import org.apache.celeborn.common.CelebornConf
    import org.apache.celeborn.common.metrics.source.Role
    import org.apache.celeborn.common.network.client.RpcResponseCallback
    import org.apache.celeborn.common.network.protocol.SerdeVersion
    import org.apache.celeborn.common.protocol.TransportModuleConstants
    import org.apache.celeborn.common.protocol.message.ControlMessages.RegisterShuffleResponse
    import org.apache.celeborn.common.protocol.message.StatusCode
    import org.apache.celeborn.common.rpc.RpcEnv
    import org.apache.celeborn.common.rpc.netty._

    val env = RpcEnv.create("test", TransportModuleConstants.RPC_MODULE, "localhost", 0,
      new CelebornConf(), Role.CLIENT, None).asInstanceOf[NettyRpcEnv]
    try {
      val response = RegisterShuffleResponse(StatusCode.SUCCESS, Array.empty, SerdeVersion.V1)
      var sizes = Vector.empty[Int]
      val callback = new RpcResponseCallback {
        override def onSuccess(bytes: ByteBuffer): Unit = {
          sizes :+= bytes.remaining()
          bytes.position(bytes.limit())
        }
        override def onFailure(error: Throwable): Unit = throw error
      }
      val first = Promise[Any]()
      val local = new LocalNettyRpcCallContext(env.address, first)
      def remote = new RemoteNettyRpcCallContext(env, callback, env.address, null)
      var cached: ByteBuffer = null
      val broken = new RemoteNettyRpcCallContext(env, new RpcResponseCallback {
        override def onSuccess(bytes: ByteBuffer): Unit = throw new java.io.IOException("closed")
        override def onFailure(error: Throwable): Unit = fail("duplicate callback")
      }, env.address, null)
      LifecycleManager.replyReduce(Seq(local, remote, broken, remote), response, bytes => cached = bytes)
      assert(first.future.value.get.get == response)
      assert(cached.remaining() > 0 && sizes == Vector.fill(2)(cached.remaining()))
    } finally {
      env.shutdown()
      env.awaitTermination()
    }
  }

  test("completion racing the wait cannot be lost or exhaust the retry budget") {
    val completion = new RpcCompletion
    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
    (1 to 256).foreach { i =>
      val status = Promise[Int]()
      val observed = completion.track(status.future)
      status.success(i)
      assert(completion.awaitChange(deadline))
      assert(observed.value.get.get == i)
    }
    assert(!completion.awaitChange(System.nanoTime()))
  }

  test("failed RPCs and their replacements keep independent results") {
    val completion = new RpcCompletion
    val failure = new IllegalStateException("rejected")
    val failed = completion.track(Future.failed[Int](failure))
    val retry = completion.track(Future.successful(1))
    assert(completion.awaitChange(System.nanoTime() + TimeUnit.SECONDS.toNanos(5)))
    assert(failed.value.get.failed.get eq failure)
    assert(retry.value.get.get == 1)
  }

  test("blocked group wakes on interruption") {
    val completion = new RpcCompletion
    Thread.currentThread().interrupt()
    intercept[InterruptedException] {
      completion.awaitChange(System.nanoTime() + TimeUnit.SECONDS.toNanos(5))
    }
    assert(!Thread.interrupted())
  }
}
