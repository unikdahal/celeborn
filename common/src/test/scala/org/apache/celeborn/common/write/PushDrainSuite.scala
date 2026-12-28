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

package org.apache.celeborn.common.write

import java.io.IOException
import java.util.concurrent.{Callable, ExecutionException, FutureTask, TimeUnit}

import org.apache.celeborn.CelebornFunSuite
import org.apache.celeborn.common.CelebornConf

class PushDrainSuite extends CelebornFunSuite {
  private def pending(timeout: String = "60s", interval: String = "30s"): PushState = {
    val conf = new CelebornConf()
      .set("celeborn.client.push.limit.inFlight.timeout", timeout)
      .set("celeborn.client.push.limit.inFlight.sleepInterval", interval)
    val state = new PushState(conf)
    state.addBatch(1, 64, "worker")
    state
  }

  private def draining(state: PushState)(body: (Thread, FutureTask[Boolean]) => Unit): Unit = {
    val result = new FutureTask[Boolean](new Callable[Boolean] {
      override def call(): Boolean = state.limitZeroInFlight()
    })
    val thread = new Thread(result)
    thread.setDaemon(true)
    thread.start()
    try {
      val start = System.nanoTime()
      while (thread.getState != Thread.State.TIMED_WAITING && !result.isDone &&
          System.nanoTime() - start < TimeUnit.SECONDS.toNanos(5)) Thread.sleep(1)
      assert(thread.getState == Thread.State.TIMED_WAITING)
      body(thread, result)
    } finally {
      thread.interrupt()
      thread.join(5000)
      assert(!thread.isAlive)
    }
  }

  test("only the final callback wakes mapper end, including a worker replacement") {
    val state = pending()
    draining(state) { (_, result) =>
      state.addBatch(1, 64, "replacement")
      state.removeBatch(1, "worker")
      assert(!result.isDone)
      state.removeBatch(1, "replacement")
      assert(!result.get(5, TimeUnit.SECONDS))
    }
    assert(!state.limitZeroInFlight())
  }

  test("cleanup and interrupted waits do not strand mappers") {
    val state = pending()
    draining(state) { (_, result) =>
      state.cleanup()
      assert(!result.get(5, TimeUnit.SECONDS))
    }
    draining(pending()) { (thread, result) =>
      thread.interrupt()
      val e = intercept[ExecutionException](result.get(5, TimeUnit.SECONDS))
      assert(e.getCause.getCause.isInstanceOf[InterruptedException])
    }
  }

  test("failed pushes without a final callback surface the original exception") {
    val state = pending(interval = "100ms")
    draining(state) { (_, result) =>
      val error = new IOException("failed push")
      state.exception.set(error)
      val e = intercept[ExecutionException](result.get(5, TimeUnit.SECONDS))
      assert(e.getCause eq error)
    }
  }

  test("timeout shorter than the poll interval checks the counter and respects the deadline") {
    val state = pending(timeout = "25ms")
    assert(state.limitZeroInFlight())
    state.removeBatch(1, "worker")
    assert(!state.limitZeroInFlight())
  }
}
