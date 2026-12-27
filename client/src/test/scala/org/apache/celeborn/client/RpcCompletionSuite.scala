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
