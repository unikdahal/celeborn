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

import java.util.concurrent.{ArrayBlockingQueue, TimeUnit}

import scala.concurrent.Future

import org.apache.celeborn.common.util.ThreadUtils

/** One coalescing wakeup for a group of worker RPCs. Callbacks never process
 * responses or mutate the caller's pending list. A completion between scanning
 * that list and blocking leaves a notification for the next poll.
 */
private[client] final class RpcCompletion {
  private val changed = new ArrayBlockingQueue[java.lang.Boolean](1)

  def track[A](future: Future[A]): Future[A] = {
    future.onComplete { _ =>
      changed.offer(java.lang.Boolean.TRUE)
      ()
    }(ThreadUtils.sameThread)
    future
  }

  // Keep the former 50 ms upper bound for housekeeping such as checking a
  // per-worker retry deadline. Wakeups do not spend 50 ms of the RPC budget.
  def awaitChange(deadlineNanos: Long): Boolean = {
    val remaining = deadlineNanos - System.nanoTime()
    if (remaining <= 0) {
      false
    } else {
      changed.poll(math.min(remaining, TimeUnit.MILLISECONDS.toNanos(50)), TimeUnit.NANOSECONDS)
      true
    }
  }
}
