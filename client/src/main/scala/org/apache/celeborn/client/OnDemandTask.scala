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

import java.util.concurrent.ScheduledFuture

/** Start a periodic job at most once, including when its first request
 * races shutdown. The owner shuts down its executor after cancel returns.
 */
private[client] final class OnDemandTask(schedule: => Option[ScheduledFuture[_]]) {
  private var future = Option.empty[ScheduledFuture[_]]
  private var stopped = false

  def ensureStarted(): Unit = synchronized {
    if (!stopped && future.isEmpty) future = schedule
  }

  def cancel(): Unit = synchronized {
    stopped = true
    future.foreach(_.cancel(true))
    future = None
  }
}
