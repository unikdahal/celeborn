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

package org.apache.celeborn.common.rpc.netty

import java.util.concurrent._
import java.util.concurrent.atomic.AtomicLong

import scala.util.Try

import org.apache.celeborn.common.metrics.source.ThreadPoolSource

/** Shared execution capacity only. No task, timer, client, SASL context or
 * connection is reused after its owner completes. Keep blocking connects off
 * the Netty loops and separate from deadlines, including during a partition.
 */
private[netty] object RetainedRpcWorkers {
  // The five-argument constructor avoids inheriting Spark local properties,
  // security context and other tenant thread-locals. Stay private on Java 8.
  private val constructor = Try(classOf[Thread].getConstructor(
    classOf[ThreadGroup], classOf[Runnable], classOf[String],
    java.lang.Long.TYPE, java.lang.Boolean.TYPE)).toOption

  def supported: Boolean = constructor.isDefined

  private def threads(name: String): ThreadFactory = new ThreadFactory {
    private val sequence = new AtomicLong()
    override def newThread(r: Runnable): Thread = {
      val t = constructor.get.newInstance(null, r, s"celeborn-retained-$name-${sequence.incrementAndGet()}",
        Long.box(0L), Boolean.box(false))
      t.setDaemon(true)
      t.setContextClassLoader(getClass.getClassLoader)
      t
    }
  }

  // A burst cannot create an unbounded backlog of connects holding SASL keys.
  // Rejected work fails the owning outbox, never runs on the submitting thread.
  lazy val connects: ThreadPoolExecutor = {
    val pool = new ThreadPoolExecutor(16, 64, 30L, TimeUnit.SECONDS,
      new ArrayBlockingQueue[Runnable](128), threads("connect"))
    pool.allowCoreThreadTimeOut(true)
    ThreadPoolSource.registerSource("celeborn-retained-connect", pool)
    pool
  }

  lazy val deadlines: ScheduledThreadPoolExecutor = {
    val pool = new ScheduledThreadPoolExecutor(2, threads("deadline"))
    pool.setRemoveOnCancelPolicy(true)
    ThreadPoolSource.registerSource("celeborn-retained-deadline", pool)
    pool
  }
}
