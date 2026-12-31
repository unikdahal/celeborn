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

import java.util.concurrent.{ScheduledFuture, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean

import scala.collection.mutable.ArrayBuffer

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.metrics.source.Role
import org.apache.celeborn.common.protocol.{RpcNameConstants, TransportModuleConstants}
import org.apache.celeborn.common.rpc._
import org.apache.celeborn.common.util.ThreadUtils

/** Lease a listener to exactly one term. Keep server I/O and dispatcher threads
 * warm, never the application secret, manager, mailbox or shuffle state.
 */
private[client] object RetainedListeners {
  private val idle = ArrayBuffer.empty[Listener]
  private lazy val clock =
    ThreadUtils.newDaemonSingleThreadScheduledExecutor("celeborn-listener-expiry")

  private class Listener(val host: String, conf: CelebornConf) {
    val settings = conf.getAll.toMap
    val registry = new RetainedListenerRegistry
    val env = RpcEnv.create(
      RpcNameConstants.LIFECYCLE_MANAGER_SYS,
      TransportModuleConstants.RPC_LIFECYCLEMANAGER_MODULE,
      host, 0, conf.clone, Role.CLIENT,
      Some(RpcSecurityContext(serverSaslContext = Some(
        new ServerSaslContextBuilder().withSecretRegistry(registry).build()))))
    var expiry: ScheduledFuture[_] = _
    var generation = 0L
  }

  final class Lease private[RetainedListeners] (listener: Listener, app: String) {
    val env: RpcEnv = listener.env
    private val closed = new AtomicBoolean()
    def release(): Unit = if (closed.compareAndSet(false, true)) {
      listener.registry.unregister(app)
      recycle(listener)
    }
  }

  def acquire(host: String, conf: CelebornConf, app: String, password: String): Lease = {
    val settings = conf.getAll.toMap
    val cached = synchronized {
      val i = idle.indexWhere(l => l.host == host && l.settings == settings)
      if (i < 0) None else {
        val l = idle.remove(i)
        l.generation += 1
        l.expiry.cancel(false)
        Some(l)
      }
    }
    val listener = cached.getOrElse(new Listener(host, conf))
    listener.registry.register(app, password)
    new Lease(listener, app)
  }

  private def recycle(l: Listener): Unit = {
    val discard = synchronized {
      if (idle.length >= 8) true
      else {
        idle += l
        val epoch = l.generation
        l.expiry = clock.schedule(new Runnable {
          override def run(): Unit = {
            val close = RetainedListeners.synchronized {
              val i = idle.indexOf(l)
              if (i < 0 || epoch != l.generation) false
              else {
                idle.remove(i)
                true
              }
            }
            if (close) l.env.shutdown()
          }
        }, 30L, TimeUnit.SECONDS)
        false
      }
    }
    if (discard) l.env.shutdown()
  }
}
