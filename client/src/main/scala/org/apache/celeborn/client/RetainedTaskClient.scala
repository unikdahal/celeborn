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

import java.io.NotSerializableException
import java.util.concurrent.ConcurrentHashMap

import scala.concurrent.Future
import scala.reflect.ClassTag

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.metrics.source.Role
import org.apache.celeborn.common.protocol.{PartitionLocation, RpcNameConstants, TransportModuleConstants}
import org.apache.celeborn.common.rpc._
import org.apache.celeborn.common.util.Utils

/** Only Spark task payloads from the owning driver may supply a registration.
 * A retained executor can push to a registered primary and fetch sealed files
 * without opening a second SASL connection back to the manager. All other
 * operations, including revives, resolve the normal authenticated endpoint.
 */
final class RetainedTaskClient private (
    app: String,
    conf: CelebornConf,
    user: UserIdentifier,
    password: String,
    control: RetainedTaskManager)
  extends ShuffleClientImpl(app, conf, user, control, password) {

  def this(app: String, conf: CelebornConf, user: UserIdentifier, password: String,
      host: String, port: Int) =
    this(app, conf, user, password, new RetainedTaskManager(app, conf, password, host, port))

  def seedSingle(owner: String, id: Int, location: PartitionLocation): Unit = {
    require(owner == app && id > 0 && location.getId == 0 &&
      location.getMode == PartitionLocation.Mode.PRIMARY &&
      location.getHost.nonEmpty && location.getPushPort > 0, "Invalid retained task route")
    val single = new ConcurrentHashMap[Integer, PartitionLocation]()
    single.put(0, location)
    // A retried task may still carry the original location after a revive.
    // Never replace a route that the live client has already resolved.
    reducePartitionMap.putIfAbsent(id, single)
  }

  def managerOpened: Boolean = control.opened

  override def shutdown(): Unit = try super.shutdown() finally control.close()
}

/** The data client has a separate SASL bootstrap. This reference is local to
 * one App/term. Closing a client interrupts an outstanding endpoint lookup
 * without waiting for the network under the allocation lock.
 */
private[client] final class RetainedTaskManager(
    app: String, conf: CelebornConf, password: String, host: String, port: Int)
  extends RpcEndpointRef(conf) {
  require(host.nonEmpty && port > 0 && port <= 65535)
  override val address: RpcAddress = new RpcAddress(host, port)
  override val name: String = RpcNameConstants.LIFECYCLE_MANAGER_EP
  private val guard = new Object
  private var closed = false
  private var env: RpcEnv = _

  def opened: Boolean = guard.synchronized(env != null)

  private def environment(): RpcEnv = guard.synchronized {
    require(!closed, "Closed retained task manager")
    if (env == null) {
      val client = new ClientSaslContextBuilder().withAppId(app).withSaslUser(app)
        .withSaslPassword(password).build()
      val auth = new RpcSecurityContextBuilder().withClientSaslContext(client).build()
      env = RpcEnv.create(RpcNameConstants.SHUFFLE_CLIENT_SYS,
        TransportModuleConstants.RPC_APP_CLIENT_MODULE, Utils.localHostName(conf),
        0, conf, Role.CLIENT, Some(auth))
    }
    env
  }

  private lazy val target = environment().setupEndpointRef(
    address, name, conf.clientRpcMaxRetries, conf.clientRpcRetryWait)

  override def ask[T: ClassTag](message: Any, timeout: RpcTimeout): Future[T] =
    target.ask[T](message, timeout)

  override def send(message: Any): Unit = target.send(message)

  def close(): Unit = {
    val live = guard.synchronized {
      closed = true
      val captured = env
      env = null
      captured
    }
    if (live != null) live.shutdown()
  }

  private def writeReplace(): AnyRef =
    throw new NotSerializableException("Retained manager credentials cannot leave the executor")
}
