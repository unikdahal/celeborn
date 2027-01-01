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

import java.util.concurrent.ExecutionException

import scala.concurrent.duration._

import org.mockito.Mockito.mock
import org.scalatest.concurrent.{Signaler, ThreadSignaler, TimeLimits}

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.exception.CelebornException
import org.apache.celeborn.common.metrics.source.Role
import org.apache.celeborn.common.network.client.TransportClient
import org.apache.celeborn.common.network.sasl.SecretRegistryImpl
import org.apache.celeborn.common.protocol.TransportModuleConstants
import org.apache.celeborn.common.rpc._

class NettyRpcEnvSuite extends RpcEnvSuite with TimeLimits {

  final protected val transportModule = TransportModuleConstants.RPC_MODULE

  implicit private val signaler: Signaler = ThreadSignaler

  override def createRpcEnv(
      conf: CelebornConf,
      name: String,
      port: Int,
      clientMode: Boolean = false): RpcEnv = {
    val config = RpcEnvConfig(
      conf,
      "test",
      transportModule,
      "localhost",
      "localhost",
      port,
      0,
      Role.CLIENT,
      None,
      None)
    new NettyRpcEnvFactory().create(config)
  }

  test("retained service and executor clients ask over SASL without opening listeners") {
    val app = "rha1_ha00000000000000000000000000000000_1"
    val password = java.util.UUID.randomUUID().toString
    val registry = new SecretRegistryImpl()
    registry.register(app, password)
    val serverSecurity = RpcSecurityContext(
      serverSaslContext = Some(new ServerSaslContextBuilder().withSecretRegistry(registry).build()))
    val clientSecurity = RpcSecurityContext(clientSaslContext = Some(
      new ClientSaslContextBuilder().withAppId(app).withSaslUser(app)
        .withSaslPassword(password).build()))
    val conf = createCelebornConf()
    val server = RpcEnv.create(
      "retained-manager",
      TransportModuleConstants.RPC_LIFECYCLEMANAGER_MODULE,
      "localhost",
      0,
      conf,
      Role.CLIENT,
      Some(serverSecurity))
    try {
      assert(server.address != null)
      server.setupEndpoint("echo", new RpcEndpoint {
        override val rpcEnv: RpcEnv = server
        override def receiveAndReply(context: RpcCallContext): PartialFunction[Any, Unit] = {
          case msg => context.reply(msg)
        }
      })
      Seq(
        TransportModuleConstants.RPC_SERVICE_MODULE,
        TransportModuleConstants.RPC_APP_CLIENT_MODULE).foreach { module =>
        val client = RpcEnv.create(
          "retained-client",
          module,
          "localhost",
          0,
          conf,
          Role.CLIENT,
          Some(clientSecurity))
        try {
          assert(client.address == null)
          val ref = client.setupEndpointRef(server.address, "echo")
          assert(ref.askSync[String]("hello") == "hello")
          intercept[IllegalArgumentException] {
            client.setupEndpoint("invalid", new RpcEndpoint {
              override val rpcEnv: RpcEnv = client
            })
          }
        } finally {
          client.shutdown()
          client.awaitTermination()
        }
      }
    } finally {
      server.shutdown()
      server.awaitTermination()
    }
  }

  test("retained outbound workers isolate credentials, cancellation and timeouts") {
    val conf = createCelebornConf()
    conf.set("celeborn.client.retained.shareRpcWorkers.enabled", "true")
    val registry = new SecretRegistryImpl()
    def client(app: String): NettyRpcEnv = {
      val password = java.util.UUID.randomUUID().toString
      registry.register(app, password)
      val context = RpcSecurityContext(clientSaslContext = Some(
        new ClientSaslContextBuilder().withAppId(app).withSaslUser(app)
          .withSaslPassword(password).build()))
      RpcEnv.create("retained-client", TransportModuleConstants.RPC_APP_CLIENT_MODULE,
        "localhost", 0, conf, Role.CLIENT, Some(context)).asInstanceOf[NettyRpcEnv]
    }
    val auth = RpcSecurityContext(serverSaslContext = Some(
      new ServerSaslContextBuilder().withSecretRegistry(registry).build()))
    val server = RpcEnv.create("manager", TransportModuleConstants.RPC_LIFECYCLEMANAGER_MODULE,
      "localhost", 0, conf, Role.CLIENT, Some(auth))
    val a = client("rha1_ha00000000000000000000000000000001_1")
    val b = client("rha1_ha00000000000000000000000000000002_1")
    val received = new java.util.concurrent.CountDownLatch(1)
    try {
      assert(!server.asInstanceOf[NettyRpcEnv].sharedWorkers)
      if (RetainedRpcWorkers.supported) {
        assert(a.sharedWorkers && b.sharedWorkers)
        assert(a.clientConnectionExecutor eq b.clientConnectionExecutor)
        assert(a.clientFactory ne b.clientFactory)
        val local = new InheritableThreadLocal[String]()
        local.set("request context")
        try {
          assert(a.clientConnectionExecutor.submit(new java.util.concurrent.Callable[String] {
            override def call(): String = local.get()
          }).get(5, java.util.concurrent.TimeUnit.SECONDS) == null)
        } finally local.remove()
      }
      server.setupEndpoint("isolation", new RpcEndpoint {
        override val rpcEnv: RpcEnv = server
        override def receiveAndReply(context: RpcCallContext): PartialFunction[Any, Unit] = {
          case "hold" => received.countDown()
          case msg => context.reply(msg)
        }
      })
      val first = a.setupEndpointRef(server.address, "isolation")
      val second = b.setupEndpointRef(server.address, "isolation")
      val held = first.ask[String]("hold", new RpcTimeout(60.seconds, "test"))
      assert(received.await(5, java.util.concurrent.TimeUnit.SECONDS))
      a.shutdown()
      if (a.sharedWorkers) {
        intercept[RpcEnvStoppedException](scala.concurrent.Await.result(held, 5.seconds))
        assert(a.pendingAsks == 0)
      }
      intercept[RpcTimeoutException] {
        scala.concurrent.Await.result(
          second.ask[String]("hold", new RpcTimeout(100.millis, "test")), 5.seconds)
      }
      assert(second.askSync[String]("ok") == "ok")
    } finally {
      a.shutdown()
      b.shutdown()
      server.shutdown()
      a.awaitTermination()
      b.awaitTermination()
      server.awaitTermination()
    }
  }

  test("non-existent endpoint") {
    val uri = RpcEndpointAddress(env.address, "nonexist-endpoint").toString
    val e = intercept[CelebornException] {
      env.setupEndpointRef(env.address, "nonexist-endpoint")
    }
    assert(e.getCause.isInstanceOf[RpcEndpointNotFoundException])
    assert(e.getCause.getMessage.contains(uri))
  }

  test("ask through a stopped RPC environment fails immediately") {
    val endpointName = "stopped-rpc-env"
    env.setupEndpoint(
      endpointName,
      new RpcEndpoint {
        override val rpcEnv: RpcEnv = env
        override def receiveAndReply(context: RpcCallContext): PartialFunction[Any, Unit] = {
          case message => context.reply(message)
        }
      })
    val clientEnv = createRpcEnv(createCelebornConf(), "stopped-client", 0, clientMode = true)
    try {
      val endpointRef = clientEnv.setupEndpointRef(env.address, endpointName)

      clientEnv.shutdown()
      clientEnv.awaitTermination()

      failAfter(5.seconds) {
        val e = intercept[CelebornException] {
          endpointRef.askSync[String]("hello")
        }
        assert(e.getCause.isInstanceOf[RpcEnvStoppedException])
      }
    } finally {
      clientEnv.shutdown()
      clientEnv.awaitTermination()
    }
  }

  test("advertise address different from bind address") {
    val celebornConf = createCelebornConf()
    val config = RpcEnvConfig(
      celebornConf,
      "test",
      transportModule,
      "localhost",
      "example.com",
      0,
      0,
      Role.CLIENT,
      None,
      None)
    val env = new NettyRpcEnvFactory().create(config)
    try {
      assert(env.address.hostPort.startsWith("example.com:"))
    } finally {
      env.shutdown()
    }
  }

  test("RequestMessage serialization") {
    def assertRequestMessageEquals(expected: RequestMessage, actual: RequestMessage): Unit = {
      assert(expected.senderAddress === actual.senderAddress)
      assert(expected.receiver === actual.receiver)
      assert(expected.content === actual.content)
    }

    val nettyEnv = env.asInstanceOf[NettyRpcEnv]
    val client = mock(classOf[TransportClient])
    val senderAddress = RpcAddress("localhost", 12345)
    val receiverAddress = RpcEndpointAddress("localhost", 54321, "test")
    val receiver = new NettyRpcEndpointRef(nettyEnv.celebornConf, receiverAddress, nettyEnv)

    val msg = new RequestMessage(senderAddress, receiver, "foo")
    assertRequestMessageEquals(
      msg,
      RequestMessage(nettyEnv, client, msg.serialize(nettyEnv)))

    val msg2 = new RequestMessage(null, receiver, "foo")
    assertRequestMessageEquals(
      msg2,
      RequestMessage(nettyEnv, client, msg2.serialize(nettyEnv)))

    val msg3 = new RequestMessage(senderAddress, receiver, null)
    assertRequestMessageEquals(
      msg3,
      RequestMessage(nettyEnv, client, msg3.serialize(nettyEnv)))
  }

  test("StackOverflowError should be sent back and Dispatcher should survive") {
    val numUsableCores = 2
    val conf = createCelebornConf()
    val config = RpcEnvConfig(
      conf,
      "test",
      transportModule,
      "localhost",
      "localhost",
      0,
      numUsableCores,
      Role.CLIENT,
      None,
      None)
    val anotherEnv = new NettyRpcEnvFactory().create(config)
    anotherEnv.setupEndpoint(
      "StackOverflowError",
      new RpcEndpoint {
        override val rpcEnv = anotherEnv

        override def receiveAndReply(context: RpcCallContext): PartialFunction[Any, Unit] = {
          // scalastyle:off throwerror
          case msg: String => throw new StackOverflowError
          // scalastyle:on throwerror
          case num: Int => context.reply(num)
        }
      })

    val rpcEndpointRef = env.setupEndpointRef(anotherEnv.address, "StackOverflowError")
    try {
      // Send `numUsableCores` messages to trigger `numUsableCores` `StackOverflowError`s
      for (_ <- 0 until numUsableCores) {
        val e = intercept[CelebornException] {
          rpcEndpointRef.askSync[String]("hello")
        }
        // The root cause `e.getCause.getCause` because it is boxed by Scala Promise.
        assert(e.getCause.isInstanceOf[ExecutionException])
        assert(e.getCause.getCause.isInstanceOf[StackOverflowError])
      }
      failAfter(10.seconds) {
        assert(rpcEndpointRef.askSync[Int](100) === 100)
      }
    } finally {
      anotherEnv.shutdown()
      anotherEnv.awaitTermination()
    }
  }

  test("test process RpcEndpointVerifier separately") {
    val conf = new CelebornConf()
    conf.set(CelebornConf.TEST_RPC_ENDPOINT_VERIFIER_SEPARATE, true)
    val localEnv = createRpcEnv(conf, "local", 0, clientMode = true)
    val anotherEnv = createRpcEnv(conf, "remote", 0, clientMode = true)
    try {
      localEnv.setupEndpointRef(anotherEnv.address, RpcEndpointVerifier.NAME)
      val address = RpcEndpointAddress(anotherEnv.address, RpcEndpointVerifier.NAME)
      val requests = (1 to 128).map(_ => localEnv.asyncSetupEndpointRefByAddr(address))
      requests.foreach { request =>
        assert(scala.concurrent.Await.result(request, 10.seconds).name == RpcEndpointVerifier.NAME)
      }
      assert(
        anotherEnv.asInstanceOf[NettyRpcEnv].dispatcher.testProcessEndpointVerifierSeparateResult)
    } finally {
      anotherEnv.shutdown()
      anotherEnv.awaitTermination()
      localEnv.shutdown()
      localEnv.awaitTermination()
    }
  }

}
