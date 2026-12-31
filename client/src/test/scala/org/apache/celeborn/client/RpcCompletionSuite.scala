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
      LifecycleManager.replyReduce(Seq(local, remote, remote), response, bytes => cached = bytes)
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
