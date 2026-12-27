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

package org.apache.celeborn.common.protocol

import java.nio.file.Files
import java.util.concurrent.ConcurrentHashMap

import org.apache.celeborn.CelebornFunSuite

class RetainedApplicationSuite extends CelebornFunSuite {
  private val run = "ha" + "a" * 32
  private def app(term: Int): String = RetainedApplication.name(run, term.toLong)

  test("only the same authenticated operation can read its own or an older term") {
    assert(RetainedApplication.canFetch(app(2), app(1)))
    assert(RetainedApplication.canFetch(app(2), app(2)))
    assert(!RetainedApplication.canFetch(app(2), app(10)))
    assert(!RetainedApplication.canFetch(app(1), app(2)))
    assert(!RetainedApplication.canFetch("anonymous", app(1)))
    assert(!RetainedApplication.canFetch(null, app(1)))
    assert(!RetainedApplication.canFetch(app(2), app(1).replace('a', 'b')))
    assert(!RetainedApplication.canFetch(
      RetainedApplication.name("ha" + "b" * 32, 2), app(1)))
    intercept[IllegalArgumentException] { RetainedApplication.canFetch(app(2) + "_1", app(1)) }
    intercept[IllegalArgumentException] { app(101) }
    intercept[IllegalArgumentException] { app(0) }
  }

  test("successive terms extend only existing predecessors and fence stale heartbeats") {
    val leases = new ConcurrentHashMap[String, java.lang.Long]()
    assert(RetainedApplication.renew(leases, app(1), 10))
    assert(RetainedApplication.renew(leases, app(3), 20))
    assert(leases.get(app(1)) == 20 && !leases.containsKey(app(2)))
    val restored = new ConcurrentHashMap[String, java.lang.Long](leases)
    assert(!RetainedApplication.renew(restored, app(1), 99))
    assert(restored.get(app(1)) == 20)
    restored.remove(app(1))
    assert(RetainedApplication.renew(restored, app(3), 30))
    assert(!restored.containsKey(app(1)))
    assert(RetainedApplication.renew(restored, "ordinary", 90))
    assert(restored.get("ordinary") == 90)
  }

  test("credential scope includes the run, term and authority") {
    val path = Files.createTempFile("retention", ".key")
    try {
      Files.write(path, Array.fill[Byte](32)(1))
      val token = RetainedApplication.password(app(1), path)
      assert(token == RetainedApplication.password(app(1), path))
      assert(!token.equals(RetainedApplication.password(app(2), path)))
      Files.write(path, Array.fill[Byte](32)(2))
      assert(!token.equals(RetainedApplication.password(app(1), path)))
      Files.write(path, Array.fill[Byte](33)(0))
      intercept[IllegalArgumentException] { RetainedApplication.password(app(1), path) }
    } finally Files.delete(path)
  }
}
