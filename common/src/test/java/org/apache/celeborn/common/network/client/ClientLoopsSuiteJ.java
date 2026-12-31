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

package org.apache.celeborn.common.network.client;

import static org.junit.Assert.*;

import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.celeborn.common.network.util.IOMode;

public class ClientLoopsSuiteJ {
  @Test
  public void concurrentOwnersAndIdleExpiry() throws Exception {
    ClientLoops a = ClientLoops.acquire("test", IOMode.NIO, 1, false);
    ClientLoops b = ClientLoops.acquire("test", IOMode.NIO, 1, false);
    ClientLoops c = ClientLoops.acquire("other", IOMode.NIO, 1, false);
    assertSame(a.group(), b.group());
    assertNotSame(a.group(), c.group());
    a.release(0, TimeUnit.MILLISECONDS);
    a.close();
    b.group().submit(() -> {}).sync();
    b.close();
    ClientLoops next = ClientLoops.acquire("test", IOMode.NIO, 1, false);
    assertSame(a.group(), next.group());
    assertFalse(next.group().isShuttingDown());
    next.release(0, TimeUnit.MILLISECONDS);
    c.release(0, TimeUnit.MILLISECONDS);
    assertTrue(next.group().awaitTermination(10, TimeUnit.SECONDS));
    assertTrue(c.group().awaitTermination(10, TimeUnit.SECONDS));
  }
}
