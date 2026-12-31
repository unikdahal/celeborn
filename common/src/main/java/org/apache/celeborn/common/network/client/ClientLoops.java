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

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import io.netty.channel.EventLoopGroup;

import org.apache.celeborn.common.network.util.IOMode;
import org.apache.celeborn.common.network.util.NettyUtils;

/** Only outbound I/O threads are shared. Every factory owns its own channels and bootstraps. */
final class ClientLoops implements AutoCloseable {
  private static final Map<String, Entry> live = new HashMap<>();

  private static final class Entry {
    final EventLoopGroup group;
    int users;
    ScheduledFuture<?> expiry;
    long generation;

    Entry(EventLoopGroup group) {
      this.group = group;
    }
  }

  private final String key;
  private final Entry entry;
  private boolean closed;

  static synchronized ClientLoops acquire(
      String module, IOMode mode, int threads, boolean chooser) {
    String key = module + "/" + mode + "/" + threads + "/" + chooser;
    Entry e = live.get(key);
    if (e == null) {
      // Nonstandard site overrides beyond this limit get private loops.
      if (live.size() >= 12) {
        return null;
      }
      e = new Entry(NettyUtils.createEventLoop(mode, threads, chooser, module + "-client"));
      live.put(key, e);
    }
    return new ClientLoops(key, e);
  }

  private ClientLoops(String key, Entry e) {
    this.key = key;
    entry = e;
    e.users++;
    e.generation++;
    if (e.expiry != null) {
      e.expiry.cancel(false);
      e.expiry = null;
    }
  }

  EventLoopGroup group() {
    return entry.group;
  }

  @Override
  public void close() {
    release(30, TimeUnit.SECONDS);
  }

  void release(long delay, TimeUnit unit) {
    synchronized (ClientLoops.class) {
      if (!closed) {
        closed = true;
        if (--entry.users == 0) {
          long generation = entry.generation;
          entry.expiry = group().schedule(() -> expire(generation), delay, unit);
        }
      }
    }
  }

  private void expire(long generation) {
    synchronized (ClientLoops.class) {
      if (entry.users != 0 || entry.generation != generation || !live.remove(key, entry)) {
        return;
      }
    }
    group().shutdownGracefully(0, 5, TimeUnit.SECONDS);
  }
}
