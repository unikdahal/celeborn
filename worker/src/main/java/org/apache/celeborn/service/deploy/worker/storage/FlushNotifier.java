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

package org.apache.celeborn.service.deploy.worker.storage;

import java.io.IOException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class FlushNotifier {
  final AtomicInteger numPendingFlushes = new AtomicInteger();
  final AtomicReference<IOException> exception = new AtomicReference<>();

  private volatile boolean waiting;

  synchronized void setException(IOException e) {
    exception.compareAndSet(null, e);
    notifyAll();
  }

  // Publish the zero transition after the write or flush and all its metadata.
  // With no closer waiting the write path takes no monitor.
  void completed(AtomicInteger counter) {
    if (counter.decrementAndGet() == 0 && waiting) {
      synchronized (this) {
        notifyAll();
      }
    }
  }

  // One closer per writer. Both tiers share the notifier during eviction.
  // Failures are sticky so close can still release resources before reporting
  // the original error. Never signal successful commit after a partial drain.
  synchronized void drain(AtomicInteger counter, long timeoutMs) {
    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
    waiting = true;
    try {
      while (counter.get() > 0 && !hasException()) {
        long remaining = deadline - System.nanoTime();
        if (remaining <= 0) {
          setException(new IOException("Wait pending actions timeout after " + timeoutMs + " ms."));
          return;
        }
        TimeUnit.NANOSECONDS.timedWait(this, remaining);
      }
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      setException(new IOException("Interrupted waiting for pending actions", interrupted));
    } finally {
      waiting = false;
    }
  }

  boolean hasException() {
    return exception.get() != null;
  }

  void checkException() throws IOException {
    IOException e = exception.get();
    if (e != null) {
      throw e;
    }
  }
}
