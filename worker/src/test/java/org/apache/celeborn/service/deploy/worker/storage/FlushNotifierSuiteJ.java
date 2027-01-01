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

import static org.junit.Assert.*;

import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

public class FlushNotifierSuiteJ {
  // Acquire the monitor after the closer enters drain, so completion is
  // delivered deterministically after wait has released the monitor.
  private FutureTask<Boolean> waiting(FlushNotifier notifier) throws Exception {
    CountDownLatch started = new CountDownLatch(1);
    FutureTask<Boolean> waiter = new FutureTask<>(() -> {
      synchronized (notifier) {
        started.countDown();
        notifier.drain(notifier.numPendingFlushes, 30000L);
        return notifier.hasException();
      }
    });
    Thread worker = new Thread(waiter, "flush-test");
    worker.setDaemon(true);
    worker.start();
    assertTrue(started.await(5, TimeUnit.SECONDS));
    synchronized (notifier) {
      assertFalse(waiter.isDone());
    }
    return waiter;
  }

  @Test
  public void onlyFinalFlushReleasesCommit() throws Exception {
    FlushNotifier notifier = new FlushNotifier();
    notifier.numPendingFlushes.set(2);
    FutureTask<Boolean> closer = waiting(notifier);
    notifier.completed(notifier.numPendingFlushes);
    synchronized (notifier) {
      notifier.notifyAll();
    }
    assertFalse(closer.isDone());
    notifier.completed(notifier.numPendingFlushes);
    assertFalse(closer.get(5, TimeUnit.SECONDS));
    // The last notification may arrive before close starts.
    notifier.drain(notifier.numPendingFlushes, 0);
    notifier.checkException();
  }

  @Test
  public void errorWakesCloserAndPreservesFirstFailure() throws Exception {
    FlushNotifier notifier = new FlushNotifier();
    notifier.numPendingFlushes.set(1);
    FutureTask<Boolean> closer = waiting(notifier);
    IOException failed = new IOException("device failed");
    notifier.setException(failed);
    notifier.setException(new IOException("cleanup failed"));
    assertTrue(closer.get(5, TimeUnit.SECONDS));
    assertSame(failed, notifier.exception.get());
  }

  @Test
  public void timeoutAndInterruptionCannotPublish() {
    FlushNotifier timed = new FlushNotifier();
    timed.numPendingFlushes.set(1);
    timed.drain(timed.numPendingFlushes, 2);
    timed.completed(timed.numPendingFlushes);
    assertTrue(timed.hasException());
    FlushNotifier cancelled = new FlushNotifier();
    cancelled.numPendingFlushes.set(1);
    Thread.currentThread().interrupt();
    try {
      cancelled.drain(cancelled.numPendingFlushes, 30000);
      assertTrue(Thread.currentThread().isInterrupted());
      assertTrue(cancelled.exception.get().getCause() instanceof InterruptedException);
    } finally {
      Thread.interrupted();
    }
  }
}
