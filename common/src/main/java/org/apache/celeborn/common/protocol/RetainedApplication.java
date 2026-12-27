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

package org.apache.celeborn.common.protocol;

import java.io.DataInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Base64;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * A retained producer owns exactly one (run, term) namespace. Its identity is
 * authenticated by SASL, never by trusting the application ID in a request.
 * Only fetch may cross terms. Ordinary application registration cannot mint
 * retained identities. The authority key stays on trusted drivers and masters.
 */
public final class RetainedApplication {
  private RetainedApplication() {}

  private static final String PREFIX = "rha1_";
  private static final Pattern ID = Pattern.compile("rha1_ha[0-9a-f]{32}_([1-9][0-9]?|100)");

  public static boolean reserved(String id) {
    return id != null && id.startsWith(PREFIX);
  }

  private static int term(String id) {
    if (id == null || !ID.matcher(id).matches()) {
      throw new IllegalArgumentException("Invalid retained application identity");
    }
    return Integer.parseInt(id.substring(id.lastIndexOf('_') + 1));
  }

  public static String name(String run, long owner) {
    String id = PREFIX + run + "_" + owner;
    term(id);
    return id;
  }

  public static boolean canFetch(String principal, String producer) {
    if (!reserved(principal) || !reserved(producer)) {
      return false;
    }
    int readerTerm = term(principal);
    int producerTerm = term(producer);
    return readerTerm >= producerTerm
        && principal.regionMatches(0, producer, 0, producer.lastIndexOf('_') + 1);
  }

  public static String password(String id) {
    term(id);
    String location = System.getenv("CELEBORN_RETAINED_KEY_FILE");
    if (location == null || !Paths.get(location).isAbsolute()) {
      throw new IllegalStateException("Mount CELEBORN_RETAINED_KEY_FILE on drivers and masters");
    }
    return password(id, Paths.get(location));
  }

  static String password(String id, Path path) {
    term(id);
    byte[] key = new byte[32];
    try (DataInputStream in = new DataInputStream(Files.newInputStream(path))) {
      in.readFully(key);
      if (in.read() != -1) {
        throw new IllegalArgumentException("Expected a 32 byte retained authority key");
      }
      Mac mac = Mac.getInstance("HmacSHA256");
      mac.init(new SecretKeySpec(key, "HmacSHA256"));
      return Base64.getEncoder().encodeToString(
          mac.doFinal(("celeborn/retained/sasl/v1/" + id).getBytes(StandardCharsets.UTF_8)));
    } catch (IOException | java.security.GeneralSecurityException e) {
      throw new IllegalStateException("Cannot initialize retained authentication", e);
    } finally {
      Arrays.fill(key, (byte) 0);
    }
  }

  // Executed on every replica when applying the existing app heartbeat log
  // entry. The snapshot already contains these timestamps. Never resurrect
  // expired predecessors or let an older term extend its lease after takeover.
  public static boolean current(ConcurrentHashMap<String, Long> leases, String id) {
    int owner = term(id);
    String family = id.substring(0, id.lastIndexOf('_') + 1);
    for (int i = owner + 1; i <= 100; i++) {
      if (leases.containsKey(family + i)) {
        return false;
      }
    }
    return true;
  }

  public static boolean renew(ConcurrentHashMap<String, Long> leases, String id, long time) {
    if (!reserved(id)) {
      leases.put(id, time);
      return true;
    }
    if (!current(leases, id)) {
      return false;
    }
    int owner = term(id);
    String family = id.substring(0, id.lastIndexOf('_') + 1);
    leases.merge(id, time, Math::max);
    for (int i = 1; i < owner; i++) {
      leases.computeIfPresent(family + i, (key, old) -> Math.max(old, time));
    }
    return true;
  }
}
