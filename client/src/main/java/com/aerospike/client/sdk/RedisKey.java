/*
 * Copyright 2012-2026 Aerospike, Inc.
 *
 * Portions may be licensed to Aerospike, Inc. under one or more contributor
 * license agreements WHICH ARE COMPATIBLE WITH THE APACHE LICENSE, VERSION 2.0.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */
package com.aerospike.client.sdk;

import java.nio.charset.StandardCharsets;

import com.aerospike.client.sdk.util.Crypto;

/**
 * Builds the {@link Key} that the Aerospike server's built-in Redis gateway uses for a
 * Redis string key, so a native SDK application can read and write the same records with
 * {@code session.query(key)}, {@code session.upsert(key)} and the other key operations.
 * <p>
 * The gateway runs in Redis Cluster mode: it stores each Redis key in set {@code r} for
 * database 0 and {@code r<db>} for any other database ({@code r1}, {@code r12}), and
 * changes the record digest so the record lands in the partition that owns the key's
 * Redis hash slot. A plain {@code new Key(namespace, "r", id)} computes the unmodified
 * digest and does not find these records; only a key built by this factory does.
 * <p>
 * This factory covers the main record only, the record that holds the Redis key itself.
 * Helper records the gateway creates for large collections (list segments, map buckets,
 * stream groups) are not addressed.
 */
public final class RedisKey {
    private static final String DEFAULT_SET_PREFIX = "r";
    private static final int SLOT_MASK = 16383;

    private RedisKey() {
    }

    /**
     * Returns the key of the record the Redis gateway stores for a Redis string key, using
     * the gateway's default set prefix {@code r}. The set name is {@code r} for database 0
     * and {@code r} followed by the database number otherwise ({@code r1}, {@code r12}).
     * <p>
     * Records the gateway writes are found only through this key, not through a plain
     * {@link Key} for the same id. Covers the main record only, not helper records.
     *
     * @param namespace  namespace the gateway is configured with
     * @param databaseId Redis database number ({@code SELECT}), 0 or greater
     * @param id         Redis key, including any {@code {hash tag}}
     * @return key whose digest matches the gateway's record and whose user key is {@code id}
     * @throws AerospikeException with {@link ResultCode#PARAMETER_ERROR} if namespace or id is
     *         null or databaseId is negative
     */
    public static Key of(String namespace, int databaseId, String id) {
        return of(namespace, DEFAULT_SET_PREFIX, databaseId, id);
    }

    /**
     * Returns the key of the record the Redis gateway stores for a Redis string key, using
     * a caller-supplied set prefix (the standalone gateway's {@code --set-name}). The set
     * name is the prefix for database 0 and the prefix followed by the database number
     * otherwise.
     * <p>
     * Records the gateway writes are found only through this key, not through a plain
     * {@link Key} for the same id. Covers the main record only, not helper records.
     *
     * @param namespace  namespace the gateway is configured with
     * @param setPrefix  set name prefix the gateway is configured with
     * @param databaseId Redis database number ({@code SELECT}), 0 or greater
     * @param id         Redis key, including any {@code {hash tag}}
     * @return key whose digest matches the gateway's record and whose user key is {@code id}
     * @throws AerospikeException with {@link ResultCode#PARAMETER_ERROR} if namespace or id is
     *         null, setPrefix is null or empty, or databaseId is negative
     */
    public static Key of(String namespace, String setPrefix, int databaseId, String id) {
        if (namespace == null) {
            throw parameterError("namespace must not be null");
        }
        if (setPrefix == null || setPrefix.isEmpty()) {
            throw parameterError("setPrefix must not be null or empty");
        }
        if (databaseId < 0) {
            throw parameterError("databaseId must not be negative: " + databaseId);
        }
        if (id == null) {
            throw parameterError("id must not be null");
        }

        String setName = databaseId == 0 ? setPrefix : setPrefix + databaseId;
        Value userKey = Value.get(id);
        byte[] digest = Crypto.computeDigest(setName, userKey);
        placeInPartition(digest, slot(id.getBytes(StandardCharsets.UTF_8)) >> 2);
        return new Key(namespace, digest, setName, userKey);
    }

    private static void placeInPartition(byte[] digest, int partition) {
        digest[0] = (byte)(partition & 0xFF);
        digest[1] = (byte)((digest[1] & 0xF0) | (partition >> 8));
    }

    private static int slot(byte[] key) {
        int open = indexOf(key, (byte)'{', 0);

        if (open >= 0) {
            int close = indexOf(key, (byte)'}', open + 1);

            if (close > open + 1) {
                return crc16(key, open + 1, close) & SLOT_MASK;
            }
        }
        return crc16(key, 0, key.length) & SLOT_MASK;
    }

    private static int indexOf(byte[] bytes, byte b, int from) {
        for (int i = from; i < bytes.length; i++) {
            if (bytes[i] == b) {
                return i;
            }
        }
        return -1;
    }

    // CRC-16/XMODEM, the checksum Redis Cluster uses for hash slots.
    private static int crc16(byte[] bytes, int from, int to) {
        int crc = 0;

        for (int i = from; i < to; i++) {
            crc ^= (bytes[i] & 0xFF) << 8;

            for (int bit = 0; bit < 8; bit++) {
                crc = ((crc & 0x8000) != 0 ? (crc << 1) ^ 0x1021 : crc << 1) & 0xFFFF;
            }
        }
        return crc;
    }

    private static AerospikeException parameterError(String message) {
        return AerospikeException.toException(ResultCode.PARAMETER_ERROR, message);
    }
}
