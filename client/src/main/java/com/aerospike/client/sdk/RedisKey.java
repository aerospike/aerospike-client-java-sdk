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

import org.bouncycastle.crypto.digests.RIPEMD160Digest;

import com.aerospike.client.sdk.command.ParticleType;

/**
 * Builds the {@link Key} of a record that the Aerospike server's built-in Redis gateway
 * writes, so a native SDK application can read and write the same records with
 * {@code session.query(key)}, {@code session.upsert(key)} and the other key operations.
 * <p>
 * The gateway runs in Redis Cluster mode and changes each record's digest so the record
 * lands in the partition that owns its Redis hash slot (digest layout 2). A plain
 * {@code new Key(namespace, "r", id)} computes the unmodified digest and does not find
 * these records; only a key built by this factory does.
 * <p>
 * Set names come from a prefix ({@code r} unless the gateway's {@code --set-name} changes
 * it), the Redis database number and the {@link Table}. Database 0 adds no number: the
 * main set is {@code r}, database 1 is {@code r1}, and its list segments are in
 * {@code r1_ls}. {@link Table#SEARCH} ignores the database number.
 */
public final class RedisKey {
    /**
     * The gateway set a record lives in. This selects a set, not a Redis value type.
     */
    public enum Table {
        /** The Redis key itself. Set {@code r}, {@code r1}, ... */
        MAIN(""),
        /** List segments, stream entry segments, and big string and JSON chunks. Set {@code r_ls}. */
        SEGMENTS("_ls"),
        /** Hash, set and sorted-set buckets, and stream consumer groups. Set {@code r_ms}. */
        BUCKETS("_ms"),
        /** Search index definitions. Set {@code r_ft}; the database number is not applied. */
        SEARCH("_ft");

        private final String suffix;

        Table(String suffix) {
            this.suffix = suffix;
        }
    }

    private static final String DEFAULT_SET_PREFIX = "r";
    private static final int SLOT_MASK = 16383;
    private static final int HELPER_SLOT_SHIFT = 49;
    private static final int HELPER_KEY_MIN = 9;

    private RedisKey() {
    }

    /**
     * Returns the key of the record the Redis gateway stores for a Redis key, in
     * {@link Table#MAIN} with the default set prefix {@code r}.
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
     * Returns the key of the record the Redis gateway stores for a Redis key, in
     * {@link Table#MAIN} with a caller-supplied set prefix (the gateway's {@code --set-name}).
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
        if (id == null) {
            throw parameterError("id must not be null");
        }
        Key key = of(namespace, setPrefix, databaseId, Table.MAIN, id.getBytes(StandardCharsets.UTF_8));
        return new Key(key.namespace, key.digest, key.setName, Value.get(id));
    }

    /**
     * Returns the key of any gateway record, with the default set prefix {@code r}.
     * <p>
     * {@code key} is that record's own key, not the Redis id. A list segment's key is the
     * byte {@code L}, the 8-byte list id, then the 8-byte segment sequence. A bucket's key is
     * the byte {@code M}, the 8-byte map id, then the 2-byte bucket number. A stream consumer
     * group's key is the byte {@code G} then the 8-byte group id. Read the ids from the
     * metadata on the main record. Passing the Redis string with {@link Table#SEGMENTS}
     * selects set {@code r_ls} and the wrong record.
     *
     * @param namespace  namespace the gateway is configured with
     * @param databaseId Redis database number ({@code SELECT}), 0 or greater
     * @param table      the gateway set the record lives in
     * @param key        the record's own key bytes, not the Redis id
     * @return key whose digest matches the gateway's record; it carries no user key
     * @throws AerospikeException with {@link ResultCode#PARAMETER_ERROR} if an argument is
     *         null, databaseId is negative, or key is not a {@code SEGMENTS} or {@code BUCKETS}
     *         record key
     */
    public static Key of(String namespace, int databaseId, Table table, byte[] key) {
        return of(namespace, DEFAULT_SET_PREFIX, databaseId, table, key);
    }

    /**
     * Returns the key of any gateway record, with a caller-supplied set prefix (the
     * gateway's {@code --set-name}). See {@link #of(String, int, Table, byte[])}: {@code key}
     * is the record's own key, not the Redis id.
     *
     * @param namespace  namespace the gateway is configured with
     * @param setPrefix  set name prefix the gateway is configured with
     * @param databaseId Redis database number ({@code SELECT}), 0 or greater
     * @param table      the gateway set the record lives in
     * @param key        the record's own key bytes, not the Redis id
     * @return key whose digest matches the gateway's record; it carries no user key
     * @throws AerospikeException with {@link ResultCode#PARAMETER_ERROR} if an argument is
     *         null, setPrefix is empty, databaseId is negative, or key is not a
     *         {@code SEGMENTS} or {@code BUCKETS} record key
     */
    public static Key of(String namespace, String setPrefix, int databaseId, Table table, byte[] key) {
        if (namespace == null) {
            throw parameterError("namespace must not be null");
        }
        if (setPrefix == null || setPrefix.isEmpty()) {
            throw parameterError("setPrefix must not be null or empty");
        }
        if (databaseId < 0) {
            throw parameterError("databaseId must not be negative: " + databaseId);
        }
        if (table == null) {
            throw parameterError("table must not be null");
        }
        if (key == null) {
            throw parameterError("key must not be null");
        }

        String setName = setName(setPrefix, databaseId, table);
        int slot = switch (table) {
            case MAIN, SEARCH -> keySlot(key);
            case SEGMENTS -> ownerSlot(key, table, 'L', 'L');
            case BUCKETS -> ownerSlot(key, table, 'M', 'G');
        };
        byte[] digest = ripemd160(setName, key);
        place(digest, slot);
        return new Key(namespace, digest, setName, null);
    }

    private static String setName(String prefix, int databaseId, Table table) {
        if (table == Table.SEARCH || databaseId == 0) {
            return prefix + table.suffix;
        }
        return prefix + databaseId + table.suffix;
    }

    // The type byte is STRING even for binary keys: the gateway hashes every key that way.
    private static byte[] ripemd160(String setName, byte[] key) {
        byte[] set = setName.getBytes(StandardCharsets.UTF_8);
        RIPEMD160Digest hash = new RIPEMD160Digest();
        hash.update(set, 0, set.length);
        hash.update((byte)ParticleType.STRING);
        hash.update(key, 0, key.length);

        byte[] digest = new byte[20];
        hash.doFinal(digest, 0);
        return digest;
    }

    // slot & 3 goes in byte 1 bits 7-6, the top of the server's record-lock index.
    private static void place(byte[] digest, int slot) {
        int partition = slot >> 2;
        digest[0] = (byte)(partition & 0xFF);
        digest[1] = (byte)(((slot & 3) << 6) | (digest[1] & 0x30) | (partition >> 8));
    }

    private static int ownerSlot(byte[] key, Table table, char type1, char type2) {
        if (key.length < HELPER_KEY_MIN || (key[0] != type1 && key[0] != type2)) {
            throw parameterError("key is not a " + table + " record key");
        }

        long id = 0;
        for (int i = 1; i < HELPER_KEY_MIN; i++) {
            id = (id << 8) | (key[i] & 0xFF);
        }
        return (int)(id >>> HELPER_SLOT_SHIFT) & SLOT_MASK;
    }

    private static int keySlot(byte[] key) {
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
