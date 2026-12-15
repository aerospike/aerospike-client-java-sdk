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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.HexFormat;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import com.aerospike.client.sdk.command.ParticleType;
import com.aerospike.client.sdk.tend.Partition;

class RedisKeyTest {
    private static final String NS = "redis";
    private static final HexFormat HEX = HexFormat.of();

    static Stream<Arguments> vectors() {
        return Stream.of(
            Arguments.of(0, "foo", "r", 3045,
                "e5cbf57de378d0450f4920766d71d96826778047", "82caf57de378d0450f4920766d71d96826778047"),
            Arguments.of(0, "id-{abc}-xyz", "r", 1909,
                "75c78b6e34c96743f3dc1a45597e9b63d0e4331a", null),
            Arguments.of(0, "id-abc-xyz", "r", 1891,
                "63a726dffa1ce637a36644f3aa9ec332dc5a8e95", null),
            Arguments.of(0, "user:{42}:profile", "r", 2000,
                "d0b73b060edfde20aac59cf49d7decb08c0eceab", null),
            Arguments.of(0, "{}foo", "r", 2375,
                "47699773cb149219674953492b2fb3ba3847d6e0", "f2699773cb149219674953492b2fb3ba3847d6e0"),
            Arguments.of(0, "foo{}{bar}", "r", 2090,
                "2ad8c8a93cb4b76117c15bc2d8d909054afad6b1", "1ed3c8a93cb4b76117c15bc2d8d909054afad6b1"),
            Arguments.of(0, "{abc", "r", 111,
                "6fb0e3724091f8fdf99cd24a4bd41ff2c90f7fc4", "36bde3724091f8fdf99cd24a4bd41ff2c90f7fc4"),
            Arguments.of(0, "a{b}c{d}e", "r", 825,
                "3913daca06c4b598ed836e750bb971e691e6ed30", "911bdaca06c4b598ed836e750bb971e691e6ed30"),
            Arguments.of(0, "{b}", "r", 825,
                "3953b4c1871c71a01bd0e7f2cd931b261ba66648", "f556b4c1871c71a01bd0e7f2cd931b261ba66648"),
            Arguments.of(1, "foo", "r1", 3045,
                "e50bf5df60c169f445d8a8ce3dcd240d96cb3859", "530df5df60c169f445d8a8ce3dcd240d96cb3859"),
            Arguments.of(0, "café", "r", 1433,
                "99654c422fde404f0962de4c5147f4553dd2cb3e", "1f6b4c422fde404f0962de4c5147f4553dd2cb3e")
        );
    }

    @ParameterizedTest
    @MethodSource("vectors")
    void matchesGatewayVector(int db, String id, String set, int partition, String digest, String plainDigest) {
        Key key = RedisKey.of(NS, db, id);
        Key plain = new Key(NS, set, id);

        assertThat(key.namespace).isEqualTo(NS);
        assertThat(key.setName).isEqualTo(set);
        assertThat(HEX.formatHex(key.digest)).isEqualTo(digest);
        assertThat(Partition.getPartitionId(key.digest)).isEqualTo(partition);
        assertThat(key.userKey).isEqualTo(Value.get(id));
        assertThat(key.userKey.getType()).isEqualTo(ParticleType.STRING);

        assertThat(key.digest).isNotEqualTo(plain.digest);
        if (plainDigest != null) {
            assertThat(HEX.formatHex(plain.digest)).isEqualTo(plainDigest);
        }
    }

    @Test
    void hashTagChangesDigest() {
        assertThat(RedisKey.of(NS, 0, "id-{abc}-xyz").digest)
            .isNotEqualTo(RedisKey.of(NS, 0, "id-abc-xyz").digest);
    }

    @Test
    void sameHashTagSharesPartition() {
        Key a = RedisKey.of(NS, 0, "a{b}c{d}e");
        Key b = RedisKey.of(NS, 0, "{b}");

        assertThat(Partition.getPartitionId(a.digest)).isEqualTo(Partition.getPartitionId(b.digest));
        assertThat(a.digest).isNotEqualTo(b.digest);
    }

    @Test
    void setNameForDatabases() {
        assertThat(RedisKey.of(NS, 0, "k").setName).isEqualTo("r");
        assertThat(RedisKey.of(NS, 1, "k").setName).isEqualTo("r1");
        assertThat(RedisKey.of(NS, 12, "k").setName).isEqualTo("r12");
    }

    @Test
    void defaultPrefixOverloadMatches() {
        for (int db : new int[] {0, 1, 12}) {
            assertThat(RedisKey.of(NS, "r", db, "user:{42}:profile"))
                .isEqualTo(RedisKey.of(NS, db, "user:{42}:profile"));
        }
    }

    @Test
    void customPrefix() {
        Key k0 = RedisKey.of(NS, "x", 0, "foo");
        Key k1 = RedisKey.of(NS, "x", 1, "foo");

        assertThat(k0.setName).isEqualTo("x");
        assertThat(k1.setName).isEqualTo("x1");
        assertThat(Partition.getPartitionId(k0.digest)).isEqualTo(3045);
        assertThat(Partition.getPartitionId(k1.digest)).isEqualTo(3045);
        assertThat(k0.digest).isNotEqualTo(RedisKey.of(NS, 0, "foo").digest);
    }

    @Test
    void equalForSameInput() {
        Key a = RedisKey.of(NS, 3, "foo{bar}");
        Key b = RedisKey.of(NS, 3, "foo{bar}");

        assertThat(a).isEqualTo(b);
        assertThat(a.hashCode()).isEqualTo(b.hashCode());
        assertThat(a).isNotEqualTo(RedisKey.of(NS, 4, "foo{bar}"));
    }

    @Test
    void rejectsBadArguments() {
        assertParameterError(() -> RedisKey.of(null, 0, "foo"));
        assertParameterError(() -> RedisKey.of(NS, 0, null));
        assertParameterError(() -> RedisKey.of(NS, -1, "foo"));
        assertParameterError(() -> RedisKey.of(null, "r", 0, "foo"));
        assertParameterError(() -> RedisKey.of(NS, null, 0, "foo"));
        assertParameterError(() -> RedisKey.of(NS, "", 0, "foo"));
        assertParameterError(() -> RedisKey.of(NS, "r", -1, "foo"));
        assertParameterError(() -> RedisKey.of(NS, "r", 0, null));
    }

    private static void assertParameterError(Runnable call) {
        assertThatThrownBy(call::run)
            .isInstanceOf(AerospikeException.class)
            .extracting(e -> ((AerospikeException)e).getResultCode())
            .isEqualTo(ResultCode.PARAMETER_ERROR);
    }
}
