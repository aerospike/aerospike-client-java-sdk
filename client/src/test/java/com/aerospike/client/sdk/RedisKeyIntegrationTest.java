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
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.aerospike.client.sdk.RedisKey.Table;

/**
 * Reads and writes records of the server's built-in Redis gateway ({@code asd --preview resp}).
 * Needs {@code -Dresp=host:port}, and the gateway's {@code resp} namespace must be the test
 * namespace; skips when the property is unset or the endpoint does not answer {@code PING}.
 */
public class RedisKeyIntegrationTest extends ClusterTest {
    private static String respHost;
    private static int respPort;
    private static String skipReason;

    @BeforeAll
    public static void probeResp() {
        String endpoint = System.getProperty("resp");
        if (endpoint == null || endpoint.isBlank()) {
            skipReason = "RESP endpoint not set (-Dresp=host:port)";
            return;
        }

        int colon = endpoint.lastIndexOf(':');
        try {
            respHost = endpoint.substring(0, colon);
            respPort = Integer.parseInt(endpoint.substring(colon + 1));
        }
        catch (RuntimeException e) {
            skipReason = "RESP endpoint must be host:port: " + endpoint;
            return;
        }

        try (Resp resp = new Resp(respHost, respPort)) {
            if (!"PONG".equals(resp.call("PING"))) {
                skipReason = "RESP endpoint " + endpoint + " does not answer PING";
            }
        }
        catch (IOException e) {
            skipReason = "RESP endpoint " + endpoint + " does not answer PING: " + e.getMessage();
        }
    }

    @BeforeEach
    public void requireResp() {
        assumeTrue(skipReason == null, skipReason);
    }

    @Test
    public void respWriteFoundByRedisKey() throws IOException {
        assertRespWriteFound(0, uniqueId("plain"));
    }

    @Test
    public void respWriteWithHashTagFoundByRedisKey() throws IOException {
        assertRespWriteFound(0, uniqueId("tag") + ":{" + UUID.randomUUID() + "}:profile");
    }

    @Test
    public void respWriteInDatabaseOneFoundByRedisKey() throws IOException {
        assertRespWriteFound(1, uniqueId("db1"));
    }

    @Test
    public void sdkWriteVisibleThroughResp() throws IOException {
        String id = uniqueId("sdk");
        String value = "from-sdk-" + UUID.randomUUID();
        Key key = RedisKey.of(args.namespace, 0, id);

        try (Resp resp = new Resp(respHost, respPort)) {
            try {
                session.upsert(key).bin("str").setTo(value).execute();

                assertThat(resp.call("EXISTS", id)).isEqualTo(1L);
                assertThat(resp.call("GET", id)).isEqualTo(value);
            }
            finally {
                resp.call("DEL", id);
            }
        }
    }

    @Test
    public void respListSegmentFoundByRedisKey() throws IOException, InterruptedException {
        String id = uniqueId("list");

        try (Resp resp = new Resp(respHost, respPort)) {
            try {
                for (int i = 0; i < 4000; i += 500) {
                    String[] cmd = new String[502];
                    cmd[0] = "RPUSH";
                    cmd[1] = id;
                    for (int j = 0; j < 500; j++) {
                        cmd[j + 2] = "e" + (i + j);
                    }
                    resp.call(cmd);
                }

                Key owner = RedisKey.of(args.namespace, 0, id);
                List<?> lmeta = awaitSegments(owner);
                long listId = ((Number)lmeta.get(2)).longValue();
                long begin = ((Number)lmeta.get(3)).longValue();

                byte[] segKey = ByteBuffer.allocate(17).put((byte)'L').putLong(listId).putLong(begin).array();
                Key segment = RedisKey.of(args.namespace, 0, Table.SEGMENTS, segKey);

                assertThat(segment.setName).isEqualTo("r_ls");
                assertThat(session.query(segment).execute().getFirstRecord()).isNotNull();

                Key plain = new Key(args.namespace, "r_ls", segKey);
                assertThat(session.query(plain).execute().getFirstRecord()).isNull();
            }
            finally {
                resp.call("DEL", id);
            }
        }
    }

    // The gateway spills a long list into segment records from a background job.
    private static List<?> awaitSegments(Key owner) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 15000;

        while (true) {
            Record record = session.query(owner).execute().getFirstRecord();
            List<?> lmeta = record == null ? null : record.getList("lmeta");

            if (lmeta != null && ((Number)lmeta.get(4)).longValue() > ((Number)lmeta.get(3)).longValue()) {
                return lmeta;
            }
            assertThat(System.currentTimeMillis()).as("list spilled into segments").isLessThan(deadline);
            Thread.sleep(100);
        }
    }

    private static void assertRespWriteFound(int db, String id) throws IOException {
        String value = "from-resp-" + UUID.randomUUID();

        try (Resp resp = new Resp(respHost, respPort)) {
            if (db != 0) {
                assertThat(resp.call("SELECT", Integer.toString(db))).isEqualTo("OK");
            }
            try {
                assertThat(resp.call("SET", id, value)).isEqualTo("OK");

                Key key = RedisKey.of(args.namespace, db, id);
                assertThat(key.setName).isEqualTo(db == 0 ? "r" : "r" + db);

                Record record = session.query(key).execute().getFirstRecord();
                assertThat(record).isNotNull();
                assertThat(record.getString("str")).isEqualTo(value);

                Key plain = new Key(args.namespace, key.setName, id);
                assertThat(session.query(plain).execute().getFirstRecord()).isNull();
            }
            finally {
                resp.call("DEL", id);
            }
        }
    }

    private static String uniqueId(String label) {
        return "client-6265:" + label + ":" + UUID.randomUUID();
    }

    // Minimal RESP2 client: one connection, one command at a time.
    private static final class Resp implements Closeable {
        private final Socket socket;
        private final OutputStream out;
        private final InputStream in;

        Resp(String host, int port) throws IOException {
            socket = new Socket();
            try {
                socket.connect(new InetSocketAddress(host, port), 2000);
                socket.setSoTimeout(5000);
                out = socket.getOutputStream();
                in = new BufferedInputStream(socket.getInputStream());
            }
            catch (IOException e) {
                socket.close();
                throw e;
            }
        }

        Object call(String... args) throws IOException {
            ByteArrayOutputStream cmd = new ByteArrayOutputStream();
            cmd.writeBytes(("*" + args.length + "\r\n").getBytes(StandardCharsets.US_ASCII));
            for (String arg : args) {
                byte[] bytes = arg.getBytes(StandardCharsets.UTF_8);
                cmd.writeBytes(("$" + bytes.length + "\r\n").getBytes(StandardCharsets.US_ASCII));
                cmd.writeBytes(bytes);
                cmd.writeBytes(new byte[] {'\r', '\n'});
            }
            out.write(cmd.toByteArray());
            out.flush();
            return readReply();
        }

        private Object readReply() throws IOException {
            int type = in.read();
            String line = readLine();

            switch (type) {
            case '+':
                return line;
            case '-':
                throw new IOException("RESP error: " + line);
            case ':':
                return Long.parseLong(line);
            case '$': {
                int len = Integer.parseInt(line);
                if (len < 0) {
                    return null;
                }
                byte[] bytes = in.readNBytes(len + 2);
                return new String(bytes, 0, len, StandardCharsets.UTF_8);
            }
            default:
                throw new IOException("Unexpected RESP reply type: " + (char)type + line);
            }
        }

        private String readLine() throws IOException {
            ByteArrayOutputStream line = new ByteArrayOutputStream();
            int b;
            while ((b = in.read()) != '\r') {
                if (b < 0) {
                    throw new IOException("RESP connection closed");
                }
                line.write(b);
            }
            in.read();
            return line.toString(StandardCharsets.UTF_8);
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }
}
