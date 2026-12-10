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
package com.aerospike.client.sdk.discovery;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

public class L5DriverLogTest {
	@Test
	void forwardsNodeEventsAtInfo() {
		assertTrue(L5Driver.forward("INFO", "Add node BB9A000000000001 10.73.1.72 3000"));
		assertTrue(L5Driver.forward("INFO", "Remove node BB9A000000000001 10.73.1.72 3000"));
		assertTrue(L5Driver.forward("INFO", "Replace node: BB9A000000000001 10.73.1.72 3000"));
		assertTrue(L5Driver.forward("INFO", "Move node BB9A000000000001 a.example from 10.73.1.72 3000 to 10.73.2.106 3000"));
	}

	@Test
	void dropsOtherInfo() {
		assertFalse(L5Driver.forward("INFO", "Login to BB9A000000000001 10.73.1.72 3000"));
		assertFalse(L5Driver.forward("INFO", "Skip orphan node: BB9A000000000001 10.73.1.72 3000"));
		assertFalse(L5Driver.forward("INFO", "Add seed 10.73.1.72 3000"));
		assertFalse(L5Driver.forward("INFO", "Node BB9A000000000001 added"));
		assertFalse(L5Driver.forward("INFO", "add node BB9A000000000001 10.73.1.72 3000"));
	}

	@Test
	void forwardsWarnAndErrorOnly() {
		assertTrue(L5Driver.forward("WARN", "Node BB9A000000000001 10.73.1.72 3000 refresh failed: timeout"));
		assertTrue(L5Driver.forward("ERROR", "Invalid peer received by cluster tend: a.example"));
		assertFalse(L5Driver.forward("DEBUG", "Add node BB9A000000000001 10.73.1.72 3000"));
		assertFalse(L5Driver.forward("DEBUG", "Update peers for node BB9A000000000001 10.73.1.72 3000"));
		assertFalse(L5Driver.forward("TRACE", "Add node BB9A000000000001 10.73.1.72 3000"));
	}

	@Test
	void parsesSlf4jSimpleLines() {
		assertArrayEquals(new String[] {"INFO", "Add node BB9A000000000001 127.0.0.1 3000"}, L5Driver.LogLines.parse(
			"[tend] INFO com.aerospike.client.sdk.tend.ClusterTend - aerospike.cluster=null Add node BB9A000000000001 127.0.0.1 3000"));
		assertArrayEquals(new String[] {"WARN", "Node BB9A 127.0.0.1 3000 refresh failed: x - y"}, L5Driver.LogLines.parse(
			"[tend] WARN com.aerospike.client.sdk.Node - Node BB9A 127.0.0.1 3000 refresh failed: x - y\r"));
		assertNull(L5Driver.LogLines.parse("\tat com.aerospike.client.sdk.Node.refresh(Node.java:1)"));
		assertNull(L5Driver.LogLines.parse("routing poll: java.lang.IllegalStateException"));
	}

	@Test
	void everyLineGoesToStderrAndSelectedLinesToStdout() {
		ByteArrayOutputStream stdout = new ByteArrayOutputStream();
		ByteArrayOutputStream stderr = new ByteArrayOutputStream();
		L5Driver.Output out = new L5Driver.Output(stream(stdout), stream(new ByteArrayOutputStream()));
		out.open(t -> L5Driver.ready(0, 1700000000000L, "1.0.0", "port-map"));
		String lines = "[tend] INFO com.aerospike.client.sdk.tend.ClusterTend - aerospike.cluster=null Add node BB9A 127.0.0.1 3000\n" +
			"[tend] INFO com.aerospike.client.sdk.tend.ClusterTend - aerospike.cluster=null Add seed 127.0.0.1 3000\n" +
			"[tend] WARN com.aerospike.client.sdk.Node - Node BB9A 127.0.0.1 3000 refresh failed: \"timeout\"\n" +
			"\tat com.aerospike.client.sdk.Node.refresh(Node.java:1)\n";

		try (PrintStream err = new PrintStream(new L5Driver.LogLines(out, stream(stderr)), true, StandardCharsets.UTF_8)) {
			err.print(lines);
		}

		assertEquals(lines, stderr.toString(StandardCharsets.UTF_8));
		String[] json = stdout.toString(StandardCharsets.UTF_8).split("\n");
		assertEquals(3, json.length);
		assertTrue(json[1].matches("\\{\"type\":\"log\",\"t\":\\d+,\"level\":\"INFO\",\"message\":\"Add node BB9A 127\\.0\\.0\\.1 3000\"\\}"),
			json[1]);
		assertTrue(json[2].matches("\\{\"type\":\"log\",\"t\":\\d+,\"level\":\"WARN\"," +
			"\"message\":\"Node BB9A 127\\.0\\.0\\.1 3000 refresh failed: \\\\\"timeout\\\\\"\"\\}"), json[2]);
	}

	private static PrintStream stream(ByteArrayOutputStream bytes) {
		return new PrintStream(bytes, true, StandardCharsets.UTF_8);
	}
}
