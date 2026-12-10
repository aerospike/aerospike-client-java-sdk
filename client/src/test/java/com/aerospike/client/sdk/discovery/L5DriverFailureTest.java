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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.junit.jupiter.api.Test;

import com.aerospike.client.sdk.AerospikeException;
import com.aerospike.client.sdk.Cluster;
import com.aerospike.client.sdk.Key;
import com.aerospike.client.sdk.ResultCode;
import com.aerospike.client.sdk.Session;
import com.aerospike.client.sdk.policy.Behavior;
import com.aerospike.client.sdk.policy.Behavior.Mode;
import com.aerospike.client.sdk.policy.Behavior.OpKind;
import com.aerospike.client.sdk.policy.Behavior.OpShape;
import com.aerospike.client.sdk.policy.ResolvedSettings;
import com.aerospike.client.sdk.tend.StubNodeServer;

public class L5DriverFailureTest {
	private static final Pattern FAILURE = Pattern.compile(
		"\\{\"type\":\"failure\",\"t\":(\\d+),\"startedAt\":(\\d+),\"message\":\"(.*)\"\\}");
	private static final Pattern T = Pattern.compile("\"t\":(\\d+)");
	private static final String NODE = "BB9000000000001";
	private static final int TIMEOUT = 300;

	@Test
	void failureHasTypeTimesAndMessage() {
		long startedAt = L5Driver.now();
		long t = L5Driver.now();
		Matcher m = FAILURE.matcher(L5Driver.failure(t, startedAt, "Error -11,1,0,0,0,0: Max retries exceeded: 0"));

		assertTrue(m.matches());
		assertEquals(t, Long.parseLong(m.group(1)));
		assertEquals(startedAt, Long.parseLong(m.group(2)));
		assertTrue(Long.parseLong(m.group(2)) <= Long.parseLong(m.group(1)));
		assertEquals("Error -11,1,0,0,0,0: Max retries exceeded: 0", m.group(3));
	}

	@Test
	void failureOnlyAfterReady() {
		ByteArrayOutputStream bytes = new ByteArrayOutputStream();
		L5Driver.Output out = new L5Driver.Output(stream(bytes), stream(new ByteArrayOutputStream()));
		String ready = L5Driver.ready(5, 1700000000000L, "1.0.0", "port-map");

		out.writeIfOpen(t -> L5Driver.failure(3, 1, "before"));
		assertEquals("", bytes.toString(StandardCharsets.UTF_8));

		out.open(t -> ready);
		out.writeIfOpen(t -> L5Driver.failure(9, 6, "after"));
		assertEquals(ready + "\n" + L5Driver.failure(9, 6, "after") + "\n", bytes.toString(StandardCharsets.UTF_8));
	}

	@Test
	void linesBeforeReadyGoToStderr() {
		ByteArrayOutputStream bytes = new ByteArrayOutputStream();
		ByteArrayOutputStream err = new ByteArrayOutputStream();
		L5Driver.Output out = new L5Driver.Output(stream(bytes), stream(err));
		String log = "{\"type\":\"log\",\"t\":3,\"level\":\"WARN\",\"message\":\"before\"}";
		String ready = L5Driver.ready(5, 1700000000000L, "1.0.0", "port-map");

		out.write(t -> log);
		out.open(t -> ready);

		assertEquals(ready + "\n", bytes.toString(StandardCharsets.UTF_8));
		assertTrue(err.toString(StandardCharsets.UTF_8).contains(log));
	}

	@Test
	void tNeverGoesBackAcrossWriters() throws InterruptedException {
		ByteArrayOutputStream bytes = new ByteArrayOutputStream();
		L5Driver.Output out = new L5Driver.Output(stream(bytes), stream(new ByteArrayOutputStream()));
		out.open(t -> L5Driver.ready(t, 1700000000000L, "1.0.0", "port-map"));
		Thread[] writers = new Thread[8];

		for (int i = 0; i < writers.length; i++) {
			writers[i] = new Thread(() -> {
				for (int j = 0; j < 2000; j++) {
					out.writeIfOpen(t -> L5Driver.failure(t, t, "x"));
				}
			});
			writers[i].start();
		}

		for (Thread writer : writers) {
			writer.join();
		}
		Matcher m = T.matcher(bytes.toString(StandardCharsets.UTF_8));
		long last = -1;
		int lines = 0;

		while (m.find()) {
			long t = Long.parseLong(m.group(1));
			assertTrue(t >= last, "t went back from " + last + " to " + t);
			last = t;
			lines++;
		}
		assertEquals(1 + writers.length * 2000, lines);
	}

	@Test
	void readyReportsContract5() {
		assertEquals("{\"type\":\"ready\",\"t\":5,\"contract\":5,\"epochMs\":1700000000000,\"client\":\"java-sdk\"," +
			"\"clientVersion\":\"1.0.0\",\"shape\":\"port-map\"}", L5Driver.ready(5, 1700000000000L, "1.0.0", "port-map"));
	}

	@Test
	void everyReadAndWriteMakesOneAttemptWithinTimeout() {
		Behavior behavior = options(1000).behavior();

		for (OpKind kind : new OpKind[] {OpKind.READ, OpKind.WRITE_RETRYABLE, OpKind.WRITE_NON_RETRYABLE}) {
			for (OpShape shape : new OpShape[] {OpShape.POINT, OpShape.BATCH, OpShape.QUERY}) {
				for (Mode mode : new Mode[] {Mode.AP, Mode.CP}) {
					ResolvedSettings settings = behavior.getSettings(kind, shape, mode);
					String op = kind + " " + shape + " " + mode;

					assertEquals(1, settings.getMaximumNumberOfCallAttempts(), op);
					assertEquals(1000, settings.getWaitForCallToCompleteMs(), op);
					assertEquals(1000, settings.getAbandonCallAfterMs(), op);
					assertEquals(0, settings.getDelayBetweenRetriesMs(), op);
				}
			}
		}
	}

	@Test
	void timedOutPutIsNotRetried() throws Exception {
		assertOneAttempt(session -> L5Driver.single(session.upsert(key()).bin("v").setTo(1).execute()));
	}

	@Test
	void timedOutGetIsNotRetried() throws Exception {
		assertOneAttempt(session -> L5Driver.single(session.query(key()).execute()));
	}

	private interface Command {
		void run(Session session);
	}

	/**
	 * Run the command against a node that never answers a data command, and check that it times
	 * out after one request, and that no other request follows within several timeouts.
	 */
	private static void assertOneAttempt(Command command) throws Exception {
		try (StubNodeServer node = new StubNodeServer()) {
			node.setInfo("service-clear-std", "127.0.0.1:" + node.port());
			L5Driver.Options options = new L5Driver.Options(new String[] {"--seed", "127.0.0.1:" + node.port(), "--shape",
				"port-map", "--port-map", NODE + "=127.0.0.1:" + node.port(), "--tend-interval", "250", "--timeout",
				Integer.toString(TIMEOUT), "--namespace", StubNodeServer.NAMESPACE, "--set", "l5"}, null);

			try (Cluster cluster = options.definition().connect()) {
				Session session = cluster.createSession(options.behavior());
				node.dropDataResponses(true);
				long begin = System.nanoTime();
				AerospikeException e = assertThrows(AerospikeException.class, () -> command.run(session));
				long elapsedMs = (System.nanoTime() - begin) / 1000000;

				assertEquals(ResultCode.TIMEOUT, e.getResultCode(), e.getMessage());
				assertTrue(elapsedMs < 3 * TIMEOUT, "took " + elapsedMs + " ms");
				Thread.sleep(4 * TIMEOUT);
				assertEquals(1, node.dataRequests());
				assertEquals(1, cluster.getNodes()[0].getClientTimeoutCount(StubNodeServer.NAMESPACE));
			}
		}
	}

	private static Key key() {
		return new Key(StubNodeServer.NAMESPACE, "l5", "load-0");
	}

	private static L5Driver.Options options(int timeout) {
		return new L5Driver.Options(new String[] {"--seed", "127.0.0.1:3000", "--shape", "pass-through",
			"--tend-interval", "250", "--timeout", Integer.toString(timeout), "--namespace", "test", "--set", "l5"}, null);
	}

	private static PrintStream stream(ByteArrayOutputStream bytes) {
		return new PrintStream(bytes, true, StandardCharsets.UTF_8);
	}
}
