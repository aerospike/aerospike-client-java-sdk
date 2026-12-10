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
package com.aerospike.client.sdk.tend;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.aerospike.client.sdk.AerospikeException;
import com.aerospike.client.sdk.Cluster;
import com.aerospike.client.sdk.ClusterDefinition;
import com.aerospike.client.sdk.Host;
import com.aerospike.client.sdk.ResultCode;
import com.aerospike.client.sdk.discovery.AddressTranslator;
import com.aerospike.client.sdk.discovery.Endpoint;
import com.aerospike.client.sdk.discovery.TranslationMissMode;
import com.aerospike.client.sdk.tend.AlternateAddressMissingTest.FakeNode;

/**
 * With translation.on_miss strict, a seed whose own advertised address has no translation is not
 * used. The next seed is tried, and connect fails with TRANSLATION_MISS only when no seed is left.
 */
public class SeedTranslationMissTest {
	private static final String UNMAPPED = "10.0.0.9:3000";

	private final List<FakeNode> servers = new ArrayList<>();
	private Cluster cluster;

	/**
	 * slf4j-simple writes {@code [thread] LEVEL logger - message} lines to the current
	 * {@code System.err}. WARN lines logged on the test thread are the legacy warnings; the tend
	 * thread's are ignored.
	 */
	private final ByteArrayOutputStream stderr = new ByteArrayOutputStream();
	private PrintStream originalErr;
	private String warnPrefix;

	@BeforeEach
	void setUp() {
		warnPrefix = "[" + Thread.currentThread().getName() + "] WARN ";
		originalErr = System.err;
		System.setErr(new PrintStream(stderr, true, StandardCharsets.UTF_8));
	}

	@AfterEach
	void tearDown() throws Exception {
		System.setErr(originalErr);

		if (cluster != null) {
			cluster.close();
		}

		for (FakeNode server : servers) {
			server.close();
		}
	}

	@Test
	void strictSeedWithUnmappedAddressIsSkipped() throws Exception {
		FakeNode a = server("BB9A", UNMAPPED);
		FakeNode b = server("BB9B", null);
		b.serviceStd = "127.0.0.1:" + b.port();

		cluster = definition(TranslationMissMode.STRICT, seed(a), seed(b)).failIfNotConnected(false).connect();

		assertEquals(1, cluster.getNodes().length);
		assertEquals("BB9B", cluster.getNodes()[0].getName());

		List<String> misses = misses();
		assertEquals(1, misses.size(), warnings().toString());
		assertNames(misses.get(0), "Seed 127.0.0.1 " + a.port(), "BB9A", UNMAPPED, "static-map");
	}

	@Test
	void strictSeedMissWithNoSeedLeftFailsConnect() throws Exception {
		FakeNode a = server("BB9A", UNMAPPED);

		AerospikeException.TranslationMiss e = assertThrows(AerospikeException.TranslationMiss.class,
			() -> definition(TranslationMissMode.STRICT, seed(a)).connect());

		assertEquals(ResultCode.TRANSLATION_MISS, e.getResultCode());
		assertNames(e.getMessage(), "BB9A", UNMAPPED, "standard", "static-map");
		assertEquals(1, misses().size(), warnings().toString());
	}

	@Test
	void strictSeedMissOnLoadBalancerPathFailsConnect() throws Exception {
		FakeNode a = server("BB9A", UNMAPPED);
		ClusterDefinition def = definition(TranslationMissMode.STRICT, new Host("0.0.0.0", a.port()))
			.ipMap(Map.of("0.0.0.0", "0.0.0.0"));

		AerospikeException.TranslationMiss e = assertThrows(AerospikeException.TranslationMiss.class, def::connect);

		assertNames(e.getMessage(), "BB9A", UNMAPPED, "static-map");
	}

	@Test
	void strictSeedWithOneMappedAddressIsUsed() throws Exception {
		FakeNode a = server("BB9A", null);
		a.serviceStd = UNMAPPED + ",127.0.0.1:" + a.port();

		cluster = definition(TranslationMissMode.STRICT, seed(a)).connect();

		assertEquals(1, cluster.getNodes().length);
		assertEquals("BB9A", cluster.getNodes()[0].getName());
		assertEquals(List.of(), misses());
	}

	@Test
	void passThroughSeedMissKeepsSeed() throws Exception {
		FakeNode a = server("BB9A", UNMAPPED);

		cluster = definition(TranslationMissMode.PASS_THROUGH, seed(a)).connect();

		assertEquals(1, cluster.getNodes().length);
		assertEquals("BB9A", cluster.getNodes()[0].getName());
		assertEquals(List.of(), misses());

		for (List<String> request : a.requests()) {
			assertFalse(request.contains("service-clear-std"), request.toString());
		}
	}

	@Test
	void translatorFailureSkipsOnlyFailedSeedAddress() throws Exception {
		FakeNode a = server("BB9A", null);
		a.serviceStd = UNMAPPED + ",127.0.0.1:" + a.port();

		cluster = failingDefinition(seed(a)).connect();

		assertEquals(1, cluster.getNodes().length);
		assertEquals("BB9A", cluster.getNodes()[0].getName());
	}

	@Test
	void translatorFailureWithNoSeedAddressLeftFailsConnect() throws Exception {
		FakeNode a = server("BB9A", UNMAPPED);

		AerospikeException e = assertThrows(AerospikeException.class, () -> failingDefinition(seed(a)).connect());

		assertNames(e.getMessage(), FailingTranslator.class.getName(), "BB9A", UNMAPPED, "broken");
	}

	/**
	 * The legacy policy set ipMap to null; a new definition has no ipMap.
	 */
	private static ClusterDefinition failingDefinition(Host... seeds) {
		return baseDefinition(TranslationMissMode.STRICT, seeds).addressTranslator(new FailingTranslator());
	}

	private static final class FailingTranslator implements AddressTranslator {
		@Override
		public Optional<Host> translate(Endpoint advertised) {
			if (UNMAPPED.equals(advertised.host + ':' + advertised.port)) {
				throw new IllegalStateException("broken");
			}
			return Optional.of(new Host(advertised.host, advertised.port));
		}
	}

	private static ClusterDefinition definition(TranslationMissMode onMiss, Host... seeds) {
		return baseDefinition(onMiss, seeds).ipMap(Map.of("127.0.0.1", "127.0.0.1"));
	}

	private static ClusterDefinition baseDefinition(TranslationMissMode onMiss, Host... seeds) {
		return new ClusterDefinition(seeds)
			.failIfNotConnected(true)
			.tendTimeout(1000)
			.withSystemSettings(builder -> builder
				.refresh(ops -> ops.tendInterval(Duration.ofSeconds(5)))
				.translation(ops -> ops.onMiss(onMiss)));
	}

	private static Host seed(FakeNode server) {
		return new Host("127.0.0.1", server.port());
	}

	private FakeNode server(String name, String serviceStd) throws IOException {
		FakeNode server = new FakeNode(name);

		if (serviceStd != null) {
			server.serviceStd = serviceStd;
		}
		servers.add(server);
		return server;
	}

	private List<String> misses() {
		return warnings().stream().filter(w -> w.contains("has no mapping for node")).toList();
	}

	/**
	 * Messages of the WARN lines logged on the test thread. Cluster messages start with a
	 * key-value prefix, which is stripped.
	 */
	private List<String> warnings() {
		return stderr.toString(StandardCharsets.UTF_8).lines()
			.filter(line -> line.startsWith(warnPrefix))
			.map(line -> line.substring(line.indexOf(" - ") + 3).replaceFirst("^aerospike\\.cluster=\\S* ", ""))
			.toList();
	}

	private static void assertNames(String message, String... parts) {
		for (String part : parts) {
			assertTrue(message.contains(part), message);
		}
	}
}
