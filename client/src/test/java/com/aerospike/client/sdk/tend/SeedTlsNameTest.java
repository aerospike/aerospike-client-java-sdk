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

import static com.aerospike.client.sdk.tend.TendDriver.stopTendThread;
import static com.aerospike.client.sdk.tend.TendDriver.tend;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.aerospike.client.sdk.AerospikeException;
import com.aerospike.client.sdk.Cluster;
import com.aerospike.client.sdk.ClusterDefinition;
import com.aerospike.client.sdk.Host;

/**
 * With TLS off, a seed's TLS name only aborts the seed loop when it is non-empty.
 */
public class SeedTlsNameTest {
	private static final String LIVE = "BB9A000000000001";
	private static final String LOST = "BB9B000000000001";

	private final List<StubNodeServer> servers = new ArrayList<>();
	private Cluster cluster;

	/**
	 * slf4j-simple writes {@code [thread] LEVEL logger - message} lines to the current
	 * {@code System.err}; WARN messages starting with "Seed " are the legacy seed failures.
	 */
	private final ByteArrayOutputStream stderr = new ByteArrayOutputStream();
	private PrintStream originalErr;

	@BeforeEach
	void setUp() {
		originalErr = System.err;
		System.setErr(new PrintStream(stderr, true, StandardCharsets.UTF_8));
	}

	@AfterEach
	void tearDown() throws Exception {
		if (cluster != null) {
			cluster.close();
		}

		for (StubNodeServer server : servers) {
			server.close();
		}
		System.setErr(originalErr);
	}

	@Test
	void reseedSkipsEmptyTlsNameSeed() throws Exception {
		StubNodeServer live = server(LIVE);
		Host lost = new Host("127.0.0.1", 1);
		Host emptyTlsName = new Host("127.0.0.1", "", 2);
		Host liveHost = new Host("127.0.0.1", live.port());
		Cluster cluster = lostEveryNode();

		cluster.getClusterTend().setSeeds(new Host[] {lost, emptyTlsName, liveHost});
		tend(cluster);

		assertEquals(1, cluster.getNodes().length);
		assertEquals(LIVE, cluster.getNodes()[0].getName());

		List<String> failures = seedFailures();
		assertEquals(2, failures.size(), failures.toString());
		assertTrue(failures.get(1).startsWith("Seed " + emptyTlsName + " failed"), failures.get(1));
	}

	@Test
	void nonEmptyTlsNameSeedFailsFast() throws Exception {
		StubNodeServer live = server(LIVE);
		Cluster cluster = lostEveryNode();

		cluster.getClusterTend().setSeeds(new Host[] {new Host("127.0.0.1", "tls-name", 2),
			new Host("127.0.0.1", live.port())});

		AerospikeException.Connection ae = assertThrows(AerospikeException.Connection.class, () -> tend(cluster),
			"tend did not fail on a TLS name with TLS off");
		assertTrue(ae.getMessage().contains("Seed host tlsName 'tls-name' defined but client TLS not enabled"),
			ae.getMessage());
		assertEquals(0, cluster.getNodes().length);
		assertEquals(0, live.connections());
	}

	@Test
	void nullTlsNameSeedDoesNotFailFast() throws Exception {
		StubNodeServer live = server(LIVE);
		Cluster cluster = lostEveryNode();

		cluster.getClusterTend().setSeeds(new Host[] {new Host("127.0.0.1", 2), new Host("127.0.0.1", live.port())});
		tend(cluster);

		assertEquals(1, cluster.getNodes().length);
		assertEquals(LIVE, cluster.getNodes()[0].getName());
	}

	/**
	 * Connect to one node with the tend thread stopped, then lose that node. The seed failures
	 * logged so far are cleared.
	 */
	private Cluster lostEveryNode() throws Exception {
		StubNodeServer lost = server(LOST);
		ClusterDefinition def = new ClusterDefinition("127.0.0.1", lost.port())
			.tendTimeout(500)
			.failIfNotConnected(false);

		cluster = def.connect();
		stopTendThread(cluster);
		assertEquals(1, cluster.getNodes().length);
		assertNull(def.getTlsBuilder());

		lost.close();

		for (int i = 0; i < 10 && cluster.getNodes().length > 0; i++) {
			tend(cluster);
		}
		assertEquals(0, cluster.getNodes().length);

		stderr.reset();
		return cluster;
	}

	private StubNodeServer server(String nodeName) throws Exception {
		StubNodeServer server = new StubNodeServer(InetAddress.getByName("127.0.0.1"), 0, nodeName);
		servers.add(server);
		return server;
	}

	/**
	 * Messages of the WARN lines starting with "Seed " logged since the last reset. Cluster
	 * messages start with a key-value prefix, which is stripped.
	 */
	private List<String> seedFailures() {
		return stderr.toString(StandardCharsets.UTF_8).lines()
			.filter(line -> line.contains("] WARN "))
			.map(line -> line.substring(line.indexOf(" - ") + 3).replaceFirst("^aerospike\\.cluster=\\S* ", ""))
			.filter(message -> message.startsWith("Seed "))
			.toList();
	}
}
