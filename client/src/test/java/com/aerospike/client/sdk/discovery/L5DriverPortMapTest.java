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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetAddress;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;

import com.aerospike.client.sdk.Cluster;
import com.aerospike.client.sdk.ClusterDefinition;
import com.aerospike.client.sdk.Host;
import com.aerospike.client.sdk.Node;
import com.aerospike.client.sdk.tend.StubNodeServer;

public class L5DriverPortMapTest {
	private static final String PEERS = "1,3000,[[BB9B,,[10.255.0.2]]]";

	@Test
	void nodeNameKeyRoutesPeer() throws Exception {
		try (StubNodeServer a = stub("BB9A"); StubNodeServer b = stub("BB9B")) {
			a.setPeers(PEERS);
			assertPeerAt(a, b, "BB9B=127.0.0.1:" + b.port());
		}
	}

	@Test
	void advertisedAddressKeyRoutesPeer() throws Exception {
		try (StubNodeServer a = stub("BB9A"); StubNodeServer b = stub("BB9B")) {
			a.setPeers(PEERS);
			assertPeerAt(a, b, "10.255.0.2:3000=127.0.0.1:" + b.port());
		}
	}

	private static StubNodeServer stub(String name) throws Exception {
		StubNodeServer stub = new StubNodeServer(InetAddress.getByName("127.0.0.1"), 0, name);
		stub.setInfo("service-clear-std", "127.0.0.1:" + stub.port());
		return stub;
	}

	private static void assertPeerAt(StubNodeServer a, StubNodeServer b, String portMap) throws InterruptedException {
		L5Driver.Options options = new L5Driver.Options(new String[] {"--seed", "127.0.0.1:" + a.port(), "--shape", "port-map",
			"--port-map", "BB9A=127.0.0.1:" + a.port() + ',' + portMap, "--tend-interval", "250", "--timeout", "1000", "--namespace", "test", "--set", "l5"}, null);

		try (Cluster cluster = options.definition().connect()) {
			ClusterDefinition def = cluster.getClusterDefinition();
			assertEquals(250, def.getTendInterval());
			assertEquals(1000, def.getTendTimeout());
			assertEquals(TranslationMissMode.STRICT, def.getTranslationOnMiss());
			assertFalse(def.isUseServicesAlternate());

			Node peer = await(cluster, "BB9B");
			assertEquals(new Host("127.0.0.1", b.port()), peer.getHost());
			assertTrue(b.commands().contains("node"));
		}
	}

	static Node await(Cluster cluster, String name) throws InterruptedException {
		long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);

		while (System.nanoTime() < deadline) {
			for (Node node : cluster.getNodes()) {
				if (node.getName().equals(name)) {
					return node;
				}
			}
			Thread.sleep(20);
		}
		throw new AssertionError("cluster never held " + name + "; nodes " + Arrays.toString(cluster.getNodes()));
	}
}
