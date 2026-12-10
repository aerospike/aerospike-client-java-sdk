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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.function.Consumer;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import com.aerospike.client.sdk.AerospikeException;
import com.aerospike.client.sdk.Cluster;
import com.aerospike.client.sdk.ClusterDefinition;
import com.aerospike.client.sdk.Host;
import com.aerospike.client.sdk.SystemSettingsRegistry;
import com.aerospike.client.sdk.discovery.PassThroughAddressTranslator;
import com.aerospike.client.sdk.discovery.PortMapAddressTranslator;
import com.aerospike.client.sdk.discovery.TranslationMissMode;
import com.aerospike.client.sdk.policy.Behavior;
import com.aerospike.client.sdk.policy.BehaviorYamlLoader;

/**
 * The translation system settings choose the cluster's address translator and services list:
 * {@code provider}, {@code static_map}, {@code port_map} and {@code use_services_alternate}, from
 * YAML or code.
 */
public class TranslationSettingsTest {
	private static final String CLUSTER = "translation-yaml";

	@AfterEach
	void tearDown() {
		Behavior.restoreBehaviorRegistry();
		SystemSettingsRegistry.getInstance().removeClusterSettings(CLUSTER);
	}

	private static void yaml(String translation) throws Exception {
		BehaviorYamlLoader.loadBehaviorsFromString("system:\n  " + CLUSTER + ":\n    translation:\n" + translation);
	}

	/**
	 * Cluster named {@link #CLUSTER} with an unreachable seed. {@code code} adds code settings.
	 */
	private static Cluster connect(Consumer<ClusterDefinition> code) {
		ClusterDefinition def = new ClusterDefinition("127.0.0.1", 1)
			.clusterName(CLUSTER)
			.failIfNotConnected(false)
			.tendTimeout(100);
		code.accept(def);
		return def.connect();
	}

	private static Cluster connect() {
		return connect(def -> {});
	}

	/**
	 * The tech spec example: servers advertise a reachable alternate address per node.
	 */
	@Test
	void yamlPassThroughWithServicesAlternate() throws Exception {
		yaml("""
			      provider: pass-through
			      use_services_alternate: true
			""");

		try (Cluster cluster = connect()) {
			ClusterTend tend = cluster.getClusterTend();

			assertEquals("pass-through", tend.translatorName());
			assertTrue(cluster.getClusterDefinition().isUseServicesAlternate());
			assertEquals(new Host("node1.priv.example.com", 31002),
				tend.translateAddress("BB9", null, "node1.priv.example.com", 31002));
		}
	}

	@Test
	void yamlStaticMapProvider() throws Exception {
		yaml("""
			      provider: static-map
			      on_miss: strict
			      static_map:
			        10.0.0.1: 192.168.1.1
			""");

		try (Cluster cluster = connect()) {
			ClusterTend tend = cluster.getClusterTend();

			assertEquals("static-map", tend.translatorName());
			assertEquals(new Host("192.168.1.1", 3000), tend.translateAddress("BB9", null, "10.0.0.1", 3000));
			assertThrows(AerospikeException.TranslationMiss.class, () -> tend.translateAddress("BB9", null, "10.0.0.2", 3000));
		}
	}

	@Test
	void yamlPortMapWithoutProviderSelectsPortMap() throws Exception {
		yaml("""
			      port_map:
			        "10.0.0.1:3000": "lb.example.com:30001"
			""");

		try (Cluster cluster = connect()) {
			ClusterTend tend = cluster.getClusterTend();

			assertEquals("port-map", tend.translatorName());
			assertEquals(new Host("lb.example.com", 30001), tend.translateAddress("BB9", null, "10.0.0.1", 3000));
		}
	}

	@Test
	void yamlStaticMapWithoutProviderIsIpMap() throws Exception {
		yaml("""
			      static_map:
			        10.0.0.1: 192.168.1.1
			""");

		try (Cluster cluster = connect(def -> def.ipMap(Map.of("10.0.0.1", "172.16.0.1")))) {
			ClusterDefinition def = cluster.getClusterDefinition();

			assertNull(def.getAddressTranslator());
			assertEquals(Map.of("10.0.0.1", "192.168.1.1"), def.getIpMap());
			assertEquals(new Host("192.168.1.1", 3000), cluster.getClusterTend().translateAddress("BB9", null, "10.0.0.1", 3000));
		}
	}

	@Test
	void yamlStaticMapWithoutProviderReplacesCodeTranslator() throws Exception {
		yaml("""
			      static_map:
			        10.0.0.1: 192.168.1.1
			""");

		try (Cluster cluster = connect(def -> def.addressTranslator(PassThroughAddressTranslator.INSTANCE))) {
			ClusterTend tend = cluster.getClusterTend();

			assertEquals("static-map", tend.translatorName());
			assertEquals(new Host("192.168.1.1", 3000), tend.translateAddress("BB9", null, "10.0.0.1", 3000));
		}
	}

	@Test
	void yamlProviderReplacesCodeTranslatorAndServicesAlternate() throws Exception {
		yaml("""
			      provider: pass-through
			      use_services_alternate: false
			""");
		PortMapAddressTranslator code = new PortMapAddressTranslator(Map.of("10.0.0.1:3000", "lb.example.com:30001"));

		try (Cluster cluster = connect(def -> def.addressTranslator(code).usingServicesAlternate())) {
			ClusterDefinition def = cluster.getClusterDefinition();

			assertSame(PassThroughAddressTranslator.INSTANCE, def.getAddressTranslator());
			assertEquals("pass-through", cluster.getClusterTend().translatorName());
			assertFalse(def.isUseServicesAlternate());
		}
	}

	@Test
	void codeTranslationSettingsSelectTranslator() {
		try (Cluster cluster = connect(def -> def.withSystemSettings(builder -> builder.translation(ops -> ops
			.provider("port-map")
			.portMap(Map.of("BB9", "lb.example.com:30009"))
			.onMiss(TranslationMissMode.STRICT)
			.useServicesAlternate(true))))) {
			ClusterTend tend = cluster.getClusterTend();

			assertEquals("port-map", tend.translatorName());
			assertEquals(new Host("lb.example.com", 30009), tend.translateAddress("BB9", null, "10.0.0.1", 3000));
			assertTrue(cluster.getClusterDefinition().isUseServicesAlternate());
		}
	}

	@Test
	void withoutTranslationSettingsCodeChoiceIsKept() {
		PortMapAddressTranslator code = new PortMapAddressTranslator(Map.of("10.0.0.1:3000", "lb.example.com:30001"));

		try (Cluster cluster = connect(def -> def.addressTranslator(code).usingServicesAlternate())) {
			assertSame(code, cluster.getClusterDefinition().getAddressTranslator());
			assertTrue(cluster.getClusterDefinition().isUseServicesAlternate());
		}

		try (Cluster cluster = connect()) {
			assertNull(cluster.getClusterDefinition().getAddressTranslator());
			assertFalse(cluster.getClusterDefinition().isUseServicesAlternate());
			assertEquals("static-map", cluster.getClusterTend().translatorName());
		}
	}

	@Test
	void mapNotUsedByProviderIsLogged() throws Exception {
		yaml("""
			      provider: pass-through
			      static_map:
			        10.0.0.1: 192.168.1.1
			""");
		ByteArrayOutputStream stderr = new ByteArrayOutputStream();
		PrintStream originalErr = System.err;
		System.setErr(new PrintStream(stderr, true, StandardCharsets.UTF_8));

		try (Cluster cluster = connect()) {
			assertEquals("pass-through", cluster.getClusterTend().translatorName());
		}
		finally {
			System.setErr(originalErr);
		}
		String log = stderr.toString(StandardCharsets.UTF_8);
		assertTrue(log.contains("WARN") && log.contains("Translation static_map is ignored: translation provider is pass-through"),
			log);
	}

	@Test
	void invalidProviderFailsConnect() throws Exception {
		yaml("      provider: nat\n");

		AerospikeException ae = assertThrows(AerospikeException.class, TranslationSettingsTest::connect);
		assertTrue(ae.getMessage().contains("Invalid translation provider 'nat': valid values: static-map, port-map, pass-through"),
			ae.getMessage());
	}

	@Test
	void bothMapsWithoutProviderFailConnect() throws Exception {
		yaml("""
			      static_map:
			        10.0.0.1: 192.168.1.1
			      port_map:
			        "10.0.0.1:3000": "lb.example.com:30001"
			""");

		AerospikeException ae = assertThrows(AerospikeException.class, TranslationSettingsTest::connect);
		assertTrue(ae.getMessage().contains("static_map and port_map are both set"), ae.getMessage());
	}
}
