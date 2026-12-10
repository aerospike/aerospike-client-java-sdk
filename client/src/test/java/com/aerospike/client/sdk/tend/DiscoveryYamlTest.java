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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import com.aerospike.client.sdk.AerospikeException;
import com.aerospike.client.sdk.Cluster;
import com.aerospike.client.sdk.ClusterDefinition;
import com.aerospike.client.sdk.Host;
import com.aerospike.client.sdk.SystemSettings;
import com.aerospike.client.sdk.SystemSettingsRegistry;
import com.aerospike.client.sdk.discovery.DiscoveryExecutionMode;
import com.aerospike.client.sdk.discovery.SeedMergePolicy;
import com.aerospike.client.sdk.discovery.StaticSeedCandidateProvider;
import com.aerospike.client.sdk.policy.Behavior;
import com.aerospike.client.sdk.policy.BehaviorYamlLoader;

/**
 * Discovery selected in the YAML configuration file: the {@code provider}, {@code options} and
 * {@code execution_mode} keys reach the cluster, and lowercase values are accepted.
 */
public class DiscoveryYamlTest {
	private static final Host DEAD_SEED = new Host("127.0.0.1", 1);
	private static final Host DISCOVERED = new Host("127.0.0.1", 2);
	private static final String CLUSTER = "discovery-yaml";

	@AfterEach
	void tearDown() {
		Behavior.restoreBehaviorRegistry();
		SystemSettingsRegistry.getInstance().removeClusterSettings(CLUSTER);
	}

	private static void load(String discovery) throws Exception {
		BehaviorYamlLoader.loadBehaviorsFromString("system:\n  " + CLUSTER + ":\n    discovery:\n" + discovery);
	}

	/**
	 * Cluster named {@link #CLUSTER} with an unreachable seed. {@code provider}, when not null, is
	 * registered in code as {@code host-list}; the YAML file selects it.
	 */
	private static ClusterDefinition definition(TestSeedProvider provider, AtomicReference<Map<String,Object>> options) {
		return new ClusterDefinition(DEAD_SEED)
			.clusterName(CLUSTER)
			.failIfNotConnected(false)
			.tendTimeout(100)
			.withSystemSettings(builder -> {
				if (provider != null) {
					builder.discovery(ops -> ops.addProviderFactory("host-list", opts -> {
						options.set(opts);
						return provider;
					}));
				}
			});
	}

	@Test
	void yamlSelectsRegisteredProviderWithOptionsAndExecutionMode() throws Exception {
		load("""
			      provider: host-list
			      execution_mode: tend
			      merge_policy: replace
			      options:
			        service: Prod
			        timeout: 30s
			""");
		TestSeedProvider provider = new TestSeedProvider(true, true, DISCOVERED);
		AtomicReference<Map<String,Object>> options = new AtomicReference<>();

		try (Cluster cluster = definition(provider, options).connect()) {
			assertEquals(1, provider.calls.get());
			assertEquals(Map.of("service", "Prod", "timeout", "30s"), options.get());
			assertEquals(DiscoveryExecutionMode.TEND, cluster.getSystemSettings().getDiscovery().getExecutionMode());
			assertEquals(SeedMergePolicy.REPLACE, cluster.getSystemSettings().getDiscovery().getMergePolicy());
			assertNull(seedRefresher(cluster).getThread(), "tend mode starts no discovery thread");
			assertEquals(List.of(DEAD_SEED, DISCOVERED), List.of(seeds(cluster)));
		}
	}

	/**
	 * Code selects {@code host-list}; the YAML file, which has priority, selects {@code static}.
	 */
	@Test
	void yamlStaticProviderOverridesCodeProvider() throws Exception {
		load("      provider: static\n");
		TestSeedProvider provider = new TestSeedProvider(true, true, DISCOVERED);
		AtomicReference<Map<String,Object>> options = new AtomicReference<>();
		ClusterDefinition def = new ClusterDefinition(DEAD_SEED)
			.clusterName(CLUSTER)
			.failIfNotConnected(false)
			.tendTimeout(100)
			.withSystemSettings(builder -> builder.discovery(ops -> ops
				.provider("host-list")
				.addProviderFactory("host-list", opts -> {
					options.set(opts);
					return provider;
				})));

		try (Cluster cluster = def.connect()) {
			assertTrue(cluster.getClusterDefinition().getSeedCandidateProvider() instanceof StaticSeedCandidateProvider);
			assertEquals(List.of(DEAD_SEED), List.of(seeds(cluster)));
			assertEquals(0, provider.calls.get());
			assertNull(options.get(), "host-list factory not called");
		}
	}

	@Test
	void unregisteredProviderNamesValidValues() throws Exception {
		load("      provider: consul\n");

		AerospikeException ae = assertThrows(AerospikeException.class, () -> definition(null, null).connect());
		assertTrue(ae.getMessage().contains("Invalid discovery provider 'consul': valid values: static, dns, aws-tags"),
			ae.getMessage());

		TestSeedProvider provider = new TestSeedProvider(false, true, DISCOVERED);
		ae = assertThrows(AerospikeException.class, () -> definition(provider, new AtomicReference<>()).connect());
		assertTrue(ae.getMessage().contains(
			"Invalid discovery provider 'consul': valid values: static, dns, aws-tags, host-list"), ae.getMessage());
	}

	@Test
	void codeSettingsAreUnchangedWithoutYaml() {
		SystemSettings settings = SystemSettingsRegistry.getInstance().getEffectiveSettings(CLUSTER, null);

		assertEquals("", settings.getDiscovery().getProvider());
		assertEquals(DiscoveryExecutionMode.THREAD, settings.getDiscovery().getExecutionMode());
	}

	private static Host[] seeds(Cluster cluster) throws Exception {
		Field field = ClusterTend.class.getDeclaredField("seeds");
		field.setAccessible(true);
		return (Host[])field.get(cluster.getClusterTend());
	}

	private static SeedRefresher seedRefresher(Cluster cluster) throws Exception {
		Field field = Cluster.class.getDeclaredField("seedRefresher");
		field.setAccessible(true);
		return (SeedRefresher)field.get(cluster);
	}
}
