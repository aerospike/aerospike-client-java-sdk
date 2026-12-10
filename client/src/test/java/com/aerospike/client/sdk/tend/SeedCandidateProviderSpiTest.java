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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.aerospike.client.sdk.AerospikeException;
import com.aerospike.client.sdk.Cluster;
import com.aerospike.client.sdk.ClusterDefinition;
import com.aerospike.client.sdk.Host;
import com.aerospike.client.sdk.ResultCode;
import com.aerospike.client.sdk.SystemSettings;
import com.aerospike.client.sdk.discovery.DiscoveryExecutionMode;
import com.aerospike.client.sdk.discovery.DiscoverySettings;
import com.aerospike.client.sdk.discovery.SeedCandidateContext;
import com.aerospike.client.sdk.discovery.SeedCandidateException;
import com.aerospike.client.sdk.discovery.SeedCandidateProvider;
import com.aerospike.client.sdk.discovery.SeedMergePolicy;
import com.aerospike.client.sdk.discovery.StaticSeedCandidateProvider;

public class SeedCandidateProviderSpiTest {
	private static final Host DEAD_SEED = new Host("127.0.0.1", 1);
	private static final Host OTHER_SEED = new Host("127.0.0.1", 2);
	private static final String NAME = "spi";

	/**
	 * slf4j-simple writes {@code [thread] LEVEL logger - message} lines to the current
	 * {@code System.err}; WARN messages from every thread are the legacy warnings.
	 */
	private final ByteArrayOutputStream stderr = new ByteArrayOutputStream();
	private PrintStream originalErr;

	static final class Provider implements SeedCandidateProvider {
		final List<SeedCandidateContext> contexts = new CopyOnWriteArrayList<>();
		final AtomicInteger closes = new AtomicInteger();
		private final boolean periodic;
		volatile RuntimeException refreshError;
		volatile RuntimeException closeError;
		volatile int callsAtClose = -1;

		Provider(boolean periodic) {
			this.periodic = periodic;
		}

		@Override
		public List<Host> refreshSeedCandidates(SeedCandidateContext ctx) {
			contexts.add(ctx);

			if (refreshError != null) {
				throw refreshError;
			}
			return List.of();
		}

		@Override
		public boolean needsPeriodicRefresh() {
			return periodic;
		}

		@Override
		public boolean supportsDeadline() {
			return true;
		}

		@Override
		public void close() {
			callsAtClose = contexts.size();
			closes.incrementAndGet();

			if (closeError != null) {
				throw closeError;
			}
		}
	}

	@BeforeEach
	void setUp() {
		originalErr = System.err;
		System.setErr(new PrintStream(stderr, true, StandardCharsets.UTF_8));
	}

	@AfterEach
	void tearDown() {
		System.setErr(originalErr);
	}

	/**
	 * Tend execution mode, 100 ms tend timeout, 250 ms tend interval, 500 ms discovery refresh
	 * interval and {@code provider} registered as {@link #NAME}. {@code settings} adds to the
	 * system settings; repeated {@code discovery} calls add to the same settings.
	 */
	private static ClusterDefinition definition(SeedCandidateProvider provider, Consumer<SystemSettings.Builder> settings,
		Host... seeds) {
		return new ClusterDefinition(seeds)
			.failIfNotConnected(false)
			.tendTimeout(100)
			.withSystemSettings(builder -> {
				builder
					.refresh(ops -> ops.tendInterval(Duration.ofMillis(250)))
					.discovery(ops -> ops
						.executionMode(DiscoveryExecutionMode.TEND)
						.refreshInterval(Duration.ofMillis(500))
						.provider(NAME)
						.addProviderFactory(NAME, options -> provider));
				settings.accept(builder);
			});
	}

	private static ClusterDefinition definition(SeedCandidateProvider provider, Host... seeds) {
		return definition(provider, builder -> {}, seeds);
	}

	/**
	 * Discovery settings for a {@link SeedRefresher} built directly, as {@link #definition} sets them.
	 */
	private static DiscoverySettings discovery(SeedMergePolicy mergePolicy) {
		return SystemSettings.builder()
			.discovery(ops -> ops
				.executionMode(DiscoveryExecutionMode.TEND)
				.refreshInterval(Duration.ofMillis(500))
				.mergePolicy(mergePolicy))
			.build()
			.mergeWith(SystemSettings.DEFAULT)
			.getDiscovery();
	}

	@Test
	void providerFailureAtInitKeepsStaticSeeds() throws Exception {
		for (SeedMergePolicy mergePolicy : SeedMergePolicy.values()) {
			Provider provider = new Provider(false);
			provider.refreshError = new IllegalStateException("cloud API down");
			stderr.reset();

			try (Cluster cluster = definition(provider, builder -> builder.discovery(ops -> ops.mergePolicy(mergePolicy)),
				DEAD_SEED).connect()) {
				assertArrayEquals(new Host[] {DEAD_SEED}, seeds(cluster));
				assertEquals(1, provider.contexts.size());
				assertTrue(warnings().stream().anyMatch(m ->
					m.startsWith("Seed candidate provider " + Provider.class.getName() + " failed") &&
					m.contains("cloud API down")), mergePolicy + " " + warnings());
			}
		}
	}

	@Test
	void providerFailureAtInitWithNoSeedFails() {
		Provider provider = new Provider(false);
		IllegalStateException error = new IllegalStateException("cloud API down");
		provider.refreshError = error;

		AerospikeException ae = assertThrows(AerospikeException.class, () -> definition(provider).connect());

		assertEquals(ResultCode.SEED_DISCOVERY_FAILED, ae.getResultCode());
		assertTrue(ae.getMessage().contains(Provider.class.getName()), ae.getMessage());
		assertTrue(ae.getMessage().contains("cloud API down"), ae.getMessage());
		assertSame(error, ae.getCause());
		assertTrue(warnings().stream().anyMatch(m ->
			m.startsWith("Seed candidate provider " + Provider.class.getName() + " failed")), warnings().toString());
	}

	@Test
	void seedCandidateExceptionIsHandledAsProviderFailure() throws Exception {
		Provider provider = new Provider(false);
		SeedCandidateException error = new SeedCandidateException("credentials rejected");
		provider.refreshError = error;

		AerospikeException ae = assertThrows(AerospikeException.class, () -> definition(provider).connect());

		assertEquals(ResultCode.SEED_DISCOVERY_FAILED, ae.getResultCode());
		assertTrue(ae.getMessage().contains("credentials rejected"), ae.getMessage());
		assertSame(error, ae.getCause());

		TestSeedProvider periodic = new TestSeedProvider(true, true, OTHER_SEED);
		AtomicReference<Host[]> snapshot = new AtomicReference<>();
		SeedRefresher r = new SeedRefresher(periodic, new ClusterDefinition(), discovery(SeedMergePolicy.MERGE),
			new Host[] {DEAD_SEED}, snapshot::set);
		snapshot.set(r.discover());
		r.start();
		Host[] seeds = snapshot.get();

		periodic.error = new SeedCandidateException("API down");
		r.tend(2, 250);

		assertSame(seeds, snapshot.get());
		assertTrue(warnings().stream().anyMatch(m -> m.contains("API down")), warnings().toString());
	}

	@Test
	void emptyResultWithNoSeedIsDiscoveryFailure() {
		Provider provider = new Provider(false);

		AerospikeException ae = assertThrows(AerospikeException.class, () -> definition(provider).connect());

		assertEquals(ResultCode.SEED_DISCOVERY_FAILED, ae.getResultCode());

		for (String part : new String[] {Provider.class.getName(), "returned no hosts", "Merge policy: merge",
			"configured seeds: 0"}) {
			assertTrue(ae.getMessage().contains(part), ae.getMessage());
		}
		assertEquals(1, provider.closes.get());
	}

	@Test
	void emptyResultWithSeedLeftByMergePolicyIsNotDiscoveryFailure() throws Exception {
		for (SeedMergePolicy mergePolicy : SeedMergePolicy.values()) {
			Provider provider = new Provider(false);

			try (Cluster cluster = definition(provider, builder -> builder.discovery(ops -> ops.mergePolicy(mergePolicy)),
				DEAD_SEED).connect()) {
				assertArrayEquals(new Host[] {DEAD_SEED}, seeds(cluster), mergePolicy.toString());
			}
		}
	}

	@Test
	void providerFailureMessageNamesMergePolicyAndSeedCount() {
		Provider provider = new Provider(false);
		provider.refreshError = new IllegalStateException("cloud API down");

		AerospikeException ae = assertThrows(AerospikeException.class, () -> definition(provider,
			builder -> builder.discovery(ops -> ops.mergePolicy(SeedMergePolicy.DISCOVERY_ONLY))).connect());

		assertEquals(ResultCode.SEED_DISCOVERY_FAILED, ae.getResultCode());

		for (String part : new String[] {Provider.class.getName(), "cloud API down", "Merge policy: discovery_only",
			"configured seeds: 0"}) {
			assertTrue(ae.getMessage().contains(part), ae.getMessage());
		}
	}

	@Test
	void contextAtInitAndOnTend() throws Exception {
		Provider provider = new Provider(true);
		ClusterDefinition def = definition(provider, DEAD_SEED, OTHER_SEED).clusterName("ctx-cluster");

		try (Cluster cluster = def.connect()) {
			await(() -> provider.contexts.size() >= 3);
		}

		List<SeedCandidateContext> contexts = new ArrayList<>(provider.contexts);
		long previous = -1;

		for (int i = 0; i < contexts.size(); i++) {
			SeedCandidateContext ctx = contexts.get(i);

			assertEquals("ctx-cluster", ctx.clusterName);
			assertEquals(List.of(DEAD_SEED, OTHER_SEED), ctx.configuredSeeds);

			if (i == 0) {
				assertEquals(0, ctx.tendIteration);
			}
			else {
				assertTrue(ctx.tendIteration > previous, contexts.toString());
				assertEquals(0, ctx.tendIteration % 2, contexts.toString());
			}
			previous = ctx.tendIteration;
		}
		assertThrows(UnsupportedOperationException.class, () -> contexts.get(0).configuredSeeds.add(DEAD_SEED));
	}

	@Test
	void contextClusterNameNullWhenNotSet() {
		Provider provider = new Provider(false);

		try (Cluster cluster = definition(provider, DEAD_SEED).connect()) {
			assertNull(provider.contexts.get(0).clusterName);
			assertEquals(0, provider.contexts.get(0).tendIteration);
		}
	}

	@Test
	void supportsDeadlineDefaultsToFalse() {
		SeedCandidateProvider provider = new SeedCandidateProvider() {
			@Override
			public List<Host> refreshSeedCandidates(SeedCandidateContext ctx) {
				return List.of();
			}

			@Override
			public boolean needsPeriodicRefresh() {
				return true;
			}
		};
		assertFalse(provider.supportsDeadline());

		AerospikeException ae = assertThrows(AerospikeException.class, () -> definition(provider, DEAD_SEED).connect());
		assertEquals("A seed candidate provider that needs periodic refresh must support a deadline in " +
			"discovery execution mode tend", ae.getBaseMessage());

		definition(provider, builder -> builder.discovery(ops -> ops.executionMode(DiscoveryExecutionMode.THREAD)),
			DEAD_SEED).connect().close();
	}

	@Test
	void invalidPortFailsRefreshAndKeepsLastGood() {
		Host min = new Host("10.0.0.2", 1);
		Host max = new Host("10.0.0.4", 65535);
		TestSeedProvider provider = new TestSeedProvider(true, true, min, max);
		AtomicReference<Host[]> snapshot = new AtomicReference<>();
		SeedRefresher r = new SeedRefresher(provider, new ClusterDefinition(), discovery(SeedMergePolicy.REPLACE),
			new Host[0], snapshot::set);

		Host[] seeds = r.discover();
		assertArrayEquals(new Host[] {min, max}, seeds);
		snapshot.set(seeds);
		r.start();

		String prefix = "Seed candidate provider " + TestSeedProvider.class.getName() +
			" returned invalid host at index ";

		provider.result = call -> List.of(max, new Host("10.0.0.3", 65536), min);
		r.tend(2, 250);
		assertSame(seeds, snapshot.get());

		provider.result = call -> List.of(min, max, new Host("10.0.0.1", 0));
		r.tend(4, 250);
		assertSame(seeds, snapshot.get());

		List<String> warnings = warnings();
		assertEquals(2, warnings.size(), warnings.toString());
		assertTrue(warnings.get(0).startsWith("Seed candidate refresh failed: ") &&
			warnings.get(0).contains(prefix + "1: host 10.0.0.3 65536 has port 65536 outside 1-65535"), warnings.get(0));
		assertTrue(warnings.get(1).startsWith("Seed candidate refresh failed: ") &&
			warnings.get(1).contains(prefix + "2: host 10.0.0.1 0 has port 0 outside 1-65535"), warnings.get(1));

		provider.result = call -> List.of(max);
		r.tend(6, 250);
		assertArrayEquals(new Host[] {max}, snapshot.get());
	}

	@Test
	void emptyHostNameFailsRefreshAndKeepsLastGood() {
		Host a = new Host("10.0.0.1", 3000);
		Host b = new Host("10.0.0.2", 3000);
		TestSeedProvider provider = new TestSeedProvider(true, true, a);
		AtomicReference<Host[]> snapshot = new AtomicReference<>();
		SeedRefresher r = new SeedRefresher(provider, new ClusterDefinition(), discovery(SeedMergePolicy.MERGE),
			new Host[0], snapshot::set);

		Host[] seeds = r.discover();
		snapshot.set(seeds);
		r.start();

		String prefix = "Seed candidate provider " + TestSeedProvider.class.getName() +
			" returned invalid host at index ";

		provider.result = call -> List.of(b, new Host("", 3000));
		r.tend(2, 250);
		assertSame(seeds, snapshot.get());

		provider.result = call -> List.of(new Host(null, 3000), b);
		r.tend(4, 250);
		assertSame(seeds, snapshot.get());

		provider.result = call -> {
			List<Host> list = new ArrayList<>();
			list.add(b);
			list.add(null);
			return list;
		};
		r.tend(6, 250);
		assertSame(seeds, snapshot.get());

		List<String> warnings = warnings();
		assertEquals(3, warnings.size(), warnings.toString());
		assertTrue(warnings.get(0).startsWith("Seed candidate refresh failed: ") &&
			warnings.get(0).contains(prefix + "1: host  3000 has a null or empty name"), warnings.get(0));
		assertTrue(warnings.get(1).startsWith("Seed candidate refresh failed: ") &&
			warnings.get(1).contains(prefix + "0: host null 3000 has a null or empty name"), warnings.get(1));
		assertTrue(warnings.get(2).startsWith("Seed candidate refresh failed: ") &&
			warnings.get(2).contains(prefix + "1: host is null"), warnings.get(2));
	}

	@Test
	void configuredSeedReturnedUnchangedIsAccepted() {
		Host seed = new Host("10.0.1.1", 0);
		Host a = new Host("10.0.0.1", 3000);
		TestSeedProvider provider = new TestSeedProvider(true, true, seed, a);
		AtomicReference<Host[]> snapshot = new AtomicReference<>();
		SeedRefresher r = new SeedRefresher(provider, new ClusterDefinition(), discovery(SeedMergePolicy.REPLACE),
			new Host[] {seed}, snapshot::set);

		Host[] seeds = r.discover();
		assertArrayEquals(new Host[] {seed, a}, seeds);
		snapshot.set(seeds);
		r.start();

		provider.result = call -> List.of(a, seed);
		r.tend(2, 250);
		assertArrayEquals(new Host[] {a, seed}, snapshot.get());

		provider.result = call -> List.of(a, new Host("10.0.1.1", "tls", 0));
		r.tend(4, 250);
		assertArrayEquals(new Host[] {a, seed}, snapshot.get());
		assertEquals(0, warnings().size(), warnings().toString());

		Host[] lastGood = snapshot.get();
		provider.result = call -> List.of(a, new Host("10.0.1.2", 0));
		r.tend(6, 250);
		assertSame(lastGood, snapshot.get());

		List<String> warnings = warnings();
		assertEquals(1, warnings.size(), warnings.toString());
		assertTrue(warnings.get(0).contains("returned invalid host at index 1: host 10.0.1.2 0"), warnings.get(0));
	}

	@Test
	void invalidHostAtInitKeepsStaticSeeds() throws Exception {
		for (SeedMergePolicy mergePolicy : SeedMergePolicy.values()) {
			TestSeedProvider provider = new TestSeedProvider(false, true, new Host("10.0.0.1", 3000),
				new Host("10.0.0.2", 70000));
			stderr.reset();

			try (Cluster cluster = definition(provider, builder -> builder.discovery(ops -> ops.mergePolicy(mergePolicy)),
				DEAD_SEED).connect()) {
				assertArrayEquals(new Host[] {DEAD_SEED}, seeds(cluster));
				assertEquals(1, provider.calls.get());
				assertTrue(warnings().stream().anyMatch(m ->
					m.startsWith("Seed candidate provider " + TestSeedProvider.class.getName() + " failed") &&
					m.contains("returned invalid host at index 1: host 10.0.0.2 70000 has port 70000 outside 1-65535")),
					mergePolicy + " " + warnings());
			}
		}
	}

	@Test
	void builtInProviderInvalidHostAtInitWithNoSeedFails() {
		SeedRefresher r = new SeedRefresher(new StaticSeedCandidateProvider(new Host("10.0.0.2", 3000),
			new Host("10.0.0.1", 65536)), new ClusterDefinition(), discovery(SeedMergePolicy.DISCOVERY_ONLY),
			new Host[0], hosts -> {});

		AerospikeException ae = assertThrows(AerospikeException.class, r::discover);
		assertEquals(ResultCode.SEED_DISCOVERY_FAILED, ae.getResultCode());
		assertTrue(ae.getMessage().contains("Seed candidate provider static returned invalid host at index 1: " +
			"host 10.0.0.1 65536 has port 65536 outside 1-65535"), ae.getMessage());
		assertTrue(warnings().stream().anyMatch(m ->
			m.startsWith("Seed candidate provider static failed") && m.contains("at index 1")), warnings().toString());
	}

	@Test
	void closeCalledOnceAfterRefreshStops() throws Exception {
		Provider provider = new Provider(true);
		Cluster cluster = definition(provider, DEAD_SEED).connect();
		await(() -> provider.contexts.size() >= 2);

		cluster.close();
		await(() -> provider.closes.get() == 1);
		assertEquals(provider.callsAtClose, provider.contexts.size());

		int tends = cluster.getInvalidNodeCount();
		Thread.sleep(1000);
		cluster.close();

		assertEquals(1, provider.closes.get());
		assertEquals(provider.callsAtClose, provider.contexts.size());
		assertTrue(cluster.getInvalidNodeCount() <= tends + 1);
	}

	@Test
	void closeExceptionIsLoggedNotThrown() throws Exception {
		Provider provider = new Provider(false);
		provider.closeError = new IllegalStateException("close boom");

		Cluster cluster = definition(provider, DEAD_SEED).connect();
		cluster.close();

		await(() -> provider.closes.get() == 1);
		await(() -> warnings().stream().anyMatch(m -> m.contains("close boom")));
		assertTrue(warnings().stream().anyMatch(m ->
			m.startsWith("Seed candidate provider " + Provider.class.getName() + " close failed") &&
			m.contains("close boom")), warnings().toString());
	}

	@Test
	void sharedProviderClosedByEachClient() throws Exception {
		Provider provider = new Provider(false);
		Cluster c1 = definition(provider, DEAD_SEED).connect();
		Cluster c2 = definition(provider, DEAD_SEED).connect();

		c1.close();
		await(() -> provider.closes.get() == 1);
		c2.close();
		await(() -> provider.closes.get() == 2);
	}

	/**
	 * Messages of the WARN lines logged so far, from every thread.
	 */
	private List<String> warnings() {
		return stderr.toString(StandardCharsets.UTF_8).lines()
			.filter(line -> line.contains("] WARN "))
			.map(line -> line.substring(line.indexOf(" - ") + 3))
			.toList();
	}

	/**
	 * The cluster's current seeds. The legacy test read {@code Cluster.getSeeds()}.
	 */
	private static Host[] seeds(Cluster cluster) throws Exception {
		Field field = ClusterTend.class.getDeclaredField("seeds");
		field.setAccessible(true);
		return (Host[])field.get(cluster.getClusterTend());
	}

	private static void await(BooleanSupplier condition) throws InterruptedException {
		long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);

		while (! condition.getAsBoolean()) {
			assertTrue(System.nanoTime() < deadline, "condition not met in time");
			Thread.sleep(5);
		}
	}
}
