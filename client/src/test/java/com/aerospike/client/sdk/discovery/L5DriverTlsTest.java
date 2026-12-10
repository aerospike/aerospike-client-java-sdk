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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import com.aerospike.client.sdk.Cluster;
import com.aerospike.client.sdk.ClusterDefinition;
import com.aerospike.client.sdk.Host;
import com.aerospike.client.sdk.Node;
import com.aerospike.client.sdk.tend.StubNodeServer;

public class L5DriverTlsTest {
	private static final String TLS_NAME = "tls.l5.test";
	private static final String PASS = "changeit";

	private static Path dir;
	private static SSLContext server;

	@BeforeAll
	static void certificates() throws Exception {
		dir = Files.createTempDirectory("l5-driver-tls");
		dir.toFile().deleteOnExit();
		keytool("-genkeypair", "-alias", "ca", "-keyalg", "EC", "-dname", "CN=L5 Driver Test CA", "-ext", "bc:c",
			"-validity", "2", "-keystore", "ca.p12");
		keytool("-exportcert", "-rfc", "-alias", "ca", "-keystore", "ca.p12", "-file", "ca.pem");
		keytool("-genkeypair", "-alias", "node", "-keyalg", "EC", "-dname", "CN=L5 Driver Test Node", "-validity", "2",
			"-keystore", "node.p12");
		keytool("-certreq", "-alias", "node", "-keystore", "node.p12", "-file", "node.csr");
		keytool("-gencert", "-rfc", "-alias", "ca", "-keystore", "ca.p12", "-infile", "node.csr", "-outfile", "node.pem",
			"-ext", "SAN=dns:" + TLS_NAME, "-validity", "2");
		keytool("-importcert", "-noprompt", "-alias", "ca", "-keystore", "node.p12", "-file", "ca.pem");
		keytool("-importcert", "-alias", "node", "-keystore", "node.p12", "-file", "node.pem");

		KeyStore store = KeyStore.getInstance("PKCS12");

		try (InputStream in = new FileInputStream(dir.resolve("node.p12").toFile())) {
			store.load(in, PASS.toCharArray());
		}
		KeyManagerFactory keys = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
		keys.init(store, PASS.toCharArray());
		server = SSLContext.getInstance("TLS");
		server.init(keys.getKeyManagers(), null, null);
	}

	@Test
	void withoutTlsNameConnectsInTheClear() {
		L5Driver.Options options = options("pass-through", "127.0.0.1:3000");
		ClusterDefinition def = options.definition();

		assertNull(def.getTlsBuilder());
		assertFalse(def.isTlsEnabled());
		assertNull(options.seed.tlsName);
	}

	@Test
	void tlsNameWithoutCaFileTrustsTheDefaultStore() {
		L5Driver.Options options = options("pass-through", "127.0.0.1:3000", "--tls-name", TLS_NAME);
		ClusterDefinition def = options.definition();

		assertNotNull(def.getTlsBuilder());
		assertTrue(def.isTlsEnabled());
		assertEquals(TLS_NAME, def.getTlsBuilder().getTlsName());
		assertNull(def.getTlsBuilder().createSslContext());
		assertEquals(new Host("127.0.0.1", TLS_NAME, 3000), options.seed);
		assertEquals(TLS_NAME, options.seed.tlsName);
	}

	@Test
	void caFileWithoutTlsNameIsABadFlag() throws Exception {
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
			() -> options("pass-through", "127.0.0.1:3000", "--tls-ca-file", ca()), "--tls-ca-file without --tls-name accepted");

		assertEquals("--tls-ca-file only with --tls-name", e.getMessage());
		assertEquals(2, driver("", "--seed", "127.0.0.1:3000", "--shape", "pass-through", "--tend-interval", "250",
			"--timeout", "1000", "--namespace", "test", "--set", "l5", "--tls-ca-file", ca()).status);
	}

	@Test
	void passThroughUsesTheTlsAlternateList() throws Exception {
		try (StubNodeServer a = stub("BB9A"); StubNodeServer b = stub("BB9B")) {
			a.setInfo("service-tls-alt", "127.0.0.1:" + a.port());
			a.setInfo("peers-tls-alt", "1,,[[BB9B," + TLS_NAME + ",[127.0.0.1:" + b.port() + "]]]");
			a.setInfo("peers-tls-std", "1,,[[BB9B," + TLS_NAME + ",[10.255.0.2:" + b.port() + "]]]");
			b.setInfo("service-tls-alt", "127.0.0.1:" + b.port());
			L5Driver.Options options = options("pass-through", "127.0.0.1:" + a.port(), "--tls-name", TLS_NAME,
				"--tls-ca-file", ca());

			try (Cluster cluster = options.definition().connect()) {
				Node peer = L5DriverPortMapTest.await(cluster, "BB9B");
				Host host = peer.getHost();
				assertEquals("127.0.0.1", host.name);
				assertEquals(TLS_NAME, host.tlsName);
				assertEquals(b.port(), host.port);
			}
			List<String> commands = a.commands();
			assertTrue(commands.contains("service-tls-alt"), commands.toString());
			assertTrue(commands.contains("peers-tls-alt"), commands.toString());

			for (String command : commands) {
				assertFalse(command.startsWith("peers-clear") || command.startsWith("service-clear"), commands.toString());
			}
			assertTrue(b.commands().contains("node"));
		}
	}

	@Test
	void certificateNotMatchingTlsNameExits3() throws Exception {
		try (StubNodeServer a = stub("BB9A")) {
			a.setInfo("service-tls-alt", "127.0.0.1:" + a.port());
			a.setInfo("peers-tls-alt", "1,,[]");
			String seed = "127.0.0.1:" + a.port();

			Result matching = driver("quit\n", "--seed", seed, "--shape", "pass-through", "--tend-interval", "250",
				"--timeout", "1000", "--namespace", "test", "--set", "l5", "--tls-name", TLS_NAME, "--tls-ca-file", ca());
			assertEquals(0, matching.status, matching.stderr);

			Result other = driver("quit\n", "--seed", seed, "--shape", "pass-through", "--tend-interval", "250",
				"--timeout", "1000", "--namespace", "test", "--set", "l5", "--tls-name", "other.l5.test", "--tls-ca-file", ca());
			assertEquals(3, other.status, other.stderr);
			assertTrue(other.stdout.matches("\\{\"type\":\"error\",\"t\":\\d+,\"message\":\"client not created: " +
				".*Invalid TLS name: other\\.l5\\.test.*\"\\}\n"), other.stdout);
		}
	}

	private static StubNodeServer stub(String name) throws IOException {
		return new StubNodeServer(InetAddress.getByName("127.0.0.1"), 0, name, server);
	}

	private static L5Driver.Options options(String shape, String seed, String... flags) {
		List<String> args = new ArrayList<>(Arrays.asList("--seed", seed, "--shape", shape, "--tend-interval", "250",
			"--timeout", "1000", "--namespace", "test", "--set", "l5"));
		args.addAll(Arrays.asList(flags));
		return new L5Driver.Options(args.toArray(new String[0]), null);
	}

	private static String ca() {
		return dir.resolve("ca.pem").toString();
	}

	private static void keytool(String... args) throws Exception {
		List<String> command = new ArrayList<>();
		command.add(new File(System.getProperty("java.home"), "bin/keytool").getPath());
		command.addAll(Arrays.asList(args));
		command.addAll(Arrays.asList("-storetype", "PKCS12", "-storepass", PASS));
		Process process = new ProcessBuilder(command).directory(dir.toFile()).redirectErrorStream(true).start();
		String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);

		if (process.waitFor() != 0) {
			throw new IOException("keytool " + String.join(" ", args) + ": " + output);
		}
	}

	private static final class Result {
		int status;
		String stdout;
		String stderr;
	}

	/**
	 * Run the driver in its own JVM with {@code stdin} as its input, and return its exit status and
	 * output.
	 */
	private static Result driver(String stdin, String... args) throws Exception {
		List<String> command = new ArrayList<>(Arrays.asList(new File(System.getProperty("java.home"), "bin/java").getPath(),
			"-cp", System.getProperty("java.class.path"), L5Driver.class.getName()));
		command.addAll(Arrays.asList(args));
		Process process = new ProcessBuilder(command).start();
		ByteArrayOutputStream err = new ByteArrayOutputStream();
		Thread errReader = new Thread(() -> {
			try {
				process.getErrorStream().transferTo(err);
			}
			catch (IOException e) {
			}
		});
		errReader.start();

		try (OutputStream in = process.getOutputStream()) {
			in.write(stdin.getBytes(StandardCharsets.UTF_8));
		}
		String stdout = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);

		if (! process.waitFor(60, TimeUnit.SECONDS)) {
			process.destroyForcibly();
			fail("driver did not exit: " + command);
		}
		errReader.join();
		Result result = new Result();
		result.status = process.exitValue();
		result.stdout = stdout;
		result.stderr = err.toString(StandardCharsets.UTF_8);
		return result;
	}
}
