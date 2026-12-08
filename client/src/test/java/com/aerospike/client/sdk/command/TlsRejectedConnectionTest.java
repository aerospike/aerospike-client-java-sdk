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
package com.aerospike.client.sdk.command;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Field;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.Enumeration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSession;
import javax.net.ssl.SSLSessionContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import com.aerospike.client.sdk.AerospikeException;
import com.aerospike.client.sdk.Cluster;
import com.aerospike.client.sdk.ClusterDefinition;
import com.aerospike.client.sdk.Host;
import com.aerospike.client.sdk.Node;
import com.aerospike.client.sdk.ResultCode;
import com.aerospike.client.sdk.metrics.LatencyType;
import com.aerospike.client.sdk.policy.Behavior;
import com.aerospike.client.sdk.policy.Behavior.Mode;
import com.aerospike.client.sdk.policy.Behavior.OpKind;
import com.aerospike.client.sdk.policy.Behavior.OpShape;
import com.aerospike.client.sdk.policy.Behavior.Selectors;
import com.aerospike.client.sdk.policy.ResolvedSettings;
import com.aerospike.client.sdk.tend.NodeValidator;
import com.aerospike.client.sdk.util.Version;

/**
 * A server that rejects the client certificate of a new TLS connection fails it with an alert. Over
 * TLS 1.3 the alert arrives on the connection's first read, after a write was sent on it. The
 * server never processed that write, so it is not in doubt. Access control is off, so no
 * authentication round trip runs on a new connection before the write.
 */
public class TlsRejectedConnectionTest {
	private static final String NAMESPACE = "test";
	private static final String TLS_NAME = "tls-name";
	private static final int TIMEOUT = 2000;
	private static final int REJECT_DELAY = 200;

	private static KeyStore keyStore;
	private static SSLContext context;

	private Peer peer;
	private Cluster cluster;
	private Node node;

	@BeforeAll
	static void createContext() throws Exception {
		keyStore = keyStore();
		context = tlsContext();
	}

	@AfterEach
	void tearDown() throws Exception {
		if (node != null) {
			node.close();
		}

		if (cluster != null) {
			cluster.close();
		}

		if (peer != null) {
			peer.close();
		}
	}

	@Test
	void tls13RejectedWriteIsNotInDoubt() throws Exception {
		start("TLSv1.3");
		peer.reject = true;

		AerospikeException ae = assertThrows(AerospikeException.class, () -> new TestCommand(true, 1).execute());

		assertEquals(ResultCode.SERVER_NOT_AVAILABLE, ae.getResultCode());
		assertFalse(ae.getInDoubt(), causes(ae));
		assertTrue(alertAfterWrite(ae), causes(ae));
		assertEquals(0, peer.requests.get());
	}

	@Test
	void tls13RejectedWriteRetriedOnNewConnectionsIsNotInDoubt() throws Exception {
		start("TLSv1.3");
		int accepted = peer.accepted.get();
		peer.reject = true;

		AerospikeException ae = assertThrows(AerospikeException.class, () -> new TestCommand(true, 3).execute());

		assertEquals(ResultCode.SERVER_NOT_AVAILABLE, ae.getResultCode());
		assertFalse(ae.getInDoubt(), causes(ae));
		assertEquals(accepted + 3, peer.accepted.get());
		assertTrue(alertAfterWrite(ae), causes(ae));
		assertEquals(0, peer.requests.get());
	}

	@Test
	void tls13RejectionThenAcceptedRetrySucceeds() throws Exception {
		start("TLSv1.3");
		peer.rejectNext.set(1);

		new TestCommand(true, 2).execute();

		assertEquals(1, peer.requests.get());
	}

	@Test
	void tls12RejectedConnectionFailsBeforeWrite() throws Exception {
		start("TLSv1.2");
		peer.reject = true;

		AerospikeException ae = assertThrows(AerospikeException.class, () -> new TestCommand(true, 1).execute());

		assertEquals(ResultCode.SERVER_NOT_AVAILABLE, ae.getResultCode());
		assertFalse(ae.getInDoubt(), causes(ae));
		assertEquals(0, peer.requests.get());
	}

	@Test
	void tls13ConnectionClosedAfterWriteIsInDoubt() throws Exception {
		start("TLSv1.3");
		peer.closeAfterRequest = true;

		AerospikeException ae = assertThrows(AerospikeException.class, () -> new TestCommand(true, 1).execute());

		assertEquals(ResultCode.SERVER_NOT_AVAILABLE, ae.getResultCode());
		assertTrue(ae.getInDoubt(), causes(ae));
		assertEquals(1, peer.requests.get());
	}

	@Test
	void rejectionOnlyBeforeAnyResponseAndOnlyForReceivedRejectionAlerts() throws Exception {
		start("TLSv1.3");
		InetSocketAddress address = new InetSocketAddress(InetAddress.getLoopbackAddress(), peer.port());
		Connection conn = new Connection(cluster.getClusterDefinition().getTlsBuilder(), TLS_NAME, address, TIMEOUT,
			cluster);

		try {
			for (String alert : new String[] {"bad_certificate", "certificate_required", "unknown_ca",
				"certificate_unknown", "certificate_expired", "certificate_revoked", "unsupported_certificate",
				"access_denied", "handshake_failure"}) {
				assertTrue(conn.isRejectedBeforeResponse(new SSLException("Received fatal alert: " + alert)), alert);
			}
			assertTrue(conn.isRejectedBeforeResponse(
				new SSLException("(certificate_unknown) Received fatal alert: certificate_unknown")));
			assertTrue(conn.isRejectedBeforeResponse(new IOException(new SSLException("Received fatal alert: bad_certificate"))));

			assertFalse(conn.isRejectedBeforeResponse(new SSLException("Received fatal alert: bad_record_mac")));
			assertFalse(conn.isRejectedBeforeResponse(new SSLException("Received fatal alert: internal_error")));
			assertFalse(conn.isRejectedBeforeResponse(new SSLException("(bad_record_mac) Received fatal alert: bad_record_mac")));
			assertFalse(conn.isRejectedBeforeResponse(new SSLException("Tag mismatch")));
			assertFalse(conn.isRejectedBeforeResponse(new EOFException()));

			conn.write(new byte[8], 8);
			conn.readFully(new byte[8], 8);

			assertFalse(conn.isRejectedBeforeResponse(new SSLException("Received fatal alert: bad_certificate")));
		}
		finally {
			conn.close();
		}

		Connection plain = new Connection(new InetSocketAddress(InetAddress.getLoopbackAddress(), peer.plainPort()),
			TIMEOUT, cluster);

		try {
			assertFalse(plain.isRejectedBeforeResponse(new SSLException("Received fatal alert: bad_certificate")));
		}
		finally {
			plain.close();
		}
	}

	/**
	 * Start a TLS peer that requires a client certificate and enables only the given protocol, and
	 * a node on it. The node's first connection is confirmed with a round trip before the test
	 * starts rejecting certificates.
	 */
	private void start(String protocol) throws Exception {
		peer = new Peer(protocol);

		cluster = new ClusterDefinition(new Host("127.0.0.1", TLS_NAME, 1))
			.failIfNotConnected(false)
			.tendTimeout(100)
			.withTlsConfig(tls -> tls.customSslContext(context))
			.connect();

		InetSocketAddress address = new InetSocketAddress(InetAddress.getLoopbackAddress(), peer.port());
		NodeValidator nv = new NodeValidator();
		nv.name = "BB9000000000001";
		nv.primaryHost = new Host("127.0.0.1", TLS_NAME, peer.port());
		nv.primaryAddress = address;
		nv.primaryConn = new Connection(cluster.getClusterDefinition().getTlsBuilder(), TLS_NAME, address, TIMEOUT,
			cluster);
		nv.primaryConn.write(new byte[8], 8);
		nv.primaryConn.readFully(new byte[8], 8);
		nv.version = new Version("8.1.0.0");
		node = new Node(cluster, nv);
		peer.requests.set(0);
		forgetSessions();
	}

	/**
	 * Invalidate the client's cached TLS sessions, so a new connection runs a full handshake in
	 * which the peer checks the client certificate instead of resuming the first connection's
	 * session.
	 */
	private static void forgetSessions() {
		SSLSessionContext sessions = context.getClientSessionContext();

		for (Enumeration<byte[]> ids = sessions.getIds(); ids.hasMoreElements();) {
			SSLSession session = sessions.getSession(ids.nextElement());

			if (session != null) {
				session.invalidate();
			}
		}
	}

	/**
	 * Return true when every attempt failed on a received TLS alert, that is, on the read after the
	 * write and not on the write.
	 */
	private static boolean alertAfterWrite(AerospikeException ae) {
		List<AerospikeException> all = new java.util.ArrayList<>();

		if (ae.getSubExceptions() != null) {
			all.addAll(ae.getSubExceptions());
		}
		all.add(ae);

		for (AerospikeException e : all) {
			Throwable cause = e.getCause();

			if (! (cause instanceof SSLException) || ! cause.getMessage().contains("Received fatal alert: ")) {
				return false;
			}
		}
		return true;
	}

	/**
	 * The exception, its sub-exceptions and their causes, for assertion messages.
	 */
	private static String causes(AerospikeException ae) {
		StringBuilder sb = new StringBuilder();
		List<AerospikeException> all = new java.util.ArrayList<>();

		if (ae.getSubExceptions() != null) {
			all.addAll(ae.getSubExceptions());
		}
		all.add(ae);

		for (AerospikeException e : all) {
			sb.append('\n').append(e.getMessage());

			for (Throwable t = e.getCause(); t != null; t = t.getCause()) {
				sb.append("\n  caused by ").append(t);
			}
		}
		return sb.toString();
	}

	private static ResolvedSettings settings(int attempts) {
		return Behavior.DEFAULT
			.deriveWithChanges("tls-rejected-connection", builder -> builder
				.on(Selectors.all(), ops -> ops
					.abandonCallAfter(Duration.ofMillis(TIMEOUT))
					.waitForCallToComplete(Duration.ofMillis(TIMEOUT))
					.maximumNumberOfCallAttempts(attempts)
					.delayBetweenRetries(Duration.ZERO)))
			.getSettings(OpKind.READ, OpShape.POINT, Mode.AP);
	}

	/**
	 * Command that sends an 8-byte request and reads an 8-byte response.
	 */
	private final class TestCommand extends SyncExecutor {
		private final boolean write;

		TestCommand(boolean write, int attempts) {
			super(TlsRejectedConnectionTest.this.cluster, new Command(TlsRejectedConnectionTest.this.cluster, NAMESPACE,
				null, null, null, false, settings(attempts)));
			this.write = write;
		}

		@Override
		protected boolean isWrite() {
			return write;
		}

		@Override
		protected Node getNode() {
			return node;
		}

		@Override
		protected LatencyType getLatencyType() {
			return LatencyType.NONE;
		}

		@Override
		protected CommandBuffer getCommandBuffer() {
			return request();
		}

		@Override
		protected void parseResult(Node node, Connection conn, byte[] buffer) throws IOException {
			conn.readFully(new byte[8], 8);
		}

		@Override
		protected boolean prepareRetry(boolean timeout) {
			return true;
		}
	}

	/**
	 * CommandBuffer has no way to set an arbitrary request, so its fields are set directly.
	 */
	private static CommandBuffer request() {
		try {
			CommandBuffer cb = new CommandBuffer();
			Field buffer = CommandBuffer.class.getDeclaredField("dataBuffer");
			buffer.setAccessible(true);
			buffer.set(cb, new byte[8]);
			Field offset = CommandBuffer.class.getDeclaredField("dataOffset");
			offset.setAccessible(true);
			offset.setInt(cb, 8);
			return cb;
		}
		catch (ReflectiveOperationException e) {
			throw new RuntimeException(e);
		}
	}

	/**
	 * Client context whose key and only trusted certificate are the self-signed certificate for
	 * TLS_NAME. The peer presents the same certificate.
	 */
	private static SSLContext tlsContext() throws Exception {
		char[] password = "password".toCharArray();
		KeyManagerFactory keys = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
		keys.init(keyStore, password);
		TrustManagerFactory trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
		trust.init(keyStore);

		SSLContext context = SSLContext.getInstance("TLS");
		context.init(keys.getKeyManagers(), trust.getTrustManagers(), null);
		return context;
	}

	/**
	 * Key store with a new self-signed certificate for TLS_NAME.
	 */
	private static KeyStore keyStore() throws Exception {
		File keytool = new File(System.getProperty("java.home"), "bin/keytool");
		assumeTrue(keytool.canExecute(), "No keytool in " + keytool.getParent());

		Path dir = Files.createTempDirectory("tls-rejected");
		File store = dir.resolve("node.p12").toFile();

		try {
			Process process = new ProcessBuilder(keytool.getPath(), "-genkeypair", "-alias", "node", "-keyalg", "EC",
				"-dname", "CN=" + TLS_NAME, "-ext", "SAN=dns:" + TLS_NAME, "-validity", "2", "-storetype", "PKCS12",
				"-keystore", store.getPath(), "-storepass", "password", "-keypass", "password")
				.redirectErrorStream(true).start();
			String output = new String(process.getInputStream().readAllBytes());
			assertEquals(0, process.waitFor(), output);

			KeyStore keyStore = KeyStore.getInstance("PKCS12");

			try (InputStream in = Files.newInputStream(store.toPath())) {
				keyStore.load(in, "password".toCharArray());
			}
			return keyStore;
		}
		finally {
			store.delete();
			dir.toFile().delete();
		}
	}

	/**
	 * TLS server that requires a client certificate and answers each 8-byte request with an 8-byte
	 * response. While reject is set, or for the next rejectNext connections, it rejects the client
	 * certificate. It also listens for plain connections that are never served.
	 */
	private static final class Peer implements AutoCloseable {
		final AtomicInteger accepted = new AtomicInteger();
		final AtomicInteger requests = new AtomicInteger();
		final AtomicInteger rejectNext = new AtomicInteger();
		volatile boolean reject;
		volatile boolean closeAfterRequest;
		private final SSLServerSocket server;
		private final java.net.ServerSocket plain;
		private final List<Socket> sockets = new CopyOnWriteArrayList<>();

		Peer(String protocol) throws Exception {
			KeyManagerFactory keys = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
			keys.init(keyStore, "password".toCharArray());

			TrustManager trust = new X509TrustManager() {
				@Override
				public void checkClientTrusted(X509Certificate[] chain, String authType) throws CertificateException {
					if (reject || rejectNext.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
						// Over TLS 1.3 the client has finished its side of the handshake by now. The
						// delay lets it send the write before the alert arrives, so the alert is
						// always on the read after the write.
						try {
							Thread.sleep(REJECT_DELAY);
						}
						catch (InterruptedException ie) {
							Thread.currentThread().interrupt();
						}
						throw new CertificateException("client certificate rejected");
					}
				}

				@Override
				public void checkServerTrusted(X509Certificate[] chain, String authType) throws CertificateException {
					throw new CertificateException("not a client");
				}

				@Override
				public X509Certificate[] getAcceptedIssuers() {
					return new X509Certificate[0];
				}
			};

			SSLContext serverContext = SSLContext.getInstance("TLS");
			serverContext.init(keys.getKeyManagers(), new TrustManager[] {trust}, null);
			server = (SSLServerSocket)serverContext.getServerSocketFactory().createServerSocket(0, 16,
				InetAddress.getLoopbackAddress());
			server.setEnabledProtocols(new String[] {protocol});
			server.setNeedClientAuth(true);
			plain = new java.net.ServerSocket(0, 16, InetAddress.getLoopbackAddress());
			start(this::accept);
		}

		int port() {
			return server.getLocalPort();
		}

		int plainPort() {
			return plain.getLocalPort();
		}

		private void accept() {
			try {
				while (true) {
					Socket socket = server.accept();
					accepted.incrementAndGet();
					sockets.add(socket);
					start(() -> serve(socket));
				}
			}
			catch (IOException ioe) {
			}
		}

		private void serve(Socket socket) {
			try {
				DataInputStream in = new DataInputStream(socket.getInputStream());
				OutputStream out = socket.getOutputStream();
				byte[] request = new byte[8];

				while (true) {
					in.readFully(request);
					requests.incrementAndGet();

					if (closeAfterRequest) {
						socket.close();
						return;
					}
					out.write(new byte[8]);
					out.flush();
				}
			}
			catch (IOException ioe) {
			}
		}

		private static void start(Runnable runnable) {
			Thread thread = new Thread(runnable, "tls-rejected-peer");
			thread.setDaemon(true);
			thread.start();
		}

		@Override
		public void close() throws IOException {
			server.close();
			plain.close();

			for (Socket socket : sockets) {
				socket.close();
			}
		}
	}
}
