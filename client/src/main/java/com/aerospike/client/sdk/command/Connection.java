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

import java.io.Closeable;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.security.cert.X509Certificate;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import javax.naming.directory.Attribute;
import javax.naming.ldap.LdapName;
import javax.naming.ldap.Rdn;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import javax.security.auth.x500.X500Principal;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.aerospike.client.sdk.AerospikeException;
import com.aerospike.client.sdk.Cluster;
import com.aerospike.client.sdk.Loggers;
import com.aerospike.client.sdk.Node;
import com.aerospike.client.sdk.TlsBuilder;
import com.aerospike.client.sdk.util.Util;

/**
 * Socket connection wrapper.
 */
public final class Connection implements Closeable {
    private static final Logger log = LoggerFactory.getLogger(Loggers.CONNECTION);

    private final Socket socket;
    private final InputStream in;
    private final OutputStream out;
    private final Pool pool;
    private volatile long lastUsed;
    private boolean received;

    /**
     * Connection constructor for connections without an assigned node.
     */
    public Connection(InetSocketAddress address, int timeoutMillis, Cluster cluster)
        throws AerospikeException.Connection {
        this(address, timeoutMillis, cluster, null, null);
    }

    /**
     * Connection constructor for connections with an assigned node.
     */
    public Connection(InetSocketAddress address, int timeoutMillis, Node node, Pool pool)
        throws AerospikeException.Connection {
        this(address, timeoutMillis, null, node, pool);
    }

    private Connection(
        InetSocketAddress address, int timeoutMillis, Cluster cluster, Node node, Pool pool
    ) throws AerospikeException.Connection {
        this.pool = pool;

        try {
            socket = new Socket();

            try {
                socket.setTcpNoDelay(true);

                if (timeoutMillis > 0) {
                    socket.setSoTimeout(timeoutMillis);
                }
                else {
                    // Do not wait indefinitely on connection if no timeout is specified.
                    // Retry functionality will attempt to reconnect later.
                    timeoutMillis = 2000;
                }
                socket.connect(address, timeoutMillis);
                in = socket.getInputStream();
                out = socket.getOutputStream();
                lastUsed = System.nanoTime();
            }
            catch (Throwable e) {
                // socket.close() will close input/output streams according to doc.
                socket.close();

                if (node != null) {
                    node.incrErrorRate();
                }
                throw e;
            }
        }
        catch (AerospikeException ae) {
            incrementError(cluster, node, false);
            throw ae;
        }
        catch (Throwable e) {
            incrementError(cluster, node, false);
            throw new AerospikeException.Connection(e);
        }
    }

    /**
     * TLS Connection constructor for connections without an assigned node.
     */
    public Connection(
        TlsBuilder tls, String tlsName, InetSocketAddress address, int timeoutMillis,
        Cluster cluster
    ) throws AerospikeException.Connection {
        this(tls, tlsName, address, timeoutMillis, cluster, null, null);
    }

    /**
     * TLS Connection constructor for connections with an assigned node.
     */
    public Connection(
        TlsBuilder tls, String tlsName, InetSocketAddress address, int timeoutMillis,
        Node node, Pool pool
    ) throws AerospikeException.Connection {
        this(tls, tlsName, address, timeoutMillis, null, node, pool);
    }

    private Connection(
        TlsBuilder tls, String tlsName, InetSocketAddress address, int timeoutMillis,
        Cluster cluster, Node node, Pool pool
    ) throws AerospikeException.Connection {
        this.pool = pool;

        boolean inHandshake = false;

        try {
            SSLContext context = tls.getCustomSslContext();
            SSLSocketFactory sslsocketfactory = (context != null) ?
                context.getSocketFactory() : (SSLSocketFactory)SSLSocketFactory.getDefault();
            SSLSocket sslSocket = (SSLSocket)sslsocketfactory.createSocket();
            socket = sslSocket;

            try {
                socket.setTcpNoDelay(true);

                if (timeoutMillis > 0) {
                    socket.setSoTimeout(timeoutMillis);
                }
                else {
                    // Do not wait indefinitely on connection if no timeout is specified.
                    // Retry functionality will attempt to reconnect later.
                    timeoutMillis = 2000;
                }

                /*
                if (log.isTraceEnabled()) {
                    String[] protocols = sslSocket.getSupportedProtocols();
                    for (String protocol : protocols) {
                        log.trace("Protocol: " + protocol);
                    }

                    String[] ciphers = sslSocket.getSupportedCipherSuites();
                    for (String cipher : ciphers) {
                        log.trace("Cipher: " + cipher);
                    }
                }
                */

                if (tls.getProtocols() != null) {
                    sslSocket.setEnabledProtocols(tls.getProtocols());
                }

                if (tls.getCiphers() != null) {
                    sslSocket.setEnabledCipherSuites(tls.getCiphers());
                }

                sslSocket.setUseClientMode(true);
                sslSocket.connect(address, timeoutMillis);

                inHandshake = true;
                sslSocket.startHandshake();

                X509Certificate cert = (X509Certificate)sslSocket.getSession()
                    .getPeerCertificates()[0];

                validateServerCertificate(tls, tlsName, cert);
                inHandshake = false;

                in = socket.getInputStream();
                out = socket.getOutputStream();
                lastUsed = System.nanoTime();
            }
            catch (Throwable e) {
                // socket.close() will close input/output streams according to doc.
                socket.close();

                if (node != null) {
                    node.incrErrorRate();
                }
                throw e;
            }
        }
        catch (AerospikeException ae) {
            incrementError(cluster, node, inHandshake);
            throw ae;
        }
        catch (Throwable e) {
            incrementError(cluster, node, inHandshake);
            throw new AerospikeException.Connection(e);
        }
    }

    private static void incrementError(Cluster cluster, Node node, boolean inHandshake) {
        if (node != null) {
            node.addConnOpenFailure();

            if (inHandshake) {
                node.addTlsHandshakeFailures();
            }
        }
        else if (cluster != null) {
            cluster.addConnOpenFailure();

            if (inHandshake) {
                cluster.addTlsHandshakeFailures();
            }
        }
    }

    public static void validateServerCertificate(
        TlsBuilder tls, String tlsName, X509Certificate cert
    ) throws Exception {
        if (tlsName == null) {
            // Do not throw AerospikeException.Connection because that exception will be retried.
            // We don't want to retry on TLS errors. Throw standard AerospikeException instead.
            throw new AerospikeException("Invalid TLS name: null");
        }

        // Exclude certificate serial numbers.
        if (tls.getRevokeCertificates() != null) {
            BigInteger serialNumber = cert.getSerialNumber();

            for (BigInteger sn : tls.getRevokeCertificates()) {
                if (sn.equals(serialNumber)) {
                    throw new AerospikeException("Invalid certificate serial number: " + sn);
                }
            }
        }

        // Search for subject certificate name.
        String subject = cert.getSubjectX500Principal().getName(X500Principal.RFC2253);
        LdapName ldapName = new LdapName(subject);

        for (Rdn rdn : ldapName.getRdns()) {
            Attribute cn = rdn.toAttributes().get("CN");

            if (cn != null) {
                String certName = (String)cn.get();

                /*
                if (log.isDebugEnabled()) {
                    log.debug("Cert name: " + certName);
                }
                */

                if (certName.equals(tlsName)) {
                    return;
                }
            }
        }

        // Search for subject alternative names.
        Collection<List<?>> allNames = cert.getSubjectAlternativeNames();

        if (allNames != null) {
            for (List<?> list : allNames) {
                int type = (Integer)list.get(0);

                /*
                if (log.isDebugEnabled()) {
                    log.debug("SAN " + type + ": " + list.get(1));
                }
                */

                if (type == 2 && list.get(1).equals(tlsName)) {
                    return;
                }
            }
        }

        throw new AerospikeException("Invalid TLS name: " + tlsName);
    }

    public void write(byte[] buffer, int length) throws IOException {
        // Never write more than 8 KB at a time.  Apparently, the jni socket write does an extra
        // malloc and free if buffer size > 8 KB.
        final int max = length;
        int pos = 0;
        int len;

        while (pos < max) {
            len = max - pos;

            if (len > 8192) {
                len = 8192;
            }

            out.write(buffer, pos, len);
            pos += len;
        }
    }

    public void readFully(byte[] buffer, int length) throws IOException {
        int pos = 0;

        while (pos < length) {
            int count = in.read(buffer, pos, length - pos);

            if (count < 0) {
                throw new EOFException();
            }

            received = true;
            pos += count;
        }
    }

    public void readFully(byte[] buffer, int length, byte state) throws IOException {
        int offset = 0;
        int count = 0;

        while (offset < length) {
            try {
                count = in.read(buffer, offset, length - offset);
            }
            catch (SocketTimeoutException ste) {
                throw new ReadTimeout(buffer, offset, length, state);
            }

            if (count < 0) {
                throw new EOFException();
            }
            received = true;
            offset += count;
        }
    }

    public int read(byte[] buffer, int pos, int length) throws IOException {
        int count = in.read(buffer, pos, length);

        if (count > 0) {
            received = true;
        }
        return count;
    }

    /**
     * Return true when the server rejected this TLS connection before reading any command sent on
     * it: the read failed on a fatal TLS alert, received from the server, that rejects the client
     * certificate or the handshake, and no byte of a response has been received on this connection.
     * <p>
     * Over TLS 1.3 the client completes its side of the handshake before the server verifies the
     * client certificate, so the server's rejection arrives as an alert on the connection's first
     * read. The server verifies the certificate before it reads application data, so a command
     * sent on a rejected connection is never processed.
     * <p>
     * TLS errors the client detects itself, such as a bad record MAC, are not a rejection: the
     * server may have processed the command.
     */
    public boolean isRejectedBeforeResponse(IOException e) {
        if (received || ! (socket instanceof SSLSocket)) {
            return false;
        }

        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof SSLException && isRejectionAlert(t.getMessage())) {
                return true;
            }
        }
        return false;
    }

    /**
     * The JDK's message for a fatal alert received from the peer. JDK 11 and later prefix it with
     * the alert name in parentheses.
     */
    private static final Pattern RECEIVED_ALERT = Pattern.compile("Received fatal alert: ([a-z_]+)");

    /**
     * TLS alerts a server sends when it rejects the client certificate or the handshake.
     */
    private static final Set<String> REJECTION_ALERTS = Set.of(
        "handshake_failure", "bad_certificate", "unsupported_certificate", "certificate_revoked",
        "certificate_expired", "certificate_unknown", "unknown_ca", "access_denied",
        "certificate_required"
    );

    private static boolean isRejectionAlert(String message) {
        if (message == null) {
            return false;
        }

        Matcher matcher = RECEIVED_ALERT.matcher(message);
        return matcher.find() && REJECTION_ALERTS.contains(matcher.group(1));
    }

    public Pool getPool() {
        return pool;
    }

    /**
     * Is socket closed from client perspective only.
     */
    public boolean isClosed() {
        return lastUsed == 0;
    }

    public void setTimeout(int timeout) throws SocketException {
        socket.setSoTimeout(timeout);
    }

    public InputStream getInputStream() {
        return in;
    }

    public long getLastUsed() {
        return lastUsed;
    }

    public void updateLastUsed() {
        lastUsed = System.nanoTime();
    }

    /**
     * Close socket and associated streams.
     */
    public void close() {
        lastUsed = 0;

        try {
            in.close();
            out.close();
            socket.close();
        }
        catch (Throwable e) {
            if (log.isErrorEnabled()) {
                log.error("Error closing socket: " + Util.getErrorMessage(e));
            }
        }
    }

    public static final class ReadTimeout extends RuntimeException {
        private static final long serialVersionUID = 1L;

        public final byte[] buffer;
        public final int offset;
        public final int length;
        public final byte state;

        public ReadTimeout(byte[] buffer, int offset, int length, byte state)  {
            super("timeout");
            this.buffer = buffer;
            this.offset = offset;
            this.length = length;
            this.state = state;
        }
    }
}
