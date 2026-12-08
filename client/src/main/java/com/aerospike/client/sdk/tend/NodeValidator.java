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

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.SocketChannel;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.aerospike.client.sdk.AerospikeException;
import com.aerospike.client.sdk.Cluster;
import com.aerospike.client.sdk.ClusterDefinition;
import com.aerospike.client.sdk.Host;
import com.aerospike.client.sdk.Loggers;
import com.aerospike.client.sdk.Node;
import com.aerospike.client.sdk.TlsBuilder;
import com.aerospike.client.sdk.command.AdminCommand;
import com.aerospike.client.sdk.command.AdminCommand.LoginCommand;
import com.aerospike.client.sdk.discovery.TranslationMissMode;
import com.aerospike.client.sdk.command.Buffer;
import com.aerospike.client.sdk.command.Connection;
import com.aerospike.client.sdk.command.Info;
import com.aerospike.client.sdk.util.Crypto;
import com.aerospike.client.sdk.util.Util;
import com.aerospike.client.sdk.util.Version;

public final class NodeValidator {
    private static final Logger log = LoggerFactory.getLogger(Loggers.TEND);
    private static final int STAGGER_DELAY = 250;
    private static final int MIN_STAGGER_DELAY = 100;

    public Node fallback;
    public String name;
    public String hostname;
    public Host primaryHost;
    public InetSocketAddress primaryAddress;
    public Connection primaryConn;
    public byte[] sessionToken;
    public long sessionExpiration;
    public int features;
    public Version version;

    /**
     * Return first valid node referenced by seed host aliases. In most cases, aliases
     * reference a single node.  If round robin DNS configuration is used, the seed host
     * may have several addresses that reference different nodes in the cluster.
     */
    public Node seedNode(Cluster cluster, Host host, Peers peers) throws Throwable {
        name = null;
        hostname = null;
        primaryHost = null;
        primaryAddress = null;
        primaryConn = null;
        sessionToken = null;
        sessionExpiration = 0;
        features = 0;

        InetAddress[] addresses = getAddresses(host);
        ClusterDefinition def = cluster.getClusterDefinition();
        List<InetAddress> remaining = new ArrayList<InetAddress>(Arrays.asList(addresses));
        int timeout = connectTimeout(cluster.getClusterDefinition());
        int delay = seedDelay(def.getTendTimeout(), addresses.length);
        Throwable exception = null;

        while (! remaining.isEmpty()) {
            Attempt attempt = null;
            InetAddress address;

            if (addresses.length > 1) {
                attempt = connectFirst(def, host, remaining, timeout, delay, 0);

                if (attempt == null) {
                    break;
                }
                address = attempt.address;
            }
            else {
                address = remaining.remove(0);
            }

            try {
                if (attempt != null) {
                    validateChannel(cluster, attempt.channel, address, host.tlsName, host.port, true, 0);
                }
                else {
                    validateAddress(cluster, address, host.tlsName, host.port, true, 0);
                }
                setHostname(host, address);

                Node node = new Node(cluster, this);

                if (validatePeers(def, peers, node)) {
                    return node;
                }
            }
            catch (Throwable e) {
                // Log exception and continue to next alias.
                if (log.isDebugEnabled()) {
                    log.atDebug()
                        .addKeyValue(Cluster.CONTEXT, cluster.getClusterDefinition().getClusterName())
                        .log("Address " + address + ' ' + host.port + " failed: " +
                            Util.getErrorMessage(e));
                }

                if (exception == null) {
                    exception = e;
                }
            }
        }

        // Fallback signifies node exists, but is suspect.
        // Return null so other seeds can be tried.
        if (fallback != null) {
            return null;
        }

        if (exception != null) {
            throw exception;
        }
        throw noConnection(host, addresses.length, timeout);
    }

    private boolean validatePeers(ClusterDefinition def, Peers peers, Node node) {
        if (peers == null) {
            return true;
        }

        try {
            peers.refreshCount = 0;
            node.refreshPeers(peers);
        }
        catch (Throwable e) {
            node.close();
            throw e;
        }

        if (node.getPeersCount() == 0) {
            // Node is suspect because multiple seeds are used and node does not have any peers.
            if (fallback == null) {
                fallback = node;
            }
            else {
                node.close();
            }
            return false;
        }

        // Node is valid. Drop fallback if it exists.
        if (fallback != null) {
            if (log.isInfoEnabled()) {
                log.atInfo()
                    .addKeyValue(Cluster.CONTEXT, def.getClusterName())
                    .log("Skip orphan node: " + fallback);
            }
            fallback.close();
            fallback = null;
        }
        return true;
    }

    /**
     * Verify that a host alias references a valid node.
     */
    public void validateNode(Cluster cluster, Host host) throws Throwable {
        InetAddress[] addresses = getAddresses(host);

        if (addresses.length > 1) {
            validateAny(cluster, host, addresses);
            return;
        }

        Throwable exception = null;

        for (InetAddress address : addresses) {
            try {
                validateAddress(cluster, address, host.tlsName, host.port, false, 0);
                setHostname(host, address);
                cluster.setValidAddress(host, address);
                return;
            }
            catch (Throwable e) {
                // Log exception and continue to next alias.
                if (log.isDebugEnabled()) {
                    log.atDebug()
                        .addKeyValue(Cluster.CONTEXT, cluster.getClusterDefinition().getClusterName())
                        .log("Address " + address + ' ' + host.port + " failed: " +
                            Util.getErrorMessage(e));
                }

                if (exception == null) {
                    exception = e;
                }
            }
        }
        // Exception can't be null here because getAddresses() will throw exception
        // if aliases length is zero.
        throw exception;
    }

    /**
     * Validate the first address of a host with several addresses whose connect completes, on the
     * connection that completed. Connects are started one at a time, the last validated address first,
     * then in DNS order. When the address fails validation, the remaining addresses are tried the same
     * way. All connects and validations end by the tend interval, so one host cannot hold the tend for
     * longer than that.
     */
    private void validateAny(Cluster cluster, Host host, InetAddress[] addresses) throws Throwable {
        InetAddress preferred = cluster.getValidAddress(host);
        List<InetAddress> remaining = new ArrayList<InetAddress>(addresses.length);

        if (preferred != null) {
            for (InetAddress address : addresses) {
                if (address.equals(preferred)) {
                    remaining.add(address);
                    break;
                }
            }
        }

        for (InetAddress address : addresses) {
            if (! address.equals(preferred)) {
                remaining.add(address);
            }
        }

        ClusterDefinition def = cluster.getClusterDefinition();
        int timeout = connectTimeout(def);
        int delay = peerDelay(def.getTendTimeout(), def.getTendInterval(), addresses.length);
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(def.getTendInterval());
        Throwable exception = null;

        while (true) {
            Attempt attempt = connectFirst(def, host, remaining, timeout, delay, deadline);

            if (attempt == null) {
                break;
            }

            InetAddress address = attempt.address;

            try {
                validateChannel(cluster, attempt.channel, address, host.tlsName, host.port, false, deadline);
                setHostname(host, address);
                cluster.setValidAddress(host, address);
                return;
            }
            catch (Throwable e) {
                if (log.isDebugEnabled()) {
                    log.atDebug()
                        .addKeyValue(Cluster.CONTEXT, def.getClusterName())
                        .log("Address " + address + ' ' + host.port + " failed: " + Util.getErrorMessage(e));
                }

                if (exception == null) {
                    exception = e;
                }
            }
        }

        if (exception != null) {
            throw exception;
        }
        throw new AerospikeException.Connection("No connection to " + host + " completed for " + addresses.length +
            " addresses with connect timeout " + timeout + "ms within tend interval " + def.getTendInterval() + "ms");
    }

    private static int connectTimeout(ClusterDefinition def) {
        return (def.getTendTimeout() > 0) ? def.getTendTimeout() : def.getTendInterval();
    }

    /**
     * Delay in milliseconds between the connect starts of a seed host with the given number of addresses.
     */
    static int seedDelay(int connectTimeout, int count) {
        return (connectTimeout > 0) ? Math.max(MIN_STAGGER_DELAY, connectTimeout / count) : STAGGER_DELAY;
    }

    /**
     * Delay in milliseconds between the connect starts of a peer host with the given number of addresses.
     */
    static int peerDelay(int connectTimeout, int tendInterval, int count) {
        int budget = (connectTimeout > 0) ? Math.min(connectTimeout, tendInterval) : tendInterval;
        return Math.min(STAGGER_DELAY, Math.max(MIN_STAGGER_DELAY, budget / count));
    }

    private static AerospikeException.Connection noConnection(Host host, int count, int timeout) {
        return new AerospikeException.Connection("No connection to " + host + " completed for " + count +
            " addresses with connect timeout " + timeout + "ms");
    }

    /**
     * Return the first connect that completes, with its channel in blocking mode, or null when every
     * connect fails or times out. Connects are started one at a time in list order, the next one when
     * the delay passes or at once when an earlier connect fails. Each connect has the full timeout, cut
     * short by the deadline when one is given (0 means none). The other connects are closed. The
     * returned address and the addresses whose connect failed are removed from the list.
     */
    private static Attempt connectFirst(
        ClusterDefinition def, Host host, List<InetAddress> addresses, int timeout, int delayMillis,
        long deadline
    ) throws IOException {
        long delay = TimeUnit.MILLISECONDS.toNanos(delayMillis);
        long limit = TimeUnit.MILLISECONDS.toNanos(timeout);
        Attempt connected = null;
        int next = 0;

        try (Selector selector = Selector.open()) {
            try {
                long start = System.nanoTime();

                while (connected == null) {
                    long now = System.nanoTime();
                    long expire = 0;
                    boolean pending = false;

                    for (SelectionKey key : selector.keys()) {
                        if (! key.isValid()) {
                            continue;
                        }

                        Attempt attempt = (Attempt)key.attachment();

                        if (now - attempt.expire >= 0) {
                            if (log.isDebugEnabled()) {
                                log.atDebug()
                                    .addKeyValue(Cluster.CONTEXT, def.getClusterName())
                                    .log("Address " + attempt.address + ' ' + host.port + " failed: connect timed out");
                            }
                            key.channel().close();
                            addresses.remove(attempt.address);
                            next--;
                            start = now;
                        }
                        else if (! pending || attempt.expire - expire < 0) {
                            expire = attempt.expire;
                            pending = true;
                        }
                    }

                    boolean open = deadline == 0 || now - deadline < 0;

                    if (open && next < addresses.size() && now - start >= 0) {
                        InetAddress address = addresses.get(next);
                        long end = now + limit;

                        if (deadline != 0 && end - deadline > 0) {
                            end = deadline;
                        }
                        Attempt attempt = startConnect(def, selector, address, host.port, end);

                        if (attempt == null) {
                            addresses.remove(next);
                        }
                        else if (attempt.channel.isConnected()) {
                            connected = attempt;
                            break;
                        }
                        else {
                            next++;
                            start = now + delay;
                        }
                        continue;
                    }

                    boolean more = open && next < addresses.size() && (deadline == 0 || start - deadline < 0);

                    if (! pending && ! more) {
                        break;
                    }

                    long wake = (more && (! pending || start - expire < 0)) ? start : expire;
                    selector.select(Math.max(1, TimeUnit.NANOSECONDS.toMillis(wake - now + 999999)));

                    for (SelectionKey key : selector.selectedKeys()) {
                        Attempt attempt = (Attempt)key.attachment();

                        try {
                            if (! attempt.channel.finishConnect()) {
                                continue;
                            }

                            if (connected == null) {
                                connected = attempt;
                                continue;
                            }
                        }
                        catch (IOException e) {
                            if (log.isDebugEnabled()) {
                                log.atDebug()
                                    .addKeyValue(Cluster.CONTEXT, def.getClusterName())
                                    .log("Address " + attempt.address + ' ' + host.port + " failed: " +
                                        Util.getErrorMessage(e));
                            }
                            addresses.remove(attempt.address);
                            next--;
                            start = System.nanoTime();
                        }
                        attempt.channel.close();
                    }
                    selector.selectedKeys().clear();
                }
            }
            catch (Throwable e) {
                if (connected != null) {
                    connected.channel.close();
                }
                throw e;
            }
            finally {
                for (SelectionKey key : selector.keys()) {
                    if (key.isValid() && (connected == null || key.channel() != connected.channel)) {
                        key.channel().close();
                    }
                }
            }
        }

        if (connected != null) {
            addresses.remove(connected.address);

            try {
                connected.channel.configureBlocking(true);
            }
            catch (Throwable e) {
                connected.channel.close();
                throw e;
            }
        }
        return connected;
    }

    private static Attempt startConnect(
        ClusterDefinition def, Selector selector, InetAddress address, int port, long expire
    ) throws IOException {
        SocketChannel channel = SocketChannel.open();

        try {
            channel.configureBlocking(false);
            Attempt attempt = new Attempt(address, channel, expire);

            if (! channel.connect(new InetSocketAddress(address, port))) {
                channel.register(selector, SelectionKey.OP_CONNECT, attempt);
            }
            return attempt;
        }
        catch (IOException e) {
            channel.close();

            if (log.isDebugEnabled()) {
                log.atDebug()
                    .addKeyValue(Cluster.CONTEXT, def.getClusterName())
                    .log("Address " + address + ' ' + port + " failed: " + Util.getErrorMessage(e));
            }
            return null;
        }
    }

    /**
     * Verify that one address of a host references a valid node. The connect, login and info
     * requests end within the timeout.
     */
    public void validateAlias(Cluster cluster, Host host, InetAddress address, int timeout) throws Exception {
        validateAddress(cluster, address, host.tlsName, host.port, false, timeout);
        setHostname(host, address);
    }

    private void setHostname(Host host, InetAddress address) {
        hostname = (isHostname(host.name) && address.equals(primaryAddress.getAddress())) ? host.name : null;
    }

    private static boolean isHostname(String name) {
        if (name.indexOf(':') >= 0) {
            return false;
        }

        for (int i = 0; i < name.length(); i++) {
            char c = name.charAt(i);

            if (c != '.' && ! Character.isDigit(c)) {
                return true;
            }
        }
        return false;
    }

    private static InetAddress[] getAddresses(Host host) {
        InetAddress[] addresses;

        try {
            addresses = InetAddress.getAllByName(host.name);
        }
        catch (UnknownHostException uhe) {
            throw new AerospikeException.Connection("Invalid host: " + host);
        }

        if (addresses.length == 0) {
            throw new AerospikeException.Connection("Failed to find addresses for " + host);
        }
        return addresses;
    }

    private void validateAddress(
        Cluster cluster, InetAddress address, String tlsName, int port, boolean detectLoadBalancer,
        int timeout
    ) throws Exception {
        ClusterDefinition def = cluster.getClusterDefinition();
        TlsBuilder tls = def.getTlsBuilder();
        long deadline;

        if (timeout > 0) {
            deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeout);
        }
        else {
            deadline = 0;
            timeout = def.getTendTimeout();
        }

        InetSocketAddress socketAddress = new InetSocketAddress(address, port);

        Connection conn = (tls != null) ?
            new Connection(tls, tlsName, socketAddress, timeout, cluster) :
            new Connection(socketAddress, timeout, cluster);

        validateConnection(cluster, conn, socketAddress, tlsName, detectLoadBalancer, deadline);
    }

    /**
     * Validate on a channel whose connect has completed. TLS, login and info end by the deadline when
     * one is given (0 means none).
     */
    private void validateChannel(
        Cluster cluster, SocketChannel channel, InetAddress address, String tlsName, int port,
        boolean detectLoadBalancer, long deadline
    ) throws Exception {
        ClusterDefinition def = cluster.getClusterDefinition();
        TlsBuilder tls = def.getTlsBuilder();
        Connection conn;

        try {
            int timeout = def.getTendTimeout();

            if (deadline != 0) {
                int remaining = timeout(def, deadline);

                if (timeout <= 0 || remaining < timeout) {
                    timeout = remaining;
                }
            }

            // The timeout bounds each TLS handshake read, not the whole handshake, so a server that
            // trickles handshake records can run past the deadline (a strict bound needs SSLEngine).
            conn = (tls != null) ?
                new Connection(tls, tlsName, channel, timeout, cluster) :
                new Connection(channel, timeout, cluster);
        }
        catch (Throwable e) {
            channel.close();
            throw e;
        }

        validateConnection(cluster, conn, new InetSocketAddress(address, port), tlsName, detectLoadBalancer, deadline);
    }

    private void validateConnection(
        Cluster cluster, Connection conn, InetSocketAddress socketAddress, String tlsName,
        boolean detectLoadBalancer, long deadline
    ) throws Exception {
        ClusterDefinition def = cluster.getClusterDefinition();
        TlsBuilder tls = def.getTlsBuilder();
        InetAddress address = socketAddress.getAddress();
        int port = socketAddress.getPort();
        boolean strictSeed = detectLoadBalancer && def.getTranslationOnMiss() == TranslationMissMode.STRICT;

        try {
            conn.setDeadline(deadline);

            if (def.isAuthEnabled()) {
                // Login
                LoginCommand admin = new LoginCommand(cluster, null, conn);
                sessionToken = admin.sessionToken;
                sessionExpiration = admin.sessionExpiration;

                if (def.getTlsBuilder() != null && def.getTlsBuilder().isForLoginOnly()) {
                    // Switch to using non-TLS socket.
                    SwitchClear sc = new SwitchClear(cluster, conn, tlsName, sessionToken, deadline);
                    conn.close();
                    address = sc.clearAddress;
                    socketAddress = sc.clearSocketAddress;
                    conn = sc.clearConn;

                    // Disable load balancer detection since non-TLS address has already
                    // been retrieved and translated via service info command.
                    detectLoadBalancer = false;
                    strictSeed = false;
                }
            }

            List<String> commands = new ArrayList<String>(5);
            commands.add("node");
            commands.add("partition-generation");
            commands.add("build");
            commands.add("cluster-name");

            String addressCommand = null;

            if (detectLoadBalancer && address.isLoopbackAddress()) {
                // Disable load balancer detection for localhost.
                detectLoadBalancer = false;
            }

            if (detectLoadBalancer || def.isUseServicesAlternate() || strictSeed) {
                // Seed may be load balancer with changing address. Determine real address.
                // The alternate address list must also contain the node itself.
                // A strict seed must also have a translation for its own address.
                addressCommand = (tls != null)?
                    def.isUseServicesAlternate() ? "service-tls-alt" : "service-tls-std" :
                    def.isUseServicesAlternate() ? "service-clear-alt" : "service-clear-std";

                commands.add(addressCommand);
            }

            // Issue commands.
            HashMap<String,String> map = Info.request(conn, commands);

            // Node returned results.
            this.primaryHost = new Host(address.getHostAddress(), tlsName, port);
            this.primaryAddress = socketAddress;
            this.primaryConn = conn;

            validateNode(map);
            validatePartitionGeneration(map);
            validateServerBuildVersion(map);

            boolean sendUserAgent = version.isGreaterOrEqual(Version.SERVER_VERSION_8_1);
            if (sendUserAgent) {
                Info.request(conn, "user-agent-set:value=" + getB64userAgent(def));
            }

            processClusterName(def, map);

            if (def.isUseServicesAlternate()) {
                validateAlternateAddress(map, addressCommand);
            }

            if (detectLoadBalancer) {
                setAddress(cluster, map, addressCommand, tlsName);
            }
            else if (strictSeed) {
                String result = map.get(addressCommand);

                if (result != null && result.length() > 0) {
                    translateHosts(cluster, this.name, tlsName, Host.parseServiceHosts(result));
                }
            }

            if (deadline != 0) {
                conn.setDeadline(0);
                conn.setTimeout(def.getTendTimeout());
            }
        }
        catch (Throwable e) {
            conn.close();
            throw e;
        }
    }

    private String getB64userAgent(ClusterDefinition def) {
        String appIdValue;

        if (def.getAppId() != null) {
            appIdValue = def.getAppId();
        }
        else {
            byte[] userBytes = def.getUserName();

            if (userBytes != null && userBytes.length > 0) {
                appIdValue = Buffer.utf8ToString(userBytes, 0, userBytes.length);
            }
            else {
                appIdValue = "not-set";
            }
        }

        String userAgent = "1,java-sdk-" + def.getClientVersion() + "," + appIdValue;

        return Crypto.encodeBase64(userAgent.getBytes());
    }

    private void validateNode(HashMap<String,String> map) {
        this.name = map.get("node");

        if (this.name == null) {
            throw new AerospikeException.InvalidNode("Node name is null");
        }
    }

    private void validatePartitionGeneration(HashMap<String,String> map) {
        String genString = map.get("partition-generation");
        int gen;

        try {
            gen = Integer.parseInt(genString);
        }
        catch (Throwable e) {
            throw new AerospikeException.InvalidNode("Node " + this.name + ' ' + this.primaryHost +
                " returned invalid partition-generation: " + genString);
        }

        if (gen == -1) {
            throw new AerospikeException.InvalidNode("Node " + this.name + ' ' + this.primaryHost +
                " is not yet fully initialized");
        }
    }

    private void validateServerBuildVersion(HashMap<String,String> map) {
        String build = map.get("build");
        version = Version.convertStringToVersion(build, name, primaryAddress);

        if (version.isLessThan(Version.MIN_SERVER_VERSION)) {
            throw new AerospikeException.InvalidNode("Node " + this.name + ' ' + this.primaryHost +
                " version " + version + " must be >= " + Version.MIN_SERVER_VERSION);
        }
    }

    private void processClusterName(ClusterDefinition def, HashMap<String,String> map) {
        String name = map.get("cluster-name");

        if (def.getClusterName() == null || def.getClusterName().isEmpty()) {
            // User did not provide clusterName, so use server clusterName.
            def.clusterName(name);
        }
        else {
            // Ensure clusterName is consistent across client and all server nodes.
            if (name == null || !def.getClusterName().equals(name)) {
                throw new AerospikeException.InvalidNode("Node " + this.name + ' ' + this.primaryHost +
                    " expected cluster name '" + def.getClusterName() + "' received '" + name + "'");
            }
        }
    }

    private void validateAlternateAddress(HashMap<String,String> map, String addressCommand) {
        String result = map.get(addressCommand);

        if (result == null || result.length() == 0) {
            throw new AerospikeException.AlternateAddressMissing(this.name, this.primaryHost);
        }
    }

    private void setAddress(
        Cluster cluster, HashMap<String,String> map, String addressCommand, String tlsName
    ) {
        String result = map.get(addressCommand);

        if (result == null || result.length() == 0) {
            // Server does not support service level call (service-clear-std, ...).
            // Load balancer detection is not possible.
            return;
        }

        ClusterDefinition def = cluster.getClusterDefinition();
        List<Host> hosts = translateHosts(cluster, this.name, tlsName, Host.parseServiceHosts(result));

        // Search real hosts for seed.
        for (Host h : hosts) {
            if (h.equals(this.primaryHost)) {
                // Found seed which is not a load balancer.
                return;
            }
        }

        // Seed not found, so seed is probably a load balancer.
        // Find first valid real host.
        for (Host h : hosts) {
            try {
                InetAddress[] addresses = InetAddress.getAllByName(h.name);

                for (InetAddress address : addresses) {
                    try {
                        InetSocketAddress socketAddress = new InetSocketAddress(address, h.port);
                        Connection conn = (def.getTlsBuilder() != null) ?
                            new Connection(def.getTlsBuilder(), tlsName, socketAddress, def.getTendTimeout(), cluster) :
                            new Connection(socketAddress, def.getTendTimeout(), cluster);

                        try {
                            if (this.sessionToken != null) {
                                if (! AdminCommand.authenticate(cluster, null, conn, this.sessionToken)) {
                                    throw new AerospikeException("Authentication failed");
                                }
                            }

                            // Authenticated connection.  Set real host.
                            this.primaryHost = new Host(address.getHostAddress(), tlsName, h.port);
                            this.primaryAddress = socketAddress;
                            this.primaryConn.close();
                            this.primaryConn = conn;
                            return;
                        }
                        catch (Throwable e) {
                            conn.close();
                        }
                    }
                    catch (Throwable e) {
                        // Try next address.
                    }
                }
            }
            catch (Throwable e) {
                // Try next host.
            }
        }

        // Failed to find a valid address. IP Address is probably internal on the cloud
        // because the server access-address is not configured.  Log warning and continue
        // with original seed.
        if (log.isInfoEnabled()) {
            log.atInfo()
                .addKeyValue(Cluster.CONTEXT, def.getClusterName())
                .log("Invalid address " + result + ". access-address is probably not configured on server.");
        }
    }


    /**
     * Translate the addresses a node advertises. A strict miss or a translator failure skips the
     * address. When no address is left, the first of them is thrown.
     */
    private static List<Host> translateHosts(Cluster cluster, String nodeName, String tlsName, List<Host> hosts) {
        List<Host> translated = new ArrayList<Host>(hosts.size());
        AerospikeException miss = null;

        for (Host host : hosts) {
            try {
                translated.add(cluster.getClusterTend().translateAddress(nodeName, tlsName, host.name, host.port));
            }
            catch (AerospikeException.TranslationMiss | ClusterTend.TranslatorFailure e) {
                if (miss == null) {
                    miss = e;
                }
            }
        }

        if (miss != null && translated.isEmpty()) {
            throw miss;
        }
        return translated;
    }

    private static int timeout(ClusterDefinition def, long deadline) {
        if (deadline == 0) {
            return def.getTendTimeout();
        }

        long remaining = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());

        if (remaining <= 0) {
            throw new AerospikeException.Connection("Validation did not complete in time");
        }
        return (int)remaining;
    }

    private static final class Attempt {
        private final InetAddress address;
        private final SocketChannel channel;
        private final long expire;

        private Attempt(InetAddress address, SocketChannel channel, long expire) {
            this.address = address;
            this.channel = channel;
            this.expire = expire;
        }
    }

    private static final class SwitchClear {
        private InetAddress clearAddress;
        private InetSocketAddress clearSocketAddress;
        private Connection clearConn;

        // Switch from TLS connection to non-TLS connection.
        private SwitchClear(
            Cluster cluster, Connection conn, String tlsName, byte[] sessionToken, long deadline
        ) throws Exception {
            // Obtain non-TLS addresses.
            ClusterDefinition def = cluster.getClusterDefinition();
            String command = def.isUseServicesAlternate() ? "service-clear-alt" : "service-clear-std";
            HashMap<String,String> map = Info.request(conn, command, "node");
            String result = map.get(command);
            String nodeName = map.get("node");
            List<Host> hosts = Host.parseServiceHosts(result);
            Host clearHost;
            AerospikeException miss = null;
            int translated = 0;

            // Find first valid non-TLS host.
            for (Host host : hosts) {
                try {
                    clearHost = cluster.getClusterTend().translateAddress(nodeName, tlsName, host.name, host.port);
                    translated++;

                    if (def.getIpMap() != null) {
                        String alternativeHost = def.getIpMap().get(clearHost.name);

                        if (alternativeHost != null) {
                            clearHost = new Host(alternativeHost, clearHost.port);
                        }
                    }

                    InetAddress[] addresses = InetAddress.getAllByName(clearHost.name);

                    for (InetAddress ia : addresses) {
                        try {
                            clearAddress = ia;
                            clearSocketAddress = new InetSocketAddress(clearAddress, clearHost.port);
                            clearConn = new Connection(clearSocketAddress, timeout(def, deadline), cluster);

                            try {
                                clearConn.setDeadline(deadline);

                                if (sessionToken != null) {
                                    clearConn.setDeadline(deadline);

                                    if (! AdminCommand.authenticate(cluster, null, clearConn, sessionToken)) {
                                        throw new AerospikeException("Authentication failed");
                                    }
                                }
                                return;  // Authenticated clear connection.
                            }
                            catch (Throwable e) {
                                clearConn.close();
                            }
                        }
                        catch (Throwable e) {
                            // Try next address.
                        }
                    }
                }
                catch (AerospikeException.TranslationMiss | ClusterTend.TranslatorFailure e) {
                    if (miss == null) {
                        miss = e;
                    }
                }
                catch (Throwable e) {
                    // Try next host.
                }
            }
            if (miss != null && translated == 0) {
                throw miss;
            }
            throw new AerospikeException("Invalid non-TLS address: " + result);
        }
    }
}
