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
package com.aerospike.client.sdk;

import java.io.Closeable;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.aerospike.client.sdk.command.AdminCommand;
import com.aerospike.client.sdk.command.AdminCommand.LoginCommand;
import com.aerospike.client.sdk.command.Connection;
import com.aerospike.client.sdk.command.Info;
import com.aerospike.client.sdk.command.Pool;
import com.aerospike.client.sdk.command.SyncExecutor;
import com.aerospike.client.sdk.metrics.LatencyType;
import com.aerospike.client.sdk.metrics.MetricsSettings;
import com.aerospike.client.sdk.metrics.NodeMetrics;
import com.aerospike.client.sdk.tend.ConnectionRecover;
import com.aerospike.client.sdk.tend.NodeValidator;
import com.aerospike.client.sdk.tend.PartitionParser;
import com.aerospike.client.sdk.tend.Peer;
import com.aerospike.client.sdk.tend.PeerParser;
import com.aerospike.client.sdk.tend.Peers;
import com.aerospike.client.sdk.tend.RackParser;
import com.aerospike.client.sdk.util.Util;
import com.aerospike.client.sdk.util.Version;

/**
 * Server node representation.  This class manages server node connections and health status.
 */
public class Node implements Closeable {
    /**
     * Number of partitions for each namespace.
     */
    public static final int PARTITIONS = 4096;

    public static final int HAS_PARTITION_SCAN = (1 << 0);
    public static final int HAS_QUERY_SHOW = (1 << 1);
    public static final int HAS_BATCH_ANY = (1 << 2);
    public static final int HAS_PARTITION_QUERY = (1 << 3);

    private static final String[] INFO_PERIODIC = new String[] {"node", "peers-generation", "partition-generation"};
    private static final String[] INFO_PERIODIC_REB = new String[] {"node", "peers-generation", "partition-generation", "rebalance-generation"};
    private static final int MOVE_FAILED_TENDS = 3;
    private static final Logger log = LoggerFactory.getLogger(Loggers.TEND);

    public final Cluster cluster;
    private String name;
    private String hostname; // Optional hostname.
    private Host host; // Host with IP address name.
    protected final InetSocketAddress address;
    private Pool[] connectionPools;
    private Connection tendConnection;
    private byte[] sessionToken;
    private long sessionExpiration;
    protected volatile Map<String,Integer> racks;
    private volatile NodeMetrics metrics;
    private List<Host> advertisedHosts;
    final AtomicInteger connsOpened;
    final AtomicInteger connsClosed;
    private AtomicInteger errorRateCount;
    private final LongAdder connOpenFailures;
    private final LongAdder connAuthFailures;
    private final LongAdder tlsHandshakeFailures;
    private final LongAdder poolExhausted;
    private final LongAdder connsClosedError;
    private final LongAdder connsClosedIdle;
    private final LongAdder connsClosedPoolShrink;
    private final LongAdder connsClosedNodeRemoved;
    protected int maxErrorRate;
    protected int connectionIter;
    private int peersGeneration;
    int partitionGeneration;
    private int rebalanceGeneration;
    protected int peersCount;
    protected int referenceCount;
    protected int failures;
    private int failedTends;
    private InetAddress moveAddress;
    private int moveTries;
    protected boolean partitionChanged;
    protected boolean rebalanceChanged;
    protected volatile boolean performLogin;
    protected volatile boolean active;
    private Version version;

    /**
     * Initialize server node with connection parameters.
     *
     * @param cluster   collection of active server nodes
     * @param nv        connection parameters
     */
    public Node(Cluster cluster, NodeValidator nv) {
        ClusterDefinition def = cluster.def;

        this.cluster = cluster;
        this.name = nv.name;
        this.hostname = nv.hostname;
        this.host = nv.primaryHost;
        this.address = nv.primaryAddress;
        this.tendConnection = nv.primaryConn;
        this.sessionToken = nv.sessionToken;
        this.sessionExpiration = nv.sessionExpiration;
        //this.features = nv.features;
        this.version = nv.version;
        this.connsOpened = new AtomicInteger(1);
        this.connsClosed = new AtomicInteger(0);
        this.errorRateCount = new AtomicInteger(0);
        this.connOpenFailures = new LongAdder();
        this.connAuthFailures = new LongAdder();
        this.tlsHandshakeFailures = new LongAdder();
        this.poolExhausted = new LongAdder();
        this.connsClosedError = new LongAdder();
        this.connsClosedIdle = new LongAdder();
        this.connsClosedPoolShrink = new LongAdder();
        this.connsClosedNodeRemoved = new LongAdder();
        this.maxErrorRate = def.maxErrorRate;
        this.peersGeneration = -1;
        this.partitionGeneration = -1;
        this.rebalanceGeneration = -1;
        this.partitionChanged = true;
        this.rebalanceChanged = def.rackIds != null;
        this.racks = this.rebalanceChanged ? new HashMap<String,Integer>() : null;
        this.active = true;

        if (cluster.isMetricsOperationalEnabled()) {
            MetricsSettings ms = cluster.getSystemSettings().getMetrics();
            this.metrics = new NodeMetrics(ms);
        }

        // Create sync connection pools.
        connectionPools = new Pool[def.connPoolsPerNode];
        int min = def.minConnsPerNode / def.connPoolsPerNode;
        int remMin = def.minConnsPerNode - (min * def.connPoolsPerNode);
        int max = def.maxConnsPerNode / def.connPoolsPerNode;
        int remMax = def.maxConnsPerNode - (max * def.connPoolsPerNode);

        for (int i = 0; i < connectionPools.length; i++) {
            int minSize = i < remMin ? min + 1 : min;
            int maxSize = i < remMax ? max + 1 : max;

            Pool pool = new Pool(this, minSize, maxSize);
            connectionPools[i] = pool;
        }
    }

    private Node createNode(NodeValidator nv) {
        Node node = new Node(cluster, nv);
        node.createMinConnections();
        return node;
    }

    public final void createMinConnections() {
        for (Pool pool : connectionPools) {
            if (pool.getMinSize() > 0) {
                createConnections(pool, pool.getMinSize());
            }
        }
    }

    public final void setMinConnections(int minConnections) {
        // Distribute minConnections across pools.
        int min = minConnections / connectionPools.length;
        int remMin = minConnections - (min * connectionPools.length);

        for (int i = 0; i < connectionPools.length; i++) {
            Pool pool = connectionPools[i];
            int minSize = i < remMin ? min + 1 : min;

            pool.setMinSize(minSize);
        }
    }

    public final void setMaxConnections(int maxConnections) {
        // Distribute maxConnections across pools.
        int max = maxConnections / connectionPools.length;
        int remMax = maxConnections - (max * connectionPools.length);

        for (int i = 0; i < connectionPools.length; i++) {
            Pool pool = connectionPools[i];
            int maxSize = i < remMax ? max + 1 : max;

            pool.setMaxSize(maxSize);
        }
    }

    /**
     * Request current status from server node.
     */
    public final void refresh(Peers peers) {
        if (! active) {
            return;
        }

        try {
            ClusterDefinition def = cluster.def;

            if (tendConnection.isClosed()) {
                tendConnection = createConnection(null, def.tendTimeout);

                if (def.isAuthEnabled()) {
                    byte[] token = sessionToken;

                    if (token == null || shouldLogin()) {
                        login();
                    }
                    else {
                        if (! AdminCommand.authenticate(cluster, this, tendConnection, token)) {
                            // Authentication failed. Session token probably expired.
                            // Login again to get new session token.
                            login();
                        }
                    }
                }
            }
            else {
                if (def.isAuthEnabled() && shouldLogin()) {
                    login();
                }
            }

            String[] commands = def.isRackAware() ? INFO_PERIODIC_REB : INFO_PERIODIC;
            HashMap<String,String> infoMap = infoRequest(tendConnection, commands);

            verifyNodeName(infoMap);
            verifyPeersGeneration(infoMap, peers);
            verifyPartitionGeneration(infoMap);

            if (def.isRackAware()) {
                verifyRebalanceGeneration(infoMap);
            }
            peers.refreshCount++;

            // Reload peers, partitions and racks if there were failures on previous tend.
            if (failures > 0) {
                peers.genChanged = true;
                partitionChanged = true;
                rebalanceChanged = def.isRackAware();
            }
            failures = 0;
            failedTends = 0;
            moveAddress = null;
            moveTries = 0;
        }
        catch (Throwable e) {
            peers.genChanged = true;
            failedTends++;
            refreshFailed(e);
        }
    }

    private HashMap<String,String> infoRequest(Connection conn, String... names) {
        Info info = new Info(this, conn, names);
        return info.parseMultiResponse();
    }

    private boolean shouldLogin() {
        return performLogin || (sessionExpiration > 0 && System.nanoTime() >= sessionExpiration);
    }

    private void login() throws IOException {
        if (log.isInfoEnabled()) {
            log.atInfo()
                .addKeyValue(Cluster.CONTEXT, cluster.def.getClusterName())
                .log("Login to " + this);
        }

        try {
            LoginCommand login = new LoginCommand(cluster, this, tendConnection);
            sessionToken = login.sessionToken;
            sessionExpiration = login.sessionExpiration;
            performLogin = false;
        }
        catch (Throwable e) {
            performLogin = true;
            throw e;
        }
    }

    public final void signalLogin() {
        // Only login when sessionToken is supported
        // and login not already been requested.
        if (! performLogin) {
            performLogin = true;
            cluster.tend.interruptTendSleep();
        }
    }

    private void verifyNodeName(HashMap <String,String> infoMap) {
        // If the node name has changed, remove node from cluster and hope one of the other host
        // aliases is still valid.  Round-robbin DNS may result in a hostname that resolves to a
        // new address.
        String infoName = infoMap.get("node");

        if (infoName == null || infoName.length() == 0) {
            throw new AerospikeException.Parse("Node name is empty");
        }

        if (! name.equals(infoName)) {
            // Set node to inactive immediately.
            active = false;
            throw new AerospikeException("Node name has changed. Old=" + name + " New=" + infoName);
        }
    }

    private void verifyPeersGeneration(HashMap<String,String> infoMap, Peers peers) {
        String genString = infoMap.get("peers-generation");

        if (genString == null || genString.length() == 0) {
            throw new AerospikeException.Parse("peers-generation is empty");
        }

        int gen = Integer.parseInt(genString);

        if (peersGeneration != gen) {
            peers.genChanged = true;

            if (peersGeneration > gen) {
                if (log.isInfoEnabled()) {
                    log.atInfo()
                        .addKeyValue(Cluster.CONTEXT, cluster.def.getClusterName())
                        .log("Quick node restart detected: node=" + this + " oldgen=" +
                            peersGeneration + " newgen=" + gen);
                }
                restart();
            }
        }
    }

    private void restart() {
        try {
            // Reset error rate.
            resetErrorRate();

            // Login when user authentication is enabled.
            if (cluster.def.isAuthEnabled()) {
                login();
            }

            // Balance sync connections.
            balanceConnections();
        }
        catch (Throwable e) {
            if (log.isWarnEnabled()) {
                log.atWarn()
                    .addKeyValue(Cluster.CONTEXT, cluster.def.getClusterName())
                    .log("Node restart failed: " + this + ' ' + Util.getErrorMessage(e));
            }
        }
    }

    private void verifyPartitionGeneration(HashMap<String,String> infoMap) {
        String genString = infoMap.get("partition-generation");

        if (genString == null || genString.length() == 0) {
            throw new AerospikeException.Parse("partition-generation is empty");
        }

        int gen = Integer.parseInt(genString);

        if (partitionGeneration != gen) {
            this.partitionChanged = true;
        }
    }

    private void verifyRebalanceGeneration(HashMap<String,String> infoMap) {
        String genString = infoMap.get("rebalance-generation");

        if (genString == null || genString.length() == 0) {
            throw new AerospikeException.Parse("rebalance-generation is empty");
        }

        int gen = Integer.parseInt(genString);

        if (rebalanceGeneration != gen) {
            this.rebalanceChanged = true;
        }
    }

    public final void refreshPeers(Peers peers) {
        // Do not refresh peers when node connection has already failed during this cluster tend iteration.
        if (failures > 0 || ! active) {
            return;
        }

        try {
            if (log.isDebugEnabled()) {
                log.atDebug()
                    .addKeyValue(Cluster.CONTEXT, cluster.def.getClusterName())
                    .log("Update peers for node " + this);
            }
            PeerParser parser = new PeerParser(cluster, this, tendConnection, peers.peers);
            peersCount = peers.peers.size();

            boolean peersValidated = true;

            for (Peer peer : peers.peers) {
                if (cluster.tend.getNotifyViewChange()) {
                    compareAdvertised(peers, peer);
                }

                if (findPeerNode(cluster, peers, peer)) {
                    // Node already exists. Do not even try to connect to hosts.
                    continue;
                }

                if (peer.alternateMissing) {
                    if (log.isWarnEnabled()) {
                        log.atWarn()
                            .addKeyValue(Cluster.CONTEXT, cluster.def.getClusterName())
                            .log(new AerospikeException.AlternateAddressMissing(peer.nodeName, null).getMessage());
                    }
                    peersValidated = false;
                    continue;
                }

                boolean nodeValidated = false;
                List<Host> sharedHosts = new ArrayList<Host>();
                List<String> sharedOwners = new ArrayList<String>();
                List<Host> notTried = Collections.emptyList();
                boolean collided = false;

                // Find first host that connects.
                for (int i = 0; i < peer.hosts.size(); i++) {
                    Host host = peer.hosts.get(i);
                    String owner = findSharedOwner(peers, peer, host);

                    if (owner != null) {
                        logShared(peer, host, owner);

                        sharedHosts.add(host);
                        sharedOwners.add(owner);
                        continue;
                    }

                    // Do not attempt to add a peer if it has already failed in this cluster tend iteration.
                    if (peers.hasFailed(host)) {
                        continue;
                    }

                    try {
                        // Attempt connection to host.
                        NodeValidator nv = new NodeValidator();
                        nv.validateNode(cluster, host);

                        owner = findSocketOwner(peers, peer.nodeName, nv);

                        if (owner != null) {
                            // Two names on one socket, as behind a load balancer. Stop on this peer.
                            nv.primaryConn.close();
                            sharedHosts.add(host);
                            sharedOwners.add(owner);
                            notTried = peer.hosts.subList(i + 1, peer.hosts.size());
                            collided = true;
                            break;
                        }

                        owner = findKnownName(peers, peer.nodeName, nv);

                        if (owner != null) {
                            nv.primaryConn.close();
                            logShared(peer, host, owner);

                            sharedHosts.add(host);
                            sharedOwners.add(owner);
                            continue;
                        }

                        if (! peer.nodeName.equals(nv.name)) {
                            // Must look for new node name in the unlikely event that node names do not agree.
                            if (log.isWarnEnabled()) {
                                log.atWarn()
                                    .addKeyValue(Cluster.CONTEXT, cluster.def.getClusterName())
                                    .log("Peer node " + peer.nodeName +
                                        " is different than actual node " + nv.name + " for host " +
                                        host);
                            }
                        }

                        // Create new node.
                        Node node = createNode(nv);
                        node.advertisedHosts = peer.advertised;
                        peers.nodes.put(nv.name, node);
                        nodeValidated = true;

                        if (peer.replaceNode != null) {
                            if (host.name.equals(peer.replaceNode.hostname) && peer.replaceNode.name.equals(nv.name)) {
                                peer.replaceNode.logMove(node);
                            }
                            else if (log.isInfoEnabled()) {
                                log.atInfo()
                                    .addKeyValue(Cluster.CONTEXT, cluster.def.getClusterName())
                                    .log("Replace node: " + peer.replaceNode);
                            }
                            peers.removeNode(peer.replaceNode);
                        }
                        break;
                    }
                    catch (Throwable e) {
                        peers.fail(host);

                        if (log.isWarnEnabled()) {
                            log.atWarn()
                                .addKeyValue(Cluster.CONTEXT, cluster.def.getClusterName())
                                .log("Add node " + host + " failed: " +
                                    ((e instanceof AerospikeException.AlternateAddressMissing)?
                                        e.getMessage() : Util.getErrorMessage(e)));
                        }
                    }
                }

                if ((collided || (sharedHosts.size() > 0 && sharedHosts.size() == peer.hosts.size())) && log.isWarnEnabled()) {
                    log.atWarn()
                        .addKeyValue(Cluster.CONTEXT, cluster.def.getClusterName())
                        .log(new AerospikeException.TranslationCollision(peer.nodeName, sharedHosts, sharedOwners,
                            notTried, cluster.tend.translatorName()).getMessage());
                }

                if (! nodeValidated) {
                    peersValidated = false;
                }
            }

            // Only set new peers generation if all referenced peers are added to the cluster.
            if (peersValidated) {
                peersGeneration = parser.generation;
            }
            peers.refreshCount++;
        }
        catch (Throwable e) {
            refreshFailed(e);
        }
    }

    private void compareAdvertised(Peers peers, Peer peer) {
        Node node = cluster.tend.getNodesMap().get(peer.nodeName);

        if (node == null || peer.advertised == null) {
            return;
        }

        if (node.advertisedHosts != null && ! node.advertisedHosts.equals(peer.advertised)) {
            peers.addressChanged = true;
        }
        node.advertisedHosts = peer.advertised;
    }

    /**
     * Return the name of another node that also has the peer's host, or null.
     */
    private String findSharedOwner(Peers peers, Peer peer, Host host) {
        if (! name.equals(peer.nodeName) && sameAddress(this.host, host)) {
            return name;
        }

        for (Peer other : peers.peers) {
            if (! other.nodeName.equals(peer.nodeName) && containsAddress(other.hosts, host)) {
                return other.nodeName;
            }
        }

        Node node = findNodeByHost(cluster.tend.getNodesMap(), peer.nodeName, host);

        if (node == null) {
            node = findNodeByHost(peers.nodes, peer.nodeName, host);
        }
        return (node != null)? node.name : null;
    }

    /**
     * Return the name of a healthy node other than the peer that is already on the validated socket,
     * or null.
     */
    private String findSocketOwner(Peers peers, String nodeName, NodeValidator nv) {
        if (! name.equals(nodeName) && address.equals(nv.primaryAddress)) {
            return name;
        }

        Node node = findNodeBySocket(cluster.tend.getNodesMap(), nodeName, nv);

        if (node == null) {
            node = findNodeBySocket(peers.nodes, nodeName, nv);
        }
        return (node != null)? node.name : null;
    }

    /**
     * Return the name of a known node other than the peer that the validated host answers as, or null.
     */
    private String findKnownName(Peers peers, String nodeName, NodeValidator nv) {
        if (nodeName.equals(nv.name)) {
            return null;
        }

        if (name.equals(nv.name) || cluster.tend.getNodesMap().containsKey(nv.name) || peers.nodes.containsKey(nv.name) ||
            findPeer(peers, nv.name)) {
            return nv.name;
        }
        return null;
    }

    private void logShared(Peer peer, Host host, String owner) {
        boolean translated = peer.translated != null && peer.translated.contains(host);

        if (translated? log.isWarnEnabled() : log.isInfoEnabled()) {
            String message = "Skip address " + host.name + ':' + host.port + " of node " + peer.nodeName +
                " because node " + owner + " also has it. Address translator " + cluster.tend.translatorName();

            if (translated) {
                log.atWarn()
                    .addKeyValue(Cluster.CONTEXT, cluster.def.getClusterName())
                    .log(message);
            }
            else {
                log.atInfo()
                    .addKeyValue(Cluster.CONTEXT, cluster.def.getClusterName())
                    .log(message);
            }
        }
    }

    /**
     * Return true when both hosts have the same port and hostname, ignoring case. Names are not resolved.
     */
    static boolean sameAddress(Host h1, Host h2) {
        return h1.port == h2.port && h1.name.equalsIgnoreCase(h2.name);
    }

    private static boolean containsAddress(List<Host> hosts, Host host) {
        for (Host h : hosts) {
            if (sameAddress(h, host)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Return the name of another node that the validated host collides with, or null.
     */
    private static String findCollidingName(Cluster cluster, Peers peers, String nodeName, NodeValidator nv) {
        Node node = findValidatedNode(cluster.tend.getNodesMap(), nodeName, nv);

        if (node == null) {
            node = findValidatedNode(peers.nodes, nodeName, nv);
        }

        if (node != null) {
            return node.name;
        }

        if (! nodeName.equals(nv.name) && findPeer(peers, nv.name)) {
            return nv.name;
        }
        return null;
    }

    private static Node findValidatedNode(HashMap<String,Node> nodes, String nodeName, NodeValidator nv) {
        for (Node node : nodes.values()) {
            if (node.name.equals(nodeName)) {
                continue;
            }

            if (node.name.equals(nv.name) ||
                (node.active && node.failures == 0 && node.address.equals(nv.primaryAddress))) {
                return node;
            }
        }
        return null;
    }

    private static Node findNodeBySocket(HashMap<String,Node> nodes, String nodeName, NodeValidator nv) {
        for (Node node : nodes.values()) {
            if (! node.name.equals(nodeName) && node.active && node.failures == 0 && node.address.equals(nv.primaryAddress)) {
                return node;
            }
        }
        return null;
    }

    private static boolean findPeer(Peers peers, String nodeName) {
        for (Peer peer : peers.peers) {
            if (peer.nodeName.equals(nodeName)) {
                return true;
            }
        }
        return false;
    }

    private static Node findNodeByHost(HashMap<String,Node> nodes, String nodeName, Host host) {
        for (Node node : nodes.values()) {
            if (node.active && node.failures == 0 && ! node.name.equals(nodeName) && node.host.equals(host)) {
                return node;
            }
        }
        return null;
    }

    private static boolean findPeerNode(Cluster cluster, Peers peers, Peer peer) {
        // Check global node map for existing cluster.
        Node node = cluster.tend.getNodesMap().get(peer.nodeName);

        if (node != null) {
            // Node name found.
            if (node.failures <= 0 || node.address.getAddress().isLoopbackAddress()) {
                // If the node does not have cluster tend errors or is localhost,
                // reject new peer as the IP address does not need to change.
                node.referenceCount++;
                return true;
            }

            // Match peer hosts with the node host.
            for (Host h : peer.hosts) {
                if (h.port == node.host.port) {
                    // Check for IP address (node.host.name is an IP address).
                    // A node on a hostname is moved to another address of the hostname by refreshAddress only.
                    if (h.name.equals(node.host.name) || h.name.equals(node.hostname)) {
                        // Main node host is also the same as one of the peer hosts.
                        // Peer should not be added.
                        node.referenceCount++;
                        return true;
                    }

                    // Peer name might be a hostname. Get peer IP addresses and check with node IP address.
                    try {
                        InetAddress[] addresses = InetAddress.getAllByName(h.name);

                        for (InetAddress address : addresses) {
                            if (address.isLoopbackAddress() || (addresses.length == 1 &&
                                (address.equals(node.address.getAddress()) || h.name.equals(node.hostname)))) {
                                // Set peer hostname for faster future lookups.
                                node.hostname = h.name;
                                node.referenceCount++;
                                return true;
                            }
                        }
                    }
                    catch (Throwable t) {
                        if (h.name.equals(node.hostname)) {
                            node.referenceCount++;
                            return true;
                        }

                        // Peer name is invalid. replaceNode may be set, but that node will
                        // not be replaced because NodeValidator will reject it.
                        if (log.isErrorEnabled()) {
                            log.atError()
                                .addKeyValue(Cluster.CONTEXT, cluster.def.getClusterName())
                                .log("Invalid peer received by cluster tend: " + h.name);
                        }
                    }
                }
            }
            peer.replaceNode = node;
        }

        // Check local node map for this tend iteration.
        node = peers.nodes.get(peer.nodeName);

        if (node != null) {
            node.referenceCount++;
            peer.replaceNode = null;
            return true;
        }
        return false;
    }

    /**
     * Replace a node whose refresh failed in consecutive tends with the same node on another address
     * of its hostname. One address is tried per tend, within half the tend interval.
     */
    public final void refreshAddress(Peers peers) {
        if (cluster.tend.getNodesMap().get(name) != this) {
            // Another node with the same name replaced this node.
            peers.removeNode(this);
            return;
        }

        if (failedTends < MOVE_FAILED_TENDS || ! active || hostname == null) {
            return;
        }

        InetAddress[] addresses;

        try {
            addresses = InetAddress.getAllByName(hostname);
        }
        catch (Throwable e) {
            return;
        }

        InetAddress ia = nextAddress(addresses);

        if (ia == null) {
            return;
        }
        moveAddress = ia;
        moveTries++;

        ClusterDefinition def = cluster.def;
        int timeout = def.getTendInterval() / 2;

        if (def.getTendTimeout() > 0 && def.getTendTimeout() < timeout) {
            timeout = def.getTendTimeout();
        }

        try {
            NodeValidator nv = new NodeValidator();
            nv.validateAlias(cluster, new Host(hostname, host.tlsName, host.port), ia, timeout);

            if (! name.equals(nv.name)) {
                if (log.isDebugEnabled()) {
                    log.atDebug()
                        .addKeyValue(Cluster.CONTEXT, cluster.def.getClusterName())
                        .log("Address " + nv.primaryHost + " of " + hostname + " is node " + nv.name +
                            ", not node " + name);
                }
                nv.primaryConn.close();
                return;
            }

            String other = findCollidingName(cluster, peers, name, nv);

            if (other != null) {
                if (log.isWarnEnabled()) {
                    log.atWarn()
                        .addKeyValue(Cluster.CONTEXT, cluster.def.getClusterName())
                        .log(new AerospikeException.TranslationCollision(name, other, nv.primaryHost,
                            cluster.tend.translatorName()).getMessage());
                }
                nv.primaryConn.close();
                return;
            }

            Node node = createNode(nv);
            node.advertisedHosts = advertisedHosts;
            peers.nodes.put(name, node);
            peers.removeNode(this);
            logMove(node);
        }
        catch (Throwable e) {
            if (log.isDebugEnabled()) {
                log.atDebug()
                    .addKeyValue(Cluster.CONTEXT, cluster.def.getClusterName())
                    .log("Address " + ia + ' ' + host.port + " failed: " + Util.getErrorMessage(e));
            }
        }
    }

    /**
     * Return true if the node's hostname has an address the node has not yet tried to move to.
     */
    public final boolean hasMoveCandidate() {
        if (! active || hostname == null) {
            return false;
        }

        InetAddress[] addresses;

        try {
            addresses = InetAddress.getAllByName(hostname);
        }
        catch (Throwable e) {
            return false;
        }

        int count = 0;

        for (InetAddress ia : addresses) {
            if (! ia.equals(address.getAddress())) {
                count++;
            }
        }
        return moveTries < count;
    }

    /**
     * Return the address after the one tried last, skipping the node's address. A hostname that
     * resolves to one address other than the node's address returns that address.
     */
    private InetAddress nextAddress(InetAddress[] addresses) {
        int start = 0;

        if (moveAddress != null) {
            for (int i = 0; i < addresses.length; i++) {
                if (addresses[i].equals(moveAddress)) {
                    start = i + 1;
                    break;
                }
            }
        }

        for (int i = 0; i < addresses.length; i++) {
            InetAddress ia = addresses[(start + i) % addresses.length];

            if (! ia.equals(address.getAddress())) {
                return ia;
            }
        }
        return null;
    }

    private void logMove(Node node) {
        if (log.isInfoEnabled()) {
            log.atInfo()
                .addKeyValue(Cluster.CONTEXT, cluster.def.getClusterName())
                .log("Move node " + name + ' ' + hostname + " from " + host + " to " + node.host);
        }
    }

    public final void refreshPartitions(Peers peers) {
        // Do not refresh partitions when node connection has already failed during this cluster tend iteration.
        // Also, avoid "split cluster" case where this node thinks it's a 1-node cluster.
        // Unchecked, such a node can dominate the partition map and cause all other
        // nodes to be dropped.
        if (failures > 0 || ! active || (peersCount == 0 && peers.refreshCount > 1)) {
            return;
        }

        try {
            if (log.isDebugEnabled()) {
                log.atDebug()
                    .addKeyValue(Cluster.CONTEXT, cluster.def.getClusterName())
                    .log("Update partition map for node " + this);
            }
            PartitionParser parser = new PartitionParser(tendConnection, this, cluster.partitionMap, Node.PARTITIONS);

            if (parser.isPartitionMapCopied()) {
                cluster.partitionMap = parser.getPartitionMap();
            }
            partitionGeneration = parser.getGeneration();
        }
        catch (Throwable e) {
            refreshFailed(e);
        }
    }

    public final void refreshRacks() {
        // Do not refresh racks when node connection has already failed during this cluster tend iteration.
        if (failures > 0 || ! active) {
            return;
        }

        try {
            if (log.isDebugEnabled()) {
                log.atDebug()
                    .addKeyValue(Cluster.CONTEXT, cluster.def.getClusterName())
                    .log("Update racks for node " + this);
            }
            RackParser parser = new RackParser(this, tendConnection);

            rebalanceGeneration = parser.getGeneration();
            racks = parser.getRacks();
        }
        catch (Throwable e) {
            refreshFailed(e);
        }
    }

    private void refreshFailed(Throwable e) {
        failures++;

        if (! tendConnection.isClosed()) {
            closeConnectionOnError(tendConnection);
        }

        // Only log message if cluster is still active.
        if (cluster.tend.isActive() && log.isWarnEnabled()) {
            log.atWarn()
                .addKeyValue(Cluster.CONTEXT, cluster.def.getClusterName())
                .log("Node " + this + " refresh failed: " + Util.getErrorMessage(e));
        }
    }

    private void createConnections(Pool pool, int count) {
        // Create sync connections.
        while (count > 0) {
            Connection conn;

            try {
                conn = createConnection(pool);
            }
            catch (Throwable e) {
                // Failing to create min connections is not considered fatal.
                // Log failure and return.
                if (log.isDebugEnabled()) {
                    log.atDebug()
                        .addKeyValue(Cluster.CONTEXT, cluster.def.getClusterName())
                        .log("Failed to create connection: " + e.getMessage());
                }
                return;
            }

            if (pool.offer(conn)) {
                pool.incrTotal();
            }
            else {
                closeIdleConnection(conn);
                break;
            }
            count--;
        }
    }

    private Connection createConnection(Pool pool) {
        Connection conn = createConnection(pool, cluster.def.tendTimeout);

        if (cluster.def.isAuthEnabled()) {
            byte[] token = sessionToken;

            if (token != null) {
                try {
                    if (! AdminCommand.authenticate(cluster, this, conn, token)) {
                        throw new AerospikeException("Authentication failed");
                    }
                }
                catch (AerospikeException ae) {
                    closeConnectionOnError(conn);
                    throw ae;
                }
                catch (Throwable e) {
                    closeConnectionOnError(conn);
                    throw new AerospikeException("Authentication failed", e);
                }
            }
        }
        return conn;
    }

    private Connection createConnection(Pool pool, int timeout) {
        // Create sync connection.
        TlsBuilder tls = cluster.def.tlsBuilder;
        Connection conn;

        if (cluster.isMetricsOperationalEnabled()) {
            long begin = System.nanoTime();

            conn = (tls != null && !tls.isForLoginOnly()) ?
                new Connection(tls, host.tlsName, address, timeout, this, pool) :
                new Connection(address, timeout, this, pool);

            long elapsed = System.nanoTime() - begin;
            metrics.addConnLatency(elapsed);
        }
        else {
            conn = (tls != null && !tls.isForLoginOnly()) ?
                new Connection(tls, host.tlsName, address, timeout, this, pool) :
                new Connection(address, timeout, this, pool);
        }

        connsOpened.getAndIncrement();
        return conn;
    }

    /**
     * Get a socket connection from connection pool to the server node.
     */
    public final Connection getConnection(int timeoutMillis) {
        try {
            return getConnection(null, timeoutMillis, timeoutMillis, 0);
        }
        catch (Connection.ReadTimeout crt) {
            throw new AerospikeException.Timeout(this, timeoutMillis, timeoutMillis, timeoutMillis);
        }
    }

    /**
     * Get a socket connection from connection pool to the server node.
     */
    public final Connection getConnection(int connectTimeout, int socketTimeout) {
        try {
            return getConnection(null, connectTimeout, socketTimeout, 0);
        }
        catch (Connection.ReadTimeout crt) {
            throw new AerospikeException.Timeout(this, connectTimeout, socketTimeout, socketTimeout);
        }
    }

    /**
     * Get a socket connection from connection pool to the server node.
     */
    public final Connection getConnection(SyncExecutor cmd, int connectTimeout, int socketTimeout, int timeoutDelay) {
        return getConnection(cmd, connectTimeout, socketTimeout, timeoutDelay, true);
    }

    /**
     * Create a new socket connection to the server node without taking one from the connection pool.
     * The connection is counted in the pool and is returned to it by {@link #putConnection(Connection)}.
     * For internal use only.
     */
    public final Connection getNewConnection(
        SyncExecutor cmd, int connectTimeout, int socketTimeout, int timeoutDelay
    ) {
        return getConnection(cmd, connectTimeout, socketTimeout, timeoutDelay, false);
    }

    /**
     * Get a socket connection from connection pool to the server node.
     */
    public final Connection getConnection(
        SyncExecutor cmd, int connectTimeout, int socketTimeout, int timeoutDelay, boolean usePool
    ) {
        int max = cluster.def.connPoolsPerNode;
        int initialIndex;
        boolean backward;

        if (max == 1) {
            initialIndex = 0;
            backward = false;
        }
        else {
            int iter = connectionIter++; // not atomic by design
            initialIndex = iter % max;
            if (initialIndex < 0) {
                initialIndex += max;
            }
            backward = true;
        }

        Pool pool = connectionPools[initialIndex];
        int queueIndex = initialIndex;
        Connection conn;

        while (true) {
            conn = usePool ? pool.poll() : null;

            if (conn != null) {
                // Found socket.
                // Verify that socket has not been idle too long.
                if (cluster.isConnCurrentTran(conn.getLastUsed())) {
                    try {
                        conn.setTimeout(socketTimeout);
                        conn.setPooled(true);
                        conn.setReceived(false);
                        return conn;
                    }
                    catch (Throwable e) {
                        // Set timeout failed. Something is probably wrong with timeout
                        // value itself, so don't empty queue retrying.  Just get out.
                        closeConnection(conn);
                        throw new AerospikeException.Connection(e);
                    }
                }
                pool.closeIdle(conn);
            }
            else if (pool.incrTotal() < pool.getMaxSize()) {
                // Socket not found and queue has available slot.
                // Create new connection.
                addPoolExhausted();

                long startTime;
                int timeout;

                if (connectTimeout > 0) {
                    timeout = connectTimeout;
                    startTime = System.nanoTime();
                }
                else {
                    timeout = socketTimeout;
                    startTime = 0;
                }

                try {
                    conn = createConnection(pool, timeout);
                }
                catch (Throwable e) {
                    pool.decrTotal();
                    throw e;
                }

                if (cluster.def.isAuthEnabled()) {
                    byte[] token = this.sessionToken;

                    if (token != null) {
                        try {
                            if (! AdminCommand.authenticate(cluster, this, conn, token)) {
                                signalLogin();
                                throw new AerospikeException("Authentication failed");
                            }
                        }
                        catch (AerospikeException ae) {
                            // Socket not authenticated.  Do not put back into pool.
                            closeConnection(conn);
                            throw ae;
                        }
                        catch (Connection.ReadTimeout crt) {
                            if (timeoutDelay > 0) {
                                // The connection state is always STATE_READ_AUTH_HEADER here which
                                // does not reference isSingle, so just pass in true for isSingle in
                                // ConnectionRecover.
                                cluster.tend.recoverConnection(
                                    new ConnectionRecover(conn, this, timeoutDelay, crt, true));
                            }
                            else {
                                closeConnection(conn);
                            }
                            throw crt;
                        }
                        catch (SocketTimeoutException ste) {
                            closeConnection(conn);
                            // This is really a socket write timeout, but the calling
                            // method's catch handler just identifies error as a client
                            // timeout, which is what we need.
                            throw new Connection.ReadTimeout(null, 0, 0, (byte)0);
                        }
                        catch (IOException ioe) {
                            closeConnection(conn);
                            throw new AerospikeException.Connection(ioe);
                        }
                        catch (Throwable e) {
                            closeConnection(conn);
                            throw e;
                        }
                    }
                }

                if (timeout != socketTimeout) {
                    // Reset timeout to socketTimeout.
                    try {
                        conn.setTimeout(socketTimeout);
                    }
                    catch (Throwable e) {
                        closeConnection(conn);
                        throw new AerospikeException.Connection(e);
                    }
                }

                if (connectTimeout > 0 && cmd != null) {
                    // Adjust deadline for socket connect time when connectTimeout defined.
                    cmd.resetDeadline(startTime);
                }

                return conn;
            }
            else {
                // Socket not found and queue is full.  Try another queue.
                pool.decrTotal();
                addPoolExhausted();

                if (backward) {
                    if (queueIndex > 0) {
                        queueIndex--;
                    }
                    else {
                        queueIndex = initialIndex;

                        if (++queueIndex >= max) {
                            break;
                        }
                        backward = false;
                    }
                }
                else if (++queueIndex >= max) {
                    break;
                }
                pool = connectionPools[queueIndex];
            }
        }
        throw new AerospikeException.Connection(ResultCode.NO_MORE_CONNECTIONS,
                "Node " + this + " max connections " + cluster.def.maxConnsPerNode + " would be exceeded.");
    }

    /**
     * Put connection back into connection pool.
     *
     * @param conn                  socket connection
     */
    public final void putConnection(Connection conn) {
        if (! active || ! conn.getPool().offer(conn)) {
            closeConnection(conn);
        }
    }

    public final void balanceConnections() {
        for (Pool pool : connectionPools) {
            int excess = pool.excess();

            if (excess > 0) {
                pool.closeIdle(excess);
            }
            else if (excess < 0 && errorRateWithinLimit()) {
                createConnections(pool, -excess);
            }
        }
    }

    public final Pool[] getConnectionPools() {
        return connectionPools;
    }

    public final int getConnectionsOpened() {
        return connsOpened.get();
    }

    public final int getConnectionsClosed() {
        return connsClosed.get();
    }

    /**
     * Close pooled connection on error and decrement connection count.
     */
    public final void closeConnection(Connection conn) {
        conn.getPool().decrTotal();
        closeConnectionOnError(conn);
    }

    /**
     * Close a connection taken from the connection pool that failed before any response data was
     * read, without counting an error. Return false and leave the connection open if it was newly
     * created or has read response data. For internal use only.
     */
    public final boolean closeStaleConnection(Connection conn) {
        if (! conn.isPooled() || conn.isReceived()) {
            return false;
        }
        conn.getPool().decrTotal();
        closeIdleConnection(conn);
        return true;
    }

    /**
     * Close any connection on error.
     */
    public final void closeConnectionOnError(Connection conn) {
        connsClosed.getAndIncrement();
        addConnsClosedError();
        incrErrorRate();
        conn.close();
    }

    /**
     * Close connection without incrementing error count.
     */
    public final void closeIdleConnection(Connection conn) {
        connsClosed.getAndIncrement();
        addConnsClosedIdle();
        conn.close();
    }

    /**
     * Close connection in order to shrink the pool.
     */
    public final void closeShrinkConnection(Connection conn) {
        connsClosed.getAndIncrement();
        addConnsClosedPoolShrink();
        conn.close();
    }

    /**
     * Return if this node has the same rack as the client for the
     * given namespace.
     */
    public final boolean hasRack(String namespace, int rackId) {
        // Must copy map reference for copy on write semantics to work.
        Map<String,Integer> map = this.racks;

        if (map == null) {
            return false;
        }

        Integer r = map.get(namespace);

        if (r == null) {
            return false;
        }

        return r == rackId;
    }

    public void tendReset() {
        referenceCount = 0;
        partitionChanged = false;
        rebalanceChanged = false;
    }

    public final void validateErrorCount() {
        if (! errorRateWithinLimit()) {
            throw new AerospikeException.Backoff(ResultCode.MAX_ERROR_RATE);
        }
    }

    public final boolean errorRateWithinLimit() {
        return cluster.def.maxErrorRate <= 0 || errorRateCount.get() <= cluster.def.maxErrorRate;
    }

    public final void incrErrorRate() {
        if (cluster.def.maxErrorRate > 0) {
            errorRateCount.getAndIncrement();
        }
    }

    public final void resetErrorRate() {
        if (isErrorRateValid()) {
            errorRateCount.set(0);
            // Error rate limit was not breached. Next error rate trigger is doubled up to a max of cluster maxErrorRate
            maxErrorRate = Math.min(maxErrorRate * 2, cluster.def.maxErrorRate);
        }
        else {
            errorRateCount.set(0);
            // Error rate limit was breached. Next error rate trigger is half.
            if (maxErrorRate >= 2) {
                maxErrorRate /= 2;
            }
            else {
                maxErrorRate = 1;
            }
        }
    }

    public final int getErrorRate() {
        return errorRateCount.get();
    }

    /**
     * Increment connection open failure count. If the error is retryable, multiple errors per
     * transaction may occur. For internal use only.
     */
    public void addConnOpenFailure() {
        if (cluster.isMetricsOperationalEnabled()) {
            connOpenFailures.increment();
        }
    }

    /**
     * Return connection open failure count. The value is cumulative and not reset per metrics interval.
     */
    public long getConnOpenFailure() {
        return connOpenFailures.sum();
    }

    /**
     * Increment connection authorization failure count. If the error is retryable, multiple errors per
     * transaction may occur. For internal use only.
     */
    public void addConnAuthFailure() {
        if (cluster.isMetricsOperationalEnabled()) {
            connAuthFailures.increment();
        }
    }

    /**
     * Return connection authorization failure count. The value is cumulative and not reset per metrics interval.
     */
    public long getConnAuthFailure() {
        return connAuthFailures.sum();
    }

    /**
     * Increment TLS handshake failure count. If the error is retryable, multiple errors per
     * transaction may occur. For internal use only.
     */
    public void addTlsHandshakeFailures() {
        if (cluster.isMetricsOperationalEnabled()) {
            tlsHandshakeFailures.increment();
        }
    }

    /**
     * Return TLS handshake failure count. The value is cumulative and not reset per metrics interval.
     */
    public long getTlsHandshakeFailures() {
        return tlsHandshakeFailures.sum();
    }

    /**
     * Increment connection pool exhausted count. For internal use only.
     */
    public void addPoolExhausted() {
        if (cluster.isMetricsOperationalEnabled()) {
            poolExhausted.increment();
        }
    }

    /**
     * Return connection pool exhausted count. The value is cumulative and not reset per metrics interval.
     */
    public long getPoolExhausted() {
        return poolExhausted.sum();
    }

    /**
     * Increment connection close error count. For internal use only.
     */
    public void addConnsClosedError() {
        if (cluster.isMetricsOperationalEnabled()) {
            connsClosedError.increment();
        }
    }

    /**
     * Return connection close error count. The value is cumulative and not reset per metrics interval.
     */
    public long getConnsClosedError() {
        return connsClosedError.sum();
    }

    /**
     * Increment idle connections closed count. For internal use only.
     */
    public void addConnsClosedIdle() {
        if (cluster.isMetricsOperationalEnabled()) {
            connsClosedIdle.increment();
        }
    }

    /**
     * Return idle connections closed count. The value is cumulative and not reset per metrics interval.
     */
    public long getConnsClosedIdle() {
        return connsClosedIdle.sum();
    }

    /**
     * Increment connections closed by pool shrink count. For internal use only.
     */
    public void addConnsClosedPoolShrink() {
        if (cluster.isMetricsOperationalEnabled()) {
            connsClosedPoolShrink.increment();
        }
    }

    /**
     * Return connections closed by pool shrink count. The value is cumulative and not reset per metrics interval.
     */
    public long getConnsClosedPoolShrink() {
        return connsClosedPoolShrink.sum();
    }

    /**
     * Increment connections closed by pool shrink count. For internal use only.
     */
    public void addConnsClosedNodeRemoved() {
        if (cluster.isMetricsOperationalEnabled()) {
            connsClosedNodeRemoved.increment();
        }
    }

    /**
     * Return connections closed by node removal count. The value is cumulative and not reset per metrics interval.
     */
    public long getConnsClosedNodeRemoved() {
        return connsClosedNodeRemoved.sum();
    }

    /**
     * Increment transaction error count. If the error is retryable, multiple errors per
     * transaction may occur. For internal use only.
     */
    public void addError(String namespace) {
        if (cluster.isMetricsOperationalEnabled()) {
            metrics.errorCounter.increment(namespace);
        }
    }

    /**
     * Return error count by namespace. The value is cumulative and not reset per metrics interval.
     */
    public long getErrorCount(String namespace) {
        return (metrics != null)? metrics.errorCounter.getCountByNS(namespace) : 0;
    }

    /**
     * Increment client timeout count. If the timeout is retryable (ie socketTimeout),
     * multiple timeouts per transaction may occur. For internal use only.
     */
    public void addClientTimeout(String namespace) {
        if (cluster.isMetricsOperationalEnabled()) {
            metrics.clientTimeoutCounter.increment(namespace);
        }
    }

    /**
     * Return client timeout count. The value is cumulative and not reset per metrics interval.
     */
    public long getClientTimeoutCount(String namespace) {
        return (metrics != null)? metrics.clientTimeoutCounter.getCountByNS(namespace) : 0;
    }

    /**
     * Increment server timeout count. For internal use only.
     */
    public void addServerTimeout(String namespace) {
        if (cluster.isMetricsOperationalEnabled()) {
            metrics.serverTimeoutCounter.increment(namespace);
        }
    }

    /**
     * Return server timeout count. The value is cumulative and not reset per metrics interval.
     */
    public long getServerTimeoutCount(String namespace) {
        return (metrics != null)? metrics.serverTimeoutCounter.getCountByNS(namespace) : 0;
    }

    /**
     * Increment the key busy counter. For internal use only.
     */
    public void addKeyBusy(String namespace) {
        if (cluster.isMetricsOperationalEnabled()) {
            metrics.keyBusyCounter.increment(namespace);
        }
    }

    /**
     * Return key busy count for a given namespace. The value is cumulative and not reset per metrics interval.
     */
    public long getKeyBusyCount(String namespace) {
        return (metrics != null)? metrics.keyBusyCounter.getCountByNS(namespace) : 0;
    }

    /**
     * Increment record too big error counter. For internal use only.
     */
    public void addRecordTooBig(String namespace) {
        if (cluster.isMetricsOperationalEnabled()) {
            metrics.recordTooBigCounter.increment(namespace);
        }
    }

    /**
     * Return record too big error counter for a given namespace.
     * The value is cumulative and not reset per metrics interval.
     */
    public long getRecordTooBig(String namespace) {
        return (metrics != null)? metrics.recordTooBigCounter.getCountByNS(namespace) : 0;
    }

    /**
     * Increment device overload error counter. For internal use only.
     */
    public void addDeviceOverload(String namespace) {
        if (cluster.isMetricsOperationalEnabled()) {
            metrics.deviceOverloadCounter.increment(namespace);
        }
    }

    /**
     * Return device overload error counter for a given namespace.
     * The value is cumulative and not reset per metrics interval.
     */
    public long getDeviceOverload(String namespace) {
        return (metrics != null)? metrics.deviceOverloadCounter.getCountByNS(namespace) : 0;
    }

    /**
     * Add to the count of bytes sent to the node. For internal use only.
     */
    public void addBytesOut(String namespace, long count) {
        if (cluster.isMetricsOperationalEnabled()) {
            metrics.bytesOutCounter.increment(namespace, count);
        }
    }

    /**
     * Return count of bytes out by namespace. The value is cumulative and not reset per metrics interval.
     */
    public long getBytesOut(String namespace) {
        return (metrics != null)? metrics.bytesOutCounter.getCountByNS(namespace) : 0;
    }

    /**
     * Add to the count of bytes received from the node. For internal use only.
     */
    public void addBytesIn(String namespace, long count) {
        if (cluster.isMetricsOperationalEnabled()) {
            metrics.bytesInCounter.increment(namespace, count);
        }
    }

    /**
     * Return count of bytes in by namespace. The value is cumulative and not reset per metrics interval.
     */
    public long getBytesIn(String namespace) {
        return (metrics != null)? metrics.bytesInCounter.getCountByNS(namespace) : 0;
    }

    /**
     * Add elapsed time in nanoseconds to latency buckets corresponding to latency type.
     * For internal use only.
     */
    public final void addLatency(String namespace, LatencyType type, long elapsed) {
        if (cluster.isMetricsOperationalEnabled()) {
            metrics.addLatency(namespace, type, elapsed);
        }
    }

    public final NodeMetrics getMetrics() {
        return metrics;
    }

    public final void enableMetrics(MetricsSettings settings) {
        metrics = new NodeMetrics(settings);
    }

    private boolean isErrorRateValid() {
        return this.errorRateCount.get() <= this.maxErrorRate;
    }

    /**
     * Return server node IP address and port.
     */
    public final Host getHost() {
        return host;
    }

    /**
     * Return whether node is currently active.
     */
    public final boolean isActive() {
        return active;
    }

    /**
     * Return server node name.
     */
    public final String getName() {
        return name;
    }

    /**
     * Return node IP address.
     */
    public final InetSocketAddress getAddress() {
        return address;
    }

    /**
     * Return node session token.
     */
    public final byte[] getSessionToken() {
        return sessionToken;
    }

    /**
     * Return current generation of cluster peers.
     */
    public final int getPeersGeneration() {
        return peersGeneration;
    }

    /**
     * Return current peers count.
     */
    public int getPeersCount() {
        return peersCount;
    }

    public void setPeersCount(int peersCount) {
        this.peersCount = peersCount;
    }

    /**
     * Return current generation of partition maps.
     */
    public final int getPartitionGeneration() {
        return partitionGeneration;
    }

    /**
     * Return if partition has changed.
     */
    public final boolean isPartitionChanged() {
        return partitionChanged;
    }

    /**
     * Reset partition generation which forces partitions to be read in the next cluster tend.
     */
    public final void resetPartitionGeneration() {
        partitionGeneration = -1;
    }

    /**
     * Return current generation of racks.
     */
    public final int getRebalanceGeneration() {
        return rebalanceGeneration;
    }

    /**
     * Return if rack re-balance is needed.
     */
    public boolean isRebalanceChanged() {
        return rebalanceChanged;
    }

    /**
     * Return this node's build version
     */
    public Version getVersion() {
        return version;
    }

    /**
     * Return tend reference count.
     */
    public int getReferenceCount() {
        return referenceCount;
    }

    /**
     * Return tend failure count.
     */
    public int getFailures() {
        return failures;
    }

    @Override
    public final String toString() {
        return name + ' ' + host;
    }

    @Override
    public final int hashCode() {
        return name.hashCode();
    }

    @Override
    public final boolean equals(Object obj) {
        Node other = (Node) obj;
        return this.name.equals(other.name);
    }

    /**
     * Close all socket connections.
     */
    public final void close() {
         // Mark node invalid.
        active = false;

        // Close tend connection after making reference copy.
        Connection conn = tendConnection;
        conn.close();

        // Close synchronous connections.
        for (Pool pool : connectionPools) {
            while ((conn = pool.poll()) != null) {
                conn.close();
                addConnsClosedNodeRemoved();
            }
        }
    }


}
