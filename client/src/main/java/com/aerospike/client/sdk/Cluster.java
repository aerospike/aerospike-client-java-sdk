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
import java.net.InetAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.aerospike.client.sdk.discovery.AddressTranslator;
import com.aerospike.client.sdk.discovery.AwsEc2TagSeedCandidateProvider;
import com.aerospike.client.sdk.discovery.DiscoverySettings;
import com.aerospike.client.sdk.discovery.DnsSeedCandidateProvider;
import com.aerospike.client.sdk.discovery.PassThroughAddressTranslator;
import com.aerospike.client.sdk.discovery.PortMapAddressTranslator;
import com.aerospike.client.sdk.discovery.SeedCandidateProvider;
import com.aerospike.client.sdk.discovery.StaticDiscoveryConfig;
import com.aerospike.client.sdk.discovery.StaticMapAddressTranslator;
import com.aerospike.client.sdk.discovery.StaticSeedCandidateProvider;
import com.aerospike.client.sdk.discovery.StaticTranslationConfig;
import com.aerospike.client.sdk.discovery.TranslationSettings;
import com.aerospike.client.sdk.metrics.Histogram;
import com.aerospike.client.sdk.metrics.IMetricsExporter;
import com.aerospike.client.sdk.metrics.LatencyType;
import com.aerospike.client.sdk.metrics.MetricsExporterType;
import com.aerospike.client.sdk.metrics.MetricsExtended;
import com.aerospike.client.sdk.metrics.MetricsSampler;
import com.aerospike.client.sdk.metrics.MetricsSettings;
import com.aerospike.client.sdk.metrics.MetricsSnapshot;
import com.aerospike.client.sdk.metrics.MetricsWriter;
import com.aerospike.client.sdk.metrics.NodeMetricsSnapshot;
import com.aerospike.client.sdk.policy.Behavior;
import com.aerospike.client.sdk.tend.ClusterTend;
import com.aerospike.client.sdk.tend.ConnectionRecover;
import com.aerospike.client.sdk.tend.Partitions;
import com.aerospike.client.sdk.tend.SeedRefresher;
import com.aerospike.client.sdk.util.Util;
import com.aerospike.client.sdk.util.Version;

/**
 * Represents a connection to an Aerospike cluster.
 *
 * <p>This class manages the lifecycle of a connection to an Aerospike cluster,
 * including the underlying client and record mapping factory.
 * It implements {@link Closeable} to ensure proper resource cleanup.</p>
 *
 * <p>Example usage:</p>
 * <pre>{@code
 * try (Cluster cluster = new ClusterDefinition("localhost", 3100).connect()) {
 *     Session session = cluster.createSession(Behavior.DEFAULT);
 *     // Use the session for database operations...
 * }
 * }</pre>
 *
 * @see ClusterDefinition
 * @see Session
 * @see Behavior
 */
public class Cluster implements Closeable {
    public static final String CONTEXT = "aerospike.cluster";
    private static final Logger log = LoggerFactory.getLogger(Loggers.TEND);
    private static final Logger logMetrics = LoggerFactory.getLogger(Loggers.METRICS);

    ClusterDefinition def;
    ClusterTend tend;
    volatile Node[] nodes;
    volatile HashMap<String,Partitions> partitionMap;
    private final CopyOnWriteArrayList<NodeMetricsSnapshot> nodesDeparted;
    private final ThreadFactory threadFactory;
    private final LongAdder commandCount;
    private final LongAdder pointCount;       // feature.shape.point
    private final LongAdder batchCount;       // feature.shape.batch
    private final LongAdder queryCount;       // feature.shape.query
    private final LongAdder objectMappingReadCount;  // feature.object_mapping.read
    private final LongAdder objectMappingWriteCount; // feature.object_mapping.writer
    private final LongAdder objectMappingBatchCount; // feature.batch.mixed
    private final LongAdder blockingCount;    // feature.api.blocking
    private final LongAdder deferredCount;    // feature.api.deferred
    private final LongAdder backgroundCount;  // feature.api.background
    private final LongAdder aelFilterCount;   // feature.filter.ael
    private final LongAdder expFilterCount;   // feature.filter.exp
    private final LongAdder aelOperateCount;  // feature.operate.ael
    private final LongAdder expOperateCount;  // feature.operate.exp
    private final LongAdder transactionCount; // feature.transaction
    private final LongAdder paginationCount;  // feature.query.partition_filter
    private final LongAdder udfCount;         // feature.udf.record
    private final LongAdder queryUdfCount;    // feature.background.udf
    private final LongAdder queryOperateCount;// feature.background.operate
    private final LongAdder indexUsageCount;  // feature.admin.index
    private final LongAdder truncateCount;    // feature.admin.truncate
    private final LongAdder retryCount;
    private final LongAdder connOpenFailures;     // cluster.validation.connection.open.failure
    private final LongAdder connAuthFailures;     // cluster.validation.connection.auth.failure
    private final LongAdder tlsHandshakeFailures; // cluster.validation.connection.tls.handshake.failure
    private final LongAdder batchPartialFailures; // batch.partial_failure
    private final AtomicInteger nodeIndex;
    private final AtomicInteger replicaIndex;
    private final AtomicBoolean closed;
    private final AtomicBoolean singleNodeBatchReadsWarned;
    private RecordMappingFactory recordMappingFactory = null;
    private volatile SystemSettings effectiveSystemSettings = SystemSettings.DEFAULT;
    private volatile SeedRefresher seedRefresher;
    private final Object seedLock = new Object();
    private final Map<String,InetAddress> validAddresses = new ConcurrentHashMap<>();
    private MetricsSettings metricsSettings;
    private final Object metricsLock = new Object();
    private final ReentrantLock metricsSleepLock = new ReentrantLock();
    private final Condition metricsSleepCondition = metricsSleepLock.newCondition();
    private volatile Thread metricsThread;
    private List<IMetricsExporter> metricsExporters;
    private int metricsRange;
    private int metricsThreshold;
    private Histogram histogram;
    private Version serverVersion;
    private boolean serverVersionGE8;
    private boolean serverVersionGE812;
    private boolean serverVersionGE82;
    private boolean serverVersionGE821;
    private volatile boolean allNodesSupportVector = true; // TODO Delete
    private boolean metricsEnabled;
    private boolean metricsOperationalEnabled;
    private boolean metricsUsageEnabled;

    Cluster(ClusterDefinition def, SystemSettings effectiveSettings) {
        this.def = def;
        nodes = new Node[0];
        partitionMap = new HashMap<String,Partitions>();
        nodesDeparted = new CopyOnWriteArrayList<>();
        threadFactory = Thread.ofVirtual().name("Aerospike-", 0L).factory();
        commandCount = new LongAdder();
        pointCount = new LongAdder();
        batchCount = new LongAdder();
        queryCount = new LongAdder();
        objectMappingReadCount = new LongAdder();
        objectMappingWriteCount = new LongAdder();
        objectMappingBatchCount = new LongAdder();
        blockingCount = new LongAdder();
        deferredCount = new LongAdder();
        backgroundCount = new LongAdder();
        aelFilterCount = new LongAdder();
        expFilterCount = new LongAdder();
        aelOperateCount = new LongAdder();
        expOperateCount = new LongAdder();
        transactionCount = new LongAdder();
        retryCount = new LongAdder();
        connOpenFailures = new LongAdder();
        connAuthFailures = new LongAdder();
        tlsHandshakeFailures = new LongAdder();
        batchPartialFailures = new LongAdder();
        paginationCount = new LongAdder();
        udfCount = new LongAdder();
        queryUdfCount = new LongAdder();
        queryOperateCount = new LongAdder();
        indexUsageCount = new LongAdder();
        truncateCount = new LongAdder();
        nodeIndex = new AtomicInteger();
        replicaIndex = new AtomicInteger();
        closed = new AtomicBoolean();
        singleNodeBatchReadsWarned = new AtomicBoolean();

        try {
            applySystemSettings(effectiveSettings);

            Host[] seeds = seedRefresher.discover();

            // Default TLS names when TLS enabled.
            if (def.isTlsEnabled()) {
                seeds = defaultTlsNames(seeds);
            }

            seedRefresher.start();

            tend = new ClusterTend(this, seeds);

            if (def.forceSingleNode) {
                forceSingleNode();
            }
            else {
                tend.runThread();
            }
        }
        catch (Throwable t) {
            // applySystemSettings() cleans up its own refresher or provider and leaves
            // seedRefresher null when it fails.
            if (seedRefresher != null) {
                seedRefresher.abort();
            }

            if (tend != null) {
                tend.closeTranslator();
            }
            else {
                // Failed before ClusterTend, which owns the translator, was created.
                ClusterTend.closeTranslator(def.getAddressTranslator(), def);
            }
            throw t;
        }
    }

    /**
     * Gets an executor service for running tasks using virtual threads.
     *
     * <p>This method returns a new executor service that creates a new virtual thread
     * for each submitted task. The executor uses the cluster's thread factory which
     * creates threads with names prefixed with "Aerospike-".</p>
     *
     * @return an ExecutorService that creates a new virtual thread per task
     */
    public ExecutorService getExecutorService() {
        return Executors.newThreadPerTaskExecutor(threadFactory);
    }

    /**
     * Starts a new virtual thread to execute the given runnable.
     *
     * <p>This is a convenience method for creating and starting a virtual thread
     * using the cluster's thread factory. The thread will be named with the
     * "Aerospike-" prefix.</p>
     *
     * @param runnable the runnable to execute in the new thread
     */
    public void startVirtualThread(Runnable runnable) {
        threadFactory.newThread(runnable).start();
    }

    /**
     * Sets the record mapping factory for this cluster.
     *
     * <p>The record mapping factory is responsible for providing mappers that
     * convert between Aerospike records and Java objects. This enables automatic
     * object serialization/deserialization when working with typed datasets.</p>
     *
     * <p>Pass {@code null} to clear a previously installed factory. {@link Session#getMapper(Class)}
     * and typed mapping APIs treat a missing factory as an error.</p>
     *
     * @param factory the record mapping factory to use, or {@code null} to clear it
     * @return this Cluster for method chaining
     * @see RecordMappingFactory
     * @see DefaultRecordMappingFactory
     * @see Session#getMapper(Class)
     */
    public Cluster setRecordMappingFactory(RecordMappingFactory factory) {
        this.recordMappingFactory = factory;
        return this;
    }

    /**
     * Creates a new session with the specified behavior.
     *
     * <p>A session represents a logical connection to the cluster with specific
     * behavior settings that control how operations are performed (timeouts,
     * retry policies, consistency levels, etc.).</p>
     *
     * @param behavior the behavior configuration for the session
     * @return a new Session instance
     * @see Session
     * @see Behavior
     */
    public Session createSession(Behavior behavior) {
        return new Session(this, behavior);
    }

    /**
     * Creates a new session of a custom type using the provided {@link SessionExtension}.
     *
     * <p>The extension is responsible for constructing the session subtype. The return type
     * is inferred from the extension's type parameter, providing compile-time safety.</p>
     *
     * <p>Example:</p>
     * <pre>{@code
     * MappingSession session = cluster.createSession(behavior, mappingExtension);
     * }</pre>
     *
     * @param <S>       the concrete session type
     * @param behavior  the behavior configuration for the session
     * @param extension the session extension that creates the session subtype
     * @return a new session instance of type {@code S}
     * @see SessionExtension
     */
    public <S extends Session> S createSession(Behavior behavior, SessionExtension<S> extension) {
        return extension.create(this, behavior);
    }

    /**
     * Gets the current record mapping factory.
     *
     * <p>May be {@code null} if {@link #setRecordMappingFactory(RecordMappingFactory)} has not been
     * called, or was called with {@code null}. {@link Session#getMapper(Class)} treats a missing
     * factory as an error.</p>
     *
     * @return the current record mapping factory, or {@code null} if none is set
     * @see RecordMappingFactory
     * @see Session#getMapper(Class)
     */
    public RecordMappingFactory getRecordMappingFactory() {
        return recordMappingFactory;
    }

    /**
     * Checks if the cluster connection is currently active.
     *
     * @return true if the connection is active, false otherwise
     */
    public boolean isConnected() {
        // Must copy array reference for copy on write semantics to work.
        Node[] nodeArray = nodes;

        if (nodeArray.length > 0 && tend.isActive()) {
            // Even though nodes exist, they may not be currently responding.  Check further.
            for (Node node : nodeArray) {
                // Mark connected if any node is active and cluster tend consecutive info request
                // failures are less than 5.
                if (node.active && node.failures < 5) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Gets the cluster definition used to create this cluster connection.
     *
     * <p>The cluster definition contains the configuration settings that were
     * used to establish the connection, including seed hosts, connection pool
     * settings, and other cluster-specific parameters.</p>
     *
     * @return the ClusterDefinition instance for this cluster
     * @see ClusterDefinition
     */
    public ClusterDefinition getClusterDefinition() {
        return def;
    }

    /**
     * Return cluster tend instance.
     */
    public ClusterTend getClusterTend() {
        return tend;
    }

    /**
     * Gets the cluster name.
     *
     * <p>This may be the name provided via {@code validateClusterName()}, or the
     * name discovered from the server if none was provided.</p>
     *
     * @return the cluster name, or null if not specified and not yet discovered
     */
    public String getClusterName() {
        return def.clusterName;
    }

    /**
     * Gets the effective system settings for this cluster.
     *
     * @return the current effective system settings
     */
    public SystemSettings getSystemSettings() {
        return effectiveSystemSettings;
    }

    /**
     * Applies system settings to this cluster. Called by the constructor and by
     * {@link SystemSettingsRegistry} when settings are updated.
     *
     * <p>Every step that can fail (building the seed candidate provider, validating the discovery
     * settings and, on an update, the first refresh of a new provider) runs before any setting is
     * changed. A rejected update throws and leaves the cluster running with its previous settings
     * and seed refresher. On an update that changes the discovery settings, the new refresher is
     * started and its seeds published before the old refresher is closed.</p>
     *
     * <p><b>Note:</b> This is an internal method and should not be called directly.
     * System settings are automatically managed by the registry.</p>
     *
     * @param settings the system settings to apply
     */
    void applySystemSettings(SystemSettings settings) {
        if (settings == null) {
            return;
        }

        //System.out.println("FINAL SYSTEM SETTINGS=" + settings.toString());

        // The constructor discovers and starts its refresher itself, after ClusterTend exists.
        boolean update = seedRefresher != null;
        int tendInterval = (settings.getTendInterval() != null)?
            (int)settings.getTendInterval().toMillis() : def.tendInterval;
        DiscoverySettings ds = settings.getDiscovery();
        SeedCandidateProvider provider = null;
        SeedRefresher refresher = null;
        Host[] seeds = null;

        Duration checkoutIdle = settings.getMaximumSocketIdleTimeOnCheckout();

        if (checkoutIdle != null && checkoutIdle.isNegative()) {
            throw new AerospikeException("Invalid maximumSocketIdleTimeOnCheckout: " + checkoutIdle +
                ". Must be >= 0");
        }

        // The address translator and the services list are chosen when the cluster is created.
        TranslationSettings ts = settings.getTranslation();
        AddressTranslator translator = update ? null : createTranslator(ts);

        try {
            if (! update || ! ds.equals(effectiveSystemSettings.getDiscovery())) {
                provider = createSeedProvider(ds);
                refresher = new SeedRefresher(provider, def, ds, def.getHosts(), this::setSeeds);
                refresher.validate(tendInterval);

                if (update) {
                    seeds = refresher.discover();

                    if (def.isTlsEnabled()) {
                        seeds = defaultTlsNames(seeds);
                    }
                    refresher.start();
                }
            }
            else {
                // Same discovery settings, but the tend mode refresh schedule depends on the
                // tend interval.
                seedRefresher.validate(tendInterval);
            }
        }
        catch (Throwable t) {
            if (refresher != null) {
                refresher.abort();
            }
            else if (provider != null) {
                SeedRefresher.closeProvider(provider);
            }
            throw t;
        }

        // Nothing below rejects the settings.
        if (settings.getMinimumConnectionsPerNode() != null) {
            setMinConnsPerNode(settings.getMinimumConnectionsPerNode());
        }

        if (settings.getMaximumConnectionsPerNode() != null) {
            setMaxConnsPerNode(settings.getMaximumConnectionsPerNode());
        }

        if (settings.getMaximumErrorsInErrorWindow() != null) {
            def.maxErrorRate = settings.getMaximumErrorsInErrorWindow();
        }

        if (settings.getNumTendIntervalsInErrorWindow() != null) {
            def.errorRateWindow = settings.getNumTendIntervalsInErrorWindow();
        }

        def.tendInterval = tendInterval;

        if (settings.getMaximumSocketIdleTime() != null) {
            def.maxSocketIdleNanosTrim = settings.getMaximumSocketIdleTime().toNanos();
        }

        if (settings.getMaximumSocketIdleTimeOnCheckout() != null) {
            def.maxSocketIdleNanosTran = settings.getMaximumSocketIdleTimeOnCheckout().toNanos();
        }

        def.translationOnMiss = ts.getOnMiss();

        if (! update) {
            if (translator != null) {
                def.addressTranslator = translator;
            }
            else if (! isEmpty(ts.getStaticMap())) {
                // A static_map without a provider is the ipMap.
                def.ipMap = ts.getStaticMap();
            }

            if (ts.getUseServicesAlternate() != null) {
                def.useServicesAlternate = ts.getUseServicesAlternate();
            }
        }

        if (refresher != null) {
            def.seedCandidateProvider = provider;
            replaceSeedRefresher(refresher, seeds);
        }

        this.effectiveSystemSettings = settings;

        if (log.isInfoEnabled()) {
            log.atInfo()
                .addKeyValue(Cluster.CONTEXT, def.clusterName)
                .log("System settings updated for cluster '" +
                    (def.clusterName != null ? def.clusterName : "(unnamed)") +
                    "'. Note: Settings will take effect on next connection.");
        }

        if (log.isDebugEnabled()) {
            log.atDebug()
                .addKeyValue(Cluster.CONTEXT, def.getClusterName())
                .log(
                    "\tMinConnsPerNode={};MaxConnsPerNode={};MaxErrorRate={};ErrorRateWindow={};TendInterval={}ms;MaxSocketIdleNanos={}ns",
                    this.def.minConnsPerNode,
                    this.def.maxConnsPerNode,
                    this.def.maxErrorRate,
                    this.def.errorRateWindow,
                    this.def.tendInterval,
                    this.def.maxSocketIdleNanosTrim
            );
        }

        // Metrics run last. A metrics failure is thrown with every other setting applied.
        if (settings.getMetrics() != null) {
            MetricsSettings metrics = settings.getMetrics();

            if (metrics.getEnabled()) {
                synchronized(metricsLock) {
                    enableMetricsInternal(metrics);
                }
            }
            else if (metricsEnabled) {
                synchronized(metricsLock) {
                    disableMetricsInternal();
                }
            }
        }
    }

    private SeedCandidateProvider createSeedProvider(DiscoverySettings ds) {
        String provider = ds.getProvider();

        if (provider.length() == 0 || provider.equals(StaticDiscoveryConfig.STATIC)) {
            return new StaticSeedCandidateProvider(def.getHosts());
        }

        if (provider.equals(StaticDiscoveryConfig.DNS)) {
            return new DnsSeedCandidateProvider(ds.getDns());
        }

        if (provider.equals(StaticDiscoveryConfig.AWS_TAGS)) {
            return new AwsEc2TagSeedCandidateProvider(ds.getAws());
        }

        Map<String,Function<Map<String,Object>,SeedCandidateProvider>> factories = ds.getProviderFactories();

        if (factories == null || ! factories.containsKey(provider)) {
            List<String> valid = new ArrayList<>(StaticDiscoveryConfig.PROVIDERS);

            if (factories != null) {
                valid.addAll(factories.keySet());
            }
            throw new AerospikeException("Invalid discovery provider '" + provider + "': valid values: " +
                String.join(", ", valid));
        }
        return buildSeedProvider(provider, ds.getOptions(), factories);
    }

    /**
     * Return the address translator selected by the translation system settings, or null when
     * they select none. With no provider, a port_map selects port-map, and a static_map is applied
     * as the ipMap, or selects static-map when a translator was set in code. A selected translator
     * replaces one set with {@link ClusterDefinition#addressTranslator}, as system settings take
     * priority over code.
     */
    private AddressTranslator createTranslator(TranslationSettings ts) {
        String provider = (ts.getProvider() != null)? ts.getProvider() : "";
        Map<String,String> staticMap = ts.getStaticMap();
        Map<String,String> portMap = ts.getPortMap();

        if (provider.isEmpty()) {
            if (! isEmpty(staticMap) && ! isEmpty(portMap)) {
                throw new AerospikeException("Invalid translation settings: static_map and port_map are both set. " +
                    "Set translation provider to " + StaticTranslationConfig.STATIC_MAP + " or " +
                    StaticTranslationConfig.PORT_MAP);
            }

            if (! isEmpty(portMap)) {
                provider = StaticTranslationConfig.PORT_MAP;
            }
            else if (! isEmpty(staticMap) && def.addressTranslator != null) {
                // The static_map must replace the translator set in code, which an ipMap would not.
                provider = StaticTranslationConfig.STATIC_MAP;
            }
            else {
                return null;
            }
        }

        AddressTranslator translator;

        switch (provider) {
        case StaticTranslationConfig.STATIC_MAP:
            ignoredMap("port_map", portMap, provider);
            translator = new StaticMapAddressTranslator(isEmpty(staticMap)? Map.of() : staticMap);
            break;

        case StaticTranslationConfig.PORT_MAP:
            ignoredMap("static_map", staticMap, provider);
            translator = new PortMapAddressTranslator(isEmpty(portMap)? Map.of() : portMap);
            break;

        case StaticTranslationConfig.PASS_THROUGH:
            ignoredMap("static_map", staticMap, provider);
            ignoredMap("port_map", portMap, provider);
            translator = PassThroughAddressTranslator.INSTANCE;
            break;

        default:
            throw new AerospikeException("Invalid translation provider '" + provider + "': valid values: " +
                String.join(", ", StaticTranslationConfig.PROVIDERS));
        }

        if (def.addressTranslator != null && log.isInfoEnabled()) {
            log.atInfo()
                .addKeyValue(Cluster.CONTEXT, def.getClusterName())
                .log("Address translator " + provider + " from the translation settings replaces the " +
                    "address translator set on the cluster definition");
        }
        return translator;
    }

    private void ignoredMap(String name, Map<String,String> map, String provider) {
        if (! isEmpty(map) && log.isWarnEnabled()) {
            log.atWarn()
                .addKeyValue(Cluster.CONTEXT, def.getClusterName())
                .log("Translation " + name + " is ignored: translation provider is " + provider);
        }
    }

    private static boolean isEmpty(Map<String,String> map) {
        return map == null || map.isEmpty();
    }

    /**
     * Install a new seed refresher. On an update, publish its first seeds and close the old one.
     * The tend thread calls the refresher only while holding {@link #seedLock}, so after the swap
     * it never calls the old refresher again. A cluster that closed during the update gets no
     * new refresher; it is aborted instead.
     */
    private void replaceSeedRefresher(SeedRefresher refresher, Host[] seeds) {
        SeedRefresher old;
        boolean installed;

        synchronized (seedLock) {
            installed = ! closed.get();
            old = seedRefresher;

            if (installed) {
                seedRefresher = refresher;
            }
        }

        if (! installed) {
            // close() has run, or will, against the refresher installed before this update.
            refresher.abort();
            return;
        }

        if (seeds != null) {
            setSeeds(seeds);
        }

        if (old != null) {
            old.close();
        }
    }

    private Host[] defaultTlsNames(Host[] hosts) {
        if (tlsNamesExist(hosts)) {
            return hosts;
        }

        String tlsName = def.tlsBuilder.getTlsName();
        Host[] newHosts = new Host[hosts.length];

        for (int i = 0; i < hosts.length; i++) {
            Host originalHost = hosts[i];

            // Only create new Host with TLS name if the existing host doesn't have one
            if (originalHost.tlsName == null) {
                newHosts[i] = new Host(originalHost.name, tlsName, originalHost.port);
            }
            else {
                // Keep the existing host as-is if it already has a TLS name
                newHosts[i] = originalHost;
            }
        }
        return newHosts;
    }

    private boolean tlsNamesExist(Host[] hosts) {
        for (Host host : hosts) {
            if (host.tlsName == null) {
                return false;
            }
        }
        return true;
    }

    public final void refreshSeedRefresher() {
        seedRefresher.requestRefresh();
    }

    public final void closeSeedRefresher() {
        currentSeedRefresher().close();
    }

    public final void tendSeedRefresher(int tendCount) {
        synchronized (seedLock) {
            seedRefresher.tend(tendCount, def.getTendInterval());
        }
    }

    private SeedRefresher currentSeedRefresher() {
        synchronized (seedLock) {
            return seedRefresher;
        }
    }

    final void setSeeds(Host[] hosts) {
        if (def.tlsBuilder != null) {
            hosts = defaultTlsNames(hosts);
        }
        tend.setSeeds(hosts);
    }

    private static <T> T buildSeedProvider(
        String name, Map<String,Object> options, Map<String,Function<Map<String,Object>,T>> factories
    ) {
        T instance;

        try {
            instance = factories.get(name).apply(options);
        }
        catch (Throwable e) {
            throw new AerospikeException("Invalid value '" + name + "': factory failed: " + e, e);
        }

        if (instance == null) {
            throw new AerospikeException("Invalid value '" + name + "': factory returned null");
        }
        return instance;
    }

    public final void enableMetrics(MetricsSettings settings) {
        if (def.isDynamicConfigEnabled && !metricsEnabled) {
            throw AerospikeException.toException(ResultCode.PARAMETER_ERROR,
                "Metrics can not be enabled via enableMetrics() when they are disabled by dynamic config.");
        }

        if (! settings.getEnabled()) {
            throw AerospikeException.toException(ResultCode.PARAMETER_ERROR,
                "Can't enable metrics when MetricsSettings.enabled is false");
        }

        synchronized(metricsLock) {
            enableMetricsInternal(settings);
        }
    }

    private void enableMetricsInternal(MetricsSettings settings) {
        if (metricsEnabled && metricsSettings != null && metricsSettings.equals(settings)) {
            return; // Metrics already enabled with the same settings.
        }

        if (metricsEnabled && metricsExporters != null) {
            for (IMetricsExporter exporter : metricsExporters) {
                if (exporter instanceof MetricsWriter mw) {
                    mw.onDisable();
                }
            }
        }

        List<IMetricsExporter> exporters;
        MetricsExporterType exporterType = settings.getExporterType();

        switch (exporterType) {
            default:
            case FILE: {
                String reportDir = settings.getReportDir();

                if (reportDir != null && !reportDir.isBlank()) {
                    IMetricsExporter exporter = new MetricsWriter(settings);
                    exporters = List.of(exporter);
                }
                else {
                    // Do not export.
                    exporters = null;

                    if (log.isWarnEnabled()) {
                        log.atWarn()
                            .addKeyValue(Cluster.CONTEXT, def.getClusterName())
                            .log("Metrics FILE exporter chosen, but reportDir is empty. Snapshots are not exported.");
                    }
                }
                break;
            }

            case CUSTOM: {
                List<IMetricsExporter> list = settings.getExporters();

                if (list != null && list.size() > 0) {
                    // Shallow copy exporters.
                    exporters = new ArrayList<IMetricsExporter>(list);
                }
                else {
                    // Do not export.
                    exporters = null;

                    if (log.isWarnEnabled()) {
                        log.atWarn()
                            .addKeyValue(Cluster.CONTEXT, def.getClusterName())
                            .log("Metrics CUSTOM exporter chosen, but no exporters were defined. Snapshots are not exported.");
                    }
                }
                break;
            }

            case NONE: {
                // Do not export. No need to log warning when NONE is explicitly chosen.
                exporters = null;
                break;
            }
        }

        this.metricsExporters = exporters;
        this.metricsSettings = settings;

        MetricsExtended me = settings.getExtended();

        if (me.getOperational().getEnabled()) {
            Node[] nodeArray = nodes;

            for (Node node : nodeArray) {
                node.enableMetrics(settings);
            }

            histogram = new Histogram(me.getOperational());
        }

        this.metricsEnabled = true;
        this.metricsOperationalEnabled = me.getOperational().getEnabled();
        this.metricsUsageEnabled = me.getUsage().getEnabled();

        MetricsSampler ms = me.getOperational().getSampler();
        this.metricsRange = ms.getRange();
        this.metricsThreshold = ms.getThreshold();

        // Start metrics thread if not already running. If metrics are re-enabled with
        // new settings, the running thread picks up the new interval on its next cycle.
        if (metricsThread == null) {
            startMetricsThread();
        }

        if (logMetrics.isInfoEnabled()) {
            logMetrics.info("Metrics enabled.");
        }
    }

    public final void disableMetrics() {
        if (def.isDynamicConfigEnabled && metricsEnabled) {
            throw AerospikeException.toException(ResultCode.PARAMETER_ERROR,
                "Metrics can not be disabled via disableMetrics() when they are enabled by dynamic config.");
        }

        synchronized(metricsLock) {
            disableMetricsInternal();
        }
    }

    private void disableMetricsInternal() {
        if (metricsEnabled) {
            metricsEnabled = false;
            metricsOperationalEnabled = false;
            metricsUsageEnabled = false;

            stopMetricsThread();

            // Flush final metrics.
            metricsExport();

            // Call onDisable() for default MetricsWriter only.
            if (metricsExporters != null) {
                for (IMetricsExporter exporter : metricsExporters) {
                    if (exporter instanceof MetricsWriter mw) {
                        mw.onDisable();
                    }
                }
            }

            if (log.isInfoEnabled()) {
                log.atInfo()
                    .addKeyValue(Cluster.CONTEXT, def.clusterName)
                    .log("Metrics disabled");
            }
        }
    }

    /**
     * Return the current metrics snapshot.
     */
    public final MetricsSnapshot getMetricsSnapshot() {
        return new MetricsSnapshot(this, metricsSettings);
    }

    /**
     * Return if extended metrics is enabled.
     */
    public boolean isMetricsOperationalEnabled() {
        return metricsOperationalEnabled;
    }

    /**
     * Return if command metrics should be captured.
     */
    public boolean isLatencyEnabled() {
        if (!metricsOperationalEnabled || metricsThreshold <= 0) {
            return false;
        }

        int range = metricsRange;

        if (metricsThreshold >= range) {
            // Sample every command. No need for a random draw.
            return true;
        }

        // ThreadLocalRandom stores its seed directly in the Thread object, so there is no
        // contention across threads (unlike a shared java.util.Random, which CASes an
        // AtomicLong) and no ThreadLocal map lookup or per-thread allocation (unlike a
        // ThreadLocal<RandomShift>, which is costly with short-lived virtual threads).
        // nextInt(bound) returns a non-negative, unbiased value in [0, range).
        return ThreadLocalRandom.current().nextInt(range) < metricsThreshold;
    }

    /**
     * Add command latency. For internal use only.
     */
    public void addLatency(LatencyType type, long elapsedNanos) {
        histogram.addLatency(type, elapsedNanos);
    }

    /**
     * Return latency histogram for all latency types.
     */
    public Histogram getHistogram() {
        return histogram;
    }

    /**
     * Gets a random active node from the cluster.
     *
     * <p>This method selects an active node using a round-robin approach based on
     * an internal counter. It iterates through the available nodes to find one that
     * is currently active.</p>
     *
     * @return an active Node from the cluster
     * @throws AerospikeException.InvalidNode if the cluster is empty or no active
     *         nodes are available
     */
    public final Node getRandomNode() throws AerospikeException.InvalidNode {
        // Must copy array reference for copy on write semantics to work.
        Node[] nodeArray = nodes;

        if (nodeArray.length > 0) {
            int index = Math.abs(nodeIndex.getAndIncrement() % nodeArray.length);

            for (int i = 0; i < nodeArray.length; i++) {
                Node node = nodeArray[index];

                if (node.isActive()) {
                    return node;
                }
                index++;
                index %= nodeArray.length;
            }
        }
        throw new AerospikeException.InvalidNode("Cluster is empty");
    }

    /**
     * Gets a copy of the current array of nodes in the cluster.
     *
     * <p>The returned array is a snapshot of the nodes at the time of the call.
     * The cluster may update its node list asynchronously, so the returned array
     * may not reflect the current state of the cluster.</p>
     *
     * @return an array of Node objects representing the current cluster nodes
     */
    public final Node[] getNodes() {
        // Must copy array reference for copy on write semantics to work.
        Node[] nodeArray = nodes;
        return nodeArray;
    }

    /**
     * Validates that the cluster has at least one node available.
     *
     * <p>This method checks if the cluster has any nodes and throws an exception
     * if the cluster is empty. It returns a snapshot of the current node array
     * if validation succeeds.</p>
     *
     * @return an array of Node objects representing the current cluster nodes
     * @throws AerospikeException with ResultCode.SERVER_NOT_AVAILABLE if the
     *         cluster is empty
     */
    public final Node[] validateNodes() {
        // Must copy array reference for copy on write semantics to work.
        Node[] nodeArray = nodes;

        if (nodeArray.length == 0) {
            throw AerospikeException.toException(ResultCode.SERVER_NOT_AVAILABLE, "Cluster is empty");
        }
        return nodeArray;
    }

    /**
     * Gets a node by its name.
     *
     * <p>This method searches for a node in the cluster with the specified name
     * and returns it if found. If no node with the given name exists, an exception
     * is thrown.</p>
     *
     * @param nodeName the name of the node to retrieve
     * @return the Node with the specified name
     * @throws AerospikeException.InvalidNode if no node with the given name exists
     */
    public final Node getNode(String nodeName) throws AerospikeException.InvalidNode {
        Node node = findNode(nodeName);

        if (node == null) {
            throw new AerospikeException.InvalidNode("Invalid node name: " + nodeName);
        }
        return node;
    }

    protected final Node findNode(String nodeName) {
        // Must copy array reference for copy on write semantics to work.
        Node[] nodeArray = nodes;

        for (Node node : nodeArray) {
            if (node.getName().equals(nodeName)) {
                return node;
            }
        }
        return null;
    }

    /**
     * Gets the partition map for all namespaces in the cluster.
     *
     * <p>The partition map contains information about how data is partitioned
     * across nodes in the cluster for each namespace. This information is used
     * for routing operations to the correct nodes.</p>
     *
     * @return a map from namespace names to their Partitions objects
     * @see Partitions
     */
    public final HashMap<String,Partitions> getPartitionMap() {
        return partitionMap;
    }

    /**
     * Return address from host. For internal use only.
     */
    public InetAddress getValidAddress(Host host) {
        return validAddresses.get(host.name + ':' + host.port);
    }

    /**
     * Set address for host. For internal use only.
     */
    public void setValidAddress(Host host, InetAddress address) {
        validAddresses.put(host.name + ':' + host.port, address);
    }

    /**
     * Recovers a connection that has failed or become invalid.
     *
     * <p>This method is used internally to recover connections that have encountered
     * errors. The connection recovery process attempts to re-establish the connection
     * and restore it to a usable state.</p>
     *
     * @param cs the ConnectionRecover object containing connection recovery information
     * @see ConnectionRecover
     */
    public final void recoverConnection(ConnectionRecover cs) {
        tend.recoverConnection(cs);
    }

    private void setMinConnsPerNode(int min) {
        def.minConnsPerNode = min;

        Node[] nodeArray = nodes;

        for (Node node : nodeArray) {
            node.setMinConnections(min);
        }
    }

    private final void setMaxConnsPerNode(int max) {
        def.maxConnsPerNode = max;

        Node[] nodeArray = nodes;

        for (Node node : nodeArray) {
            node.setMaxConnections(max);
        }
    }

    private void forceSingleNode() {
        // Communicate with the first seed node only.
        // Do not run cluster tend thread.
        // For testing purposes only.
        try {
            tend.forceSingleNode();
        }
        catch (Throwable e) {
            close();
            throw e;
        }
    }

    /**
     * Increments and returns the replica index.
     *
     * <p>This method is used internally to select replica nodes for operations.
     * The replica index is incremented atomically and used in a round-robin
     * fashion to distribute operations across available replicas.</p>
     *
     * @return the incremented replica index value
     */
    public final int incrReplicaIndex() {
        return replicaIndex.getAndIncrement();
    }

    /**
     * Return true the first time this is called for the cluster and false after that. Used to
     * log the allowSingleNodeBatchReads replica order warning once per cluster.
     */
    public final boolean firstSingleNodeBatchReadsWarning() {
        return singleNodeBatchReadsWarned.compareAndSet(false, true);
    }

    /**
     * Return command count. The value is cumulative and not reset per metrics interval.
     */
    public final long getCommandCount() {
        return commandCount.sum();
    }

    /**
     * Increment single key command count when usage metrics are enabled. For internal use only.
     */
    public final void addPointCount(boolean latencyEnabled) {
        if (metricsUsageEnabled) {
            pointCount.increment();
        }

        if (latencyEnabled) {
            commandCount.increment();
        }
    }

    /**
     * Return single key command count. The value is cumulative and not reset per metrics interval.
     */
    public final long getPointCount() {
        return pointCount.sum();
    }

    /**
     * Increment batch command count when usage metrics are enabled. For internal use only.
     */
    public final void addBatchCount(boolean latencyEnabled) {
        if (metricsUsageEnabled) {
            batchCount.increment();
        }

        if (latencyEnabled) {
            commandCount.increment();
        }
    }

    /**
     * Return batch command count. The value is cumulative and not reset per metrics interval.
     */
    public final long getBatchCount() {
        return batchCount.sum();
    }

    /**
     * Increment query command count when usage metrics are enabled. For internal use only.
     */
    public final void addQueryCount(boolean latencyEnabled) {
        if (metricsUsageEnabled) {
            queryCount.increment();
        }

        if (latencyEnabled) {
            commandCount.increment();
        }
    }

    /**
     * Return query command count. The value is cumulative and not reset per metrics interval.
     */
    public final long getQueryCount() {
        return queryCount.sum();
    }

    /**
     * Increment object mapper read command count when usage metrics are enabled. For internal use only.
     */
    public final void addObjectMapperReadCount() {
        if (metricsUsageEnabled) {
            objectMappingReadCount.increment();
        }
    }

    /**
     * Return object mapper read command count. The value is cumulative and not reset per metrics interval.
     */
    public final long getObjectMapperReadCount() {
        return objectMappingReadCount.sum();
    }

    /**
     * Increment object mapper write command count when usage metrics are enabled. For internal use only.
     */
    public final void addObjectMapperWriteCount() {
        if (metricsUsageEnabled) {
            objectMappingWriteCount.increment();
        }
    }

    /**
     * Return object mapper write command count. The value is cumulative and not reset per metrics interval.
     */
    public final long getObjectMapperWriteCount() {
        return objectMappingWriteCount.sum();
    }
    /**
     * Increment object mapper batch command count when usage metrics are enabled. For internal use only.
     */
    public final void addObjectMapperBatchCount() {
        if (metricsUsageEnabled) {
            objectMappingBatchCount.increment();
        }
    }

    /**
     * Return object mapper batch command count. The value is cumulative and not reset per metrics interval.
     */
    public final long getObjectMapperBatchCount() {
        return objectMappingBatchCount.sum();
    }

    /**
     * Increment command retry count. There can be multiple retries for a single command.
     * For internal use only.
     */
    public final void addRetryCount(boolean latencyEnabled) {
        if (latencyEnabled) {
            retryCount.increment();
        }
    }

    /**
     * Return command retry count. The value is cumulative and not reset per metrics interval.
     */
    public final long getRetryCount() {
        return retryCount.sum();
    }

    /**
     * Increment connection open failure count for failed connections without an assigned node.
     * For internal use only.
     */
    public void addConnOpenFailure() {
        if (metricsOperationalEnabled) {
            connOpenFailures.increment();
        }
    }

    /**
     * Return connection open failure count for connection validation without an assigned node.
     * The value is cumulative and not reset per metrics interval.
     */
    public long getConnOpenFailure() {
        return connOpenFailures.sum();
    }

    /**
     * Increment connection authorization failure count for failed connections without an assigned node.
     * For internal use only.
     */
    public void addConnAuthFailure() {
        if (metricsOperationalEnabled) {
            connAuthFailures.increment();
        }
    }

    /**
     * Return connection authorization failure count.
     * The value is cumulative and not reset per metrics interval.
     */
    public long getConnAuthFailure() {
        return connAuthFailures.sum();
    }

    /**
     * Increment TLS handshake failure count for failed connections without an assigned node.
     * For internal use only.
     */
    public void addTlsHandshakeFailures() {
        if (metricsOperationalEnabled) {
            tlsHandshakeFailures.increment();
        }
    }

    /**
     * Return TLS handshake failure count.
     * The value is cumulative and not reset per metrics interval.
     */
    public long getTlsHandshakeFailures() {
        return tlsHandshakeFailures.sum();
    }

    /**
     * Increment batch partial failures (row specific errors) count.
     * For internal use only.
     */
    public void addBatchPartialFailures() {
        if (metricsOperationalEnabled) {
            batchPartialFailures.increment();
        }
    }

    /**
     * Return batch partial failures (row specific errors) count.
     * The value is cumulative and not reset per metrics interval.
     */
    public long getBatchPartialFailures() {
        return batchPartialFailures.sum();
    }

    /**
     * Increment query pagination count.
     * For internal use only.
     */
    public void addPaginationCount() {
        if (metricsUsageEnabled) {
            paginationCount.increment();
        }
    }

    /**
     * Return query pagination count.
     * The value is cumulative and not reset per metrics interval.
     */
    public long getPaginationCount() {
        return paginationCount.sum();
    }

    /**
     * Increment single record UDF command count.
     * For internal use only.
     */
    public void addUdfCount() {
        if (metricsUsageEnabled) {
            udfCount.increment();
        }
    }

    /**
     * Return single record UDF command count.
     * The value is cumulative and not reset per metrics interval.
     */
    public long getUdfCount() {
        return udfCount.sum();
    }

    /**
     * Increment background query with UDF count.
     * For internal use only.
     */
    public void addQueryUdfCount() {
        if (metricsUsageEnabled) {
            queryUdfCount.increment();
        }
    }

    /**
     * Return background query with UDF count.
     * The value is cumulative and not reset per metrics interval.
     */
    public long getQueryUdfCount() {
        return queryUdfCount.sum();
    }

    /**
     * Increment background query with operations count.
     * For internal use only.
     */
    public void addQueryOperateCount() {
        if (metricsUsageEnabled) {
            queryOperateCount.increment();
        }
    }

    /**
     * Return background query with operations count.
     * The value is cumulative and not reset per metrics interval.
     */
    public long getQueryOperateCount() {
        return queryOperateCount.sum();
    }

    /**
     * Increment create or drop index usage count.
     * For internal use only.
     */
    public void addIndexUsageCount() {
        if (metricsUsageEnabled) {
            indexUsageCount.increment();
        }
    }

    /**
     * Return create or drop index usage count.
     * The value is cumulative and not reset per metrics interval.
     */
    public long getIndexUsageCount() {
        return indexUsageCount.sum();
    }

    /**
     * Increment truncate command count.
     * For internal use only.
     */
    public void addTruncateCount() {
        if (metricsUsageEnabled) {
            truncateCount.increment();
        }
    }

    /**
     * Return truncate command count.
     * The value is cumulative and not reset per metrics interval.
     */
    public long getTruncateCount() {
        return truncateCount.sum();
    }

    /**
     * Increment sync command count when usage metrics are enabled. For internal use only.
     */
    public final void addBlockingCount() {
        if (metricsUsageEnabled) {
            blockingCount.increment();
        }
    }

    /**
     * Return sync command count. The value is cumulative and not reset per metrics interval.
     */
    public final long getBlockingCount() {
        return blockingCount.sum();
    }

    /**
     * Increment async command count when usage metrics are enabled. For internal use only.
     */
    public final void addDeferredCount() {
        if (metricsUsageEnabled) {
            deferredCount.increment();
        }
    }

    /**
     * Return async command count. The value is cumulative and not reset per metrics interval.
     */
    public final long getDeferredCount() {
        return deferredCount.sum();
    }

    /**
     * Increment background command count when usage metrics are enabled. For internal use only.
     */
    public final void addBackgroundCount() {
        if (metricsUsageEnabled) {
            backgroundCount.increment();
        }
    }

    /**
     * Return background command count. The value is cumulative and not reset per metrics interval.
     */
    public final long getBackgroundCount() {
        return backgroundCount.sum();
    }

    /**
     * Increment AEL filter usage count when usage metrics are enabled. For internal use only.
     */
    public final void addAelFilterCount() {
        if (metricsUsageEnabled) {
            aelFilterCount.increment();
        }
    }

    /**
     * Add AEL filter usage counts when usage metrics are enabled. For internal use only.
     */
    public final void addAelFilterCount(long count) {
        if (metricsUsageEnabled) {
            aelFilterCount.add(count);
        }
    }

    /**
     * Return AEL filter usage count. The value is cumulative and not reset per metrics interval.
     */
    public final long getAelFilterCount() {
        return aelFilterCount.sum();
    }

    /**
     * Increment Exp filter usage count when usage metrics are enabled. For internal use only.
     */
    public final void addExpFilterCount() {
        if (metricsUsageEnabled) {
            expFilterCount.increment();
        }
    }

    /**
     * Add Exp filter usage counts when usage metrics are enabled. For internal use only.
     */
    public final void addExpFilterCount(int count) {
        if (metricsUsageEnabled) {
            expFilterCount.add(count);
        }
    }

    /**
     * Return Exp filter usage count. The value is cumulative and not reset per metrics interval.
     */
    public final long getExpFilterCount() {
        return expFilterCount.sum();
    }

    /**
     * Increment AEL operate usage count when usage metrics are enabled. For internal use only.
     */
    public final void addAelOperateCount() {
        if (metricsUsageEnabled) {
            aelOperateCount.increment();
        }
    }

    /**
     * Return AEL operate usage count. The value is cumulative and not reset per metrics interval.
     */
    public final long getAelOperateCount() {
        return aelOperateCount.sum();
    }

    /**
     * Increment Exp operate usage count when usage metrics are enabled. For internal use only.
     */
    public final void addExpOperateCount() {
        if (metricsUsageEnabled) {
            expOperateCount.increment();
        }
    }

    /**
     * Return Exp operate usage count. The value is cumulative and not reset per metrics interval.
     */
    public final long getExpOperateCount() {
        return expOperateCount.sum();
    }

    /**
     * Increment transaction count when usage metrics are enabled. For internal use only.
     */
    public final void addTransactionCount() {
        if (metricsUsageEnabled) {
            transactionCount.increment();
        }
    }

    /**
     * Return transaction count. The value is cumulative and not reset per metrics interval.
     */
    public final long getTransactionCount() {
        return transactionCount.sum();
    }

    /**
     * Return connection recoverQueue size. The queue contains connections that have timed out and
     * need to be drained before returning the connection to a connection pool.
     */
    public final int getRecoverQueueSize() {
        return tend.getRecoverQueueSize();
    }

    /**
     * Return count of add node failures in the most recent cluster tend iteration.
     */
    public final int getInvalidNodeCount() {
        return tend.getInvalidNodeCount();
    }

    /**
     * Sets the array of nodes for this cluster.
     *
     * <p>This method updates the cluster's node list. It is typically called
     * internally by the cluster tend mechanism when nodes are discovered or
     * removed from the cluster.</p>
     *
     * @param nodes the new array of nodes for the cluster
     */
    public final void setNodes(Node[] nodes) {
        // Update the capability before publishing nodes.
        boolean supportsVector = true;
        for (Node node : nodes) {
            if (!node.getVersion().isGreaterOrEqual(Version.SERVER_VERSION_8_1_3)) {
                supportsVector = false;
                break;
            }
        }
        this.allNodesSupportVector = supportsVector;
        this.nodes = nodes;
        setMinServerVersion();
    }

    /**
     * Determines whether implicit batch write transactions are allowed for this cluster.
     *
     * <p>This method returns {@code true} only when both of the following conditions are met:
     * <ul>
     *   <li>The cluster version is 8.0 or higher (implicit batch write transactions
     *       require server version 8.0+)</li>
     *   <li>Implicit batch write transactions are enabled in the effective system settings</li>
     * </ul>
     * </p>
     *
     * <p>When implicit batch write transactions are allowed, batch write operations
     * will automatically be wrapped in transactions to ensure atomicity across all
     * records in the batch. This means that either all records in the batch are written
     * successfully, or none are written (all-or-nothing semantics).</p>
     *
     * <p>This feature is used internally by batch write operations to determine whether
     * to automatically create a transaction context for batch writes that are not already
     * part of an explicit transaction.</p>
     *
     * @return {@code true} if implicit batch write transactions are allowed,
     *         {@code false} otherwise
     */
    public boolean allowImplicitBatchWriteTransactions() {
        return serverVersionGE8 && effectiveSystemSettings.getImplicitBatchWriteTransactions();
    }

    /**
     * Gets the minimum server version across all nodes in the cluster.
     *
     * <p>The cluster version represents the lowest version of any node currently
     * in the cluster. This is used to determine feature compatibility, as the
     * cluster can only use features supported by all nodes.</p>
     *
     * <p>The version is automatically maintained by the cluster tend mechanism
     * as nodes are added or removed. When a node is added, if its version is
     * lower than the current cluster version, the cluster version is updated
     * to match the lower version.</p>
     *
     * @return the minimum server version in the cluster, or {@code null} if
     *         no version has been set yet
     * @see Version
     */
    public Version getServerVersion() {
        return serverVersion;
    }

    /**
     * Whether this cluster allows server-side parsing of textual AEL for filters, expression reads,
     * and expression writes (wire form {@code [128, utf8]}).
     *
     * <p>True when the cluster's {@linkplain #getServerVersion() minimum server version} is
     * {@link Version#SERVER_VERSION_8_2} or newer.</p>
     *
     * @see com.aerospike.client.sdk.exp.Expression#getCompiledFilter(String)
     */
    public boolean supportsAel() {
        return serverVersionGE82;
    }

    /**
     * Whether this cluster's minimum server version supports read operations in index query.
     *
     * <p>Requires cluster minimum version {@link Version#SERVER_VERSION_8_1_2} or newer.</p>
     */
    public boolean supportsQueryOperations() {
        return serverVersionGE812;
    }

    /**
     * Whether this cluster's minimum server version supports the new string operations.
     *
     * <p>Requires cluster minimum version {@link Version#SERVER_VERSION_8_2} or newer.</p>
     */
    public boolean supportsStringOperations() {
        return serverVersionGE82;
    }

    /**
     * Whether this cluster's minimum server version supports server side index selection.
     *
     * <p>Requires cluster minimum version {@link Version#SERVER_VERSION_8_2} or newer.</p>
     */
    public boolean supportsQuerySelection() {
        return serverVersionGE82;
    }

    /**
     * Whether this cluster's minimum server version supports Top-K queries
     * ({@code orderBy(...)}/{@code topK(...)} on {@link com.aerospike.client.sdk.query.QueryBuilder}).
     *
     * <p>Requires server version 8.2.1 or newer on every connected node. A Top-K query fails
     * before it is sent when any node is older, for example during a rolling upgrade.</p>
     */
    public boolean supportsTopK() {
        return serverVersionGE821;
    }

    /** Whether all connected nodes support VECTOR. */
    public boolean supportsVector() {
        return allNodesSupportVector;
    }

    /**
     * Sets the minimum server version for the cluster. For internal use only.
     *
     * <p>This method is typically called by the cluster tend mechanism when
     * nodes are added to ensure the cluster version reflects the minimum
     * version across all nodes. Setting a lower version than the current
     * cluster version will update the cluster to use the lower version,
     * ensuring feature compatibility across all nodes.</p>
     */
    private void setMinServerVersion() {
        if (nodes.length == 0) {
            return;
        }

        Version min = null;

        for (Node node : nodes) {
            if (min == null || node.getVersion().isLessThan(min)) {
                min = node.getVersion();
            }
        }

        if (serverVersion != null && min.equals(serverVersion)) {
            return;
        }

        this.serverVersion = min;
        this.serverVersionGE8 = min.isGreaterOrEqual(Version.SERVER_VERSION_8_0);
        this.serverVersionGE812 = min.isGreaterOrEqual(Version.SERVER_VERSION_8_1_2);
        this.serverVersionGE82 = min.isGreaterOrEqual(Version.SERVER_VERSION_8_2);
        this.serverVersionGE821 = min.isGreaterOrEqual(Version.SERVER_VERSION_8_2_1);
    }

    /**
     * Return true if a pooled connection last used at {@code lastUsed}, a {@link System#nanoTime()}
     * value, may be used by a command: maximumSocketIdleTimeOnCheckout is zero, or the connection
     * has not been idle longer.
     */
    public final boolean isConnCurrentTran(long lastUsed) {
        long max = def.maxSocketIdleNanosTran;
        return max == 0 || (System.nanoTime() - lastUsed) <= max;
    }

    /**
     * Checks if the cluster tend mechanism is currently active.
     *
     * <p>The cluster tend mechanism is responsible for monitoring the cluster
     * topology and keeping the node list up to date. This method indicates
     * whether that monitoring is currently running.</p>
     *
     * @return true if the cluster tend mechanism is active, false otherwise
     * @see ClusterTend
     */
    public final boolean isActive() {
        return tend.isActive();
    }

    /**
     * Gets the partition map for a specific namespace.
     *
     * <p>The partition map contains information about how data is partitioned
     * across nodes in the cluster for the specified namespace. This information
     * is used for routing operations to the correct nodes based on partition
     * assignments.</p>
     *
     * @param namespace the namespace for which to retrieve partition information
     * @return the Partitions object containing partition mapping for the namespace
     * @throws AerospikeException.InvalidNamespace if the specified namespace
     *         does not exist in the cluster's partition map
     */
    public Partitions getPartitions(String namespace) {
        HashMap<String, Partitions> map = this.partitionMap;
        Partitions partitions = map.get(namespace);

        if (partitions == null) {
            throw new AerospikeException.InvalidNamespace(namespace, map.size());
        }
        return partitions;
    }

    final void logPartitionMap() {
        for (Entry<String,Partitions> entry : partitionMap.entrySet()) {
            String namespace = entry.getKey();
            Partitions partitions = entry.getValue();

            partitions.log(def, namespace);
        }
    }

    /**
     * Start the metrics virtual thread. The thread exports a metrics snapshot every
     * MetricsSettings.exportInterval while metrics are enabled.
     * Must be called while holding metricsLock.
     */
    private void startMetricsThread() {
        metricsThread = Thread.ofVirtual().name("metrics").unstarted(this::runMetrics);
        metricsThread.start();
    }

    /**
     * Signal the metrics thread to stop. The thread is not joined because it may be
     * waiting on metricsLock, which the caller holds. Exports only run under metricsLock,
     * so no export can be in progress when this method is called.
     * Must be called while holding metricsLock.
     */
    private void stopMetricsThread() {
        if (metricsThread == null) {
            return;
        }

        metricsThread = null;

        metricsSleepLock.lock();
        try {
            metricsSleepCondition.signalAll();
        }
        finally {
            metricsSleepLock.unlock();
        }
    }

    /**
     * Return true if the current thread is the active metrics thread.
     */
    private boolean isMetricsThread() {
        return Thread.currentThread() == metricsThread;
    }

    private void runMetrics() {
        while (isMetricsThread()) {
            long sleepMillis;

            synchronized(metricsLock) {
                if (! isMetricsThread()) {
                    break;
                }
                sleepMillis = getMetricsIntervalMillis();
            }

            if (! metricsSleep(sleepMillis)) {
                break;
            }

            try {
                metricsSnapshot();
            }
            catch (Throwable e) {
                if (log.isWarnEnabled()) {
                    log.atWarn()
                        .addKeyValue(Cluster.CONTEXT, def.getClusterName())
                        .log("Metrics snapshot failed: " + Util.getErrorMessage(e));
                }
            }
        }
    }

    /**
     * Return metrics export interval in milliseconds. If exportInterval is not set or
     * not positive, the tend interval is used. Must be called while holding metricsLock.
     */
    private long getMetricsIntervalMillis() {
        Duration interval = metricsSettings.getExportInterval();

        if (interval == null || interval.isNegative() || interval.isZero()) {
            return def.getTendInterval();
        }
        return interval.toMillis();
    }

    /**
     * Sleep until the interval expires or stopMetricsThread() signals the condition.
     * A lock/condition is used instead of Thread.sleep() and interrupt, so the thread
     * can be woken without interrupting an exporter that is writing a file. It also
     * avoids pinning the virtual thread's carrier, which Object.wait() does on JDK 21.
     *
     * @return false if the thread should exit
     */
    private boolean metricsSleep(long millis) {
        long nanos = TimeUnit.MILLISECONDS.toNanos(Math.max(millis, 1L));

        metricsSleepLock.lock();
        try {
            while (nanos > 0 && isMetricsThread()) {
                nanos = metricsSleepCondition.awaitNanos(nanos);
            }
            return isMetricsThread();
        }
        catch (InterruptedException ie) {
            return false;
        }
        finally {
            metricsSleepLock.unlock();
        }
    }

    /**
     * Export metrics snapshot if metrics are enabled. Called periodically from the
     * metrics thread. For internal use only.
     */
    public void metricsSnapshot() {
        synchronized(metricsLock) {
            // A metrics thread that was stopped (and possibly replaced by a new thread when
            // metrics were re-enabled) must not export.
            if (metricsEnabled && isMetricsThread()) {
                metricsExport();
            }
        }
    }

    private void metricsExport() {
        if (metricsExporters == null || metricsExporters.size() == 0) {
            return;
        }

        MetricsSnapshot snapshot = new MetricsSnapshot(this, metricsSettings);
        boolean success = true;

        for (IMetricsExporter exporter : metricsExporters) {
            try {
                exporter.export(snapshot);
            }
            catch(Throwable t) {
                success = false;
                if (log.isWarnEnabled()) {
                    log.atWarn()
                        .addKeyValue(Cluster.CONTEXT, def.getClusterName())
                        .log("Metrics export snapshot failed: " + Util.getErrorMessage(t));
                }
            }
        }

        if (success) {
            nodesDeparted.clear();
        }
    }

    /**
     * Flush metrics for closing nodes and then run removeAction, which removes the nodes
     * from the cluster. Both steps run while holding metricsLock, so the metrics thread
     * never sees a node in both the active nodes and departed nodes lists.
     * For internal use only.
     */
    public void metricsNodeClose(Set<Node> nodesToRemove, Runnable removeAction) {
        synchronized(metricsLock) {
            if (metricsEnabled) {
                try {
                    ArrayList<NodeMetricsSnapshot> list = new ArrayList<>(nodesToRemove.size());
                    int size = nodesDeparted.size();

                    for (Node node : nodesToRemove) {
                        // Cap nodesDeparted at 256.
                        if (size < 256) {
                            list.add(new NodeMetricsSnapshot(node));
                            size++;
                        }
                        else {
                            break;
                        }
                    }

                    if (list.size() > 0) {
                        nodesDeparted.addAll(list);
                    }
                }
                catch (Throwable e) {
                    if (log.isWarnEnabled()) {
                        log.atWarn()
                            .addKeyValue(Cluster.CONTEXT, def.getClusterName())
                            .log("Failed to add nodesDeparted: " + Util.getErrorMessage(e));
                    }
                }
            }
            removeAction.run();
        }
    }

    public List<NodeMetricsSnapshot> getNodesDeparted() {
        return nodesDeparted;
    }

    public boolean isMetricsUsageEnabled() {
        return metricsUsageEnabled;
    }

    /**
     * Close the cluster connection and releases all associated resources.
     *
     * <p>This method closes the underlying client connection. It should be called when the
     * cluster is no longer needed to ensure proper resource cleanup.</p>
     *
     * <p>This method is automatically called when using try-with-resources:</p>
     * <pre>{@code
     * try (Cluster cluster = new ClusterDefinition("localhost", 3100).connect()) {
     *     // Use the cluster...
     * } // cluster.close() is automatically called here
     * }</pre>
     */
    @Override
    public void close() {
        if (! closed.compareAndSet(false, true)) {
            // close() has already been called.
            return;
        }

        // The tend thread closes the seed provider and address translator on exit, so close them here
        // only if it never ran. A discovery thread is stopped here, so close waits for its refresh in
        // flight.
        boolean tendRunning = tend.isTendRunning();
        SeedRefresher refresher = currentSeedRefresher();

        // Stop a discovery thread before waiting for the tend thread. Otherwise the exiting tend
        // thread stops it first and close does not wait for its refresh in flight.
        if (refresher.isThreaded()) {
            refresher.close();
        }

        tend.close();

        if (! tendRunning && ! refresher.isThreaded()) {
            refresher.close();
        }

        if (! tendRunning) {
            tend.closeTranslator();
        }

        validAddresses.clear();

        synchronized(metricsLock) {
            try {
                if (metricsEnabled) {
                    disableMetricsInternal();
                }
            }
            catch (Throwable e) {
                if (log.isWarnEnabled()) {
                    log.atWarn()
                        .addKeyValue(Cluster.CONTEXT, def.getClusterName())
                        .log("Metrics close failed: " + Util.getErrorMessage(e));
                }
            }
        }

        Node[] nodeArray = nodes;

        for (Node node : nodeArray) {
            node.close();
        }
    }
}
