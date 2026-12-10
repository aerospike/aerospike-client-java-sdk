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

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import com.aerospike.client.sdk.discovery.AwsEc2TagSeedCandidateProvider.AddressField;
import com.aerospike.client.sdk.discovery.AwsEnvironment;
import com.aerospike.client.sdk.discovery.DiscoveryExecutionMode;
import com.aerospike.client.sdk.discovery.DiscoverySettings;
import com.aerospike.client.sdk.discovery.DiscoverySettings.DiscoveryTweaks;
import com.aerospike.client.sdk.discovery.DnsSeedCandidateProvider;
import com.aerospike.client.sdk.discovery.SeedMergePolicy;
import com.aerospike.client.sdk.discovery.TranslationMissMode;
import com.aerospike.client.sdk.discovery.TranslationSettings;
import com.aerospike.client.sdk.discovery.TranslationSettings.TranslationTweaks;
import com.aerospike.client.sdk.metrics.MetricsExporterType;
import com.aerospike.client.sdk.metrics.MetricsSettings;
import com.aerospike.client.sdk.metrics.MetricsSettings.MetricsTweaks;


/**
 * System-level settings that apply to an entire Cluster instance.
 *
 * <p>These settings are cluster-wide and cannot vary per Behavior. They include
 * connection pool settings, circuit breaker configuration, and cluster refresh intervals.</p>
 *
 * <p><b>Priority Hierarchy</b> (highest to lowest):</p>
 * <ol>
 *   <li>YAML cluster-specific settings (matching cluster name)</li>
 *   <li>YAML default settings</li>
 *   <li>Code-provided settings (via {@link ClusterDefinition})</li>
 *   <li>Hard-coded defaults ({@link #DEFAULT})</li>
 * </ol>
 *
 * <p><b>Example Usage:</b></p>
 * <pre>{@code
 * // Lambda-based configuration (inline):
 * new ClusterDefinition("localhost", 3000)
 *     .withSystemSettings(builder -> builder
 *         .connections(ops -> ops
 *             .minimumConnectionsPerNode(100)
 *             .maximumConnectionsPerNode(400)
 *         )
 *         .circuitBreaker(ops -> ops
 *             .maximumErrorsInErrorWindow(50)
 *         )
 *     )
 *     .connect();
 *
 * // Or explicit builder for complex configurations:
 * SystemSettings settings = SystemSettings.builder()
 *     .connections(ops -> ops
 *         .minimumConnectionsPerNode(100)
 *         .maximumConnectionsPerNode(400)
 *     )
 *     .circuitBreaker(ops -> ops
 *         .maximumErrorsInErrorWindow(50)
 *     )
 *     .build();
 *
 * new ClusterDefinition("localhost", 3000)
 *     .withSystemSettings(settings)
 *     .connect();
 * }</pre>
 *
 * @see ClusterDefinition#withSystemSettings(SystemSettings)
 * @see SystemSettingsRegistry
 */
public class SystemSettings {

    // ===== Connections Settings =====
    private final Integer minimumConnectionsPerNode;
    private final Integer maximumConnectionsPerNode;
    private final Duration maximumSocketIdleTime;
    private final Duration maximumSocketIdleTimeOnCheckout;

    // ===== Circuit Breaker Settings =====
    private final Integer numTendIntervalsInErrorWindow;
    private final Integer maximumErrorsInErrorWindow;

    // ===== Refresh Settings =====
    private final Duration tendInterval;

    // ===== Transactions Settings =====
    private final Boolean implicitBatchWriteTransactions;
    private final Duration sleepBetweenAttempts;
    private final Integer numberOfAttempts;

    // ===== Metrics Settings =====
    private final MetricsSettings metrics;

    // ===== Discovery Settings =====
    private final DiscoverySettings discovery;
    private final TranslationSettings translation;

    /**
     * Hard-coded default system settings.
     * These are the lowest priority and serve as the base for all other settings.
     */
    public static final SystemSettings DEFAULT = builder()
        .connections(ops -> ops
            .minimumConnectionsPerNode(0)
            .maximumConnectionsPerNode(100)
            .maximumSocketIdleTime(Duration.ofSeconds(55))
            .maximumSocketIdleTimeOnCheckout(Duration.ZERO)
        )
        .circuitBreaker(ops -> ops
            .numTendIntervalsInErrorWindow(1)
            .maximumErrorsInErrorWindow(100)
        )
        .refresh(ops -> ops
            .tendInterval(Duration.ofSeconds(1))
        )
        .transactions(ops -> ops
            .implicitBatchWriteTransactions(true)
            .sleepBetweenAttempts(Duration.ofMillis(20))
            .numberOfAttempts(10)
        )
        .metrics(ops -> ops
            .exporter(MetricsExporterType.FILE)
            .labels(new HashMap<>())
            .reportDir("")
            .reportSizeLimit(0L)
            .exportSampleRate(1.0)
            .exportInterval(Duration.ofSeconds(30))
            .enabled(false)
            .extended(ops2 -> ops2
                .operational(ops3 -> ops3
                    .latencyUnit(TimeUnit.MILLISECONDS)
                    .latencyColumns(7)
                    .latencyShift(1)
                    .enabled(false)
                    .sampler(sam -> sam
                        .range(1)
                        .threshold(1)
                    )
                )
                .usage(ops4 -> ops4
                    .enabled(false)
                )
            )
        )
        .discovery(ops -> ops
            .provider("")
            .options(new HashMap<>())
            .mergePolicy(SeedMergePolicy.MERGE)
            .executionMode(DiscoveryExecutionMode.THREAD)
            .refreshInterval(Duration.ofSeconds(30))
            .refreshTimeout(Duration.ofSeconds(10))
            .tendRefreshDeadline(Duration.ofMillis(100))
            .dns(dops -> dops
                .names(new ArrayList<>(0))
                .recordType(DnsSeedCandidateProvider.RecordType.A)
                .port(3000)
                .tlsName(null)
                // 0: the default of the execution mode, DnsSeedCandidateProvider.DEFAULT_THREAD_TIMEOUT
                // or DEFAULT_TEND_TIMEOUT, applied when the seed refresher is created.
                .timeout(Duration.ZERO)
                .servers(new ArrayList<>(0))
                .providerUrl("")
                .serverCount(0)
            )
            .aws(aops -> aops
                .region("")
                .filters(new HashMap<>())
                .addressField(AddressField.PRIVATE_IP)
                .port(3000)
                .tlsName(null)
                .timeout(Duration.ofSeconds(5))
                .endpoint(null)
                .uri(null)
                .hostHeader("")
                .path("")
                .query("")
                .env(AwsEnvironment.SYSTEM)
                .xml(null)
                //.credentials(null, null, null) Leave credentials at null.
                //.credentialsHook(null) Leave credentialsHook at null.
            )
        )
        .translation(ops -> ops
            .provider("")
            .options(new HashMap<>())
            .onMiss(TranslationMissMode.PASS_THROUGH)
            .staticMap(new HashMap<>())
            .portMap(new HashMap<>())
        )
        .build();

    private SystemSettings(Builder builder) {
        this.minimumConnectionsPerNode = builder.minimumConnectionsPerNode;
        this.maximumConnectionsPerNode = builder.maximumConnectionsPerNode;
        this.maximumSocketIdleTime = builder.maximumSocketIdleTime;
        this.maximumSocketIdleTimeOnCheckout = builder.maximumSocketIdleTimeOnCheckout;
        this.numTendIntervalsInErrorWindow = builder.numTendIntervalsInErrorWindow;
        this.maximumErrorsInErrorWindow = builder.maximumErrorsInErrorWindow;
        this.tendInterval = builder.tendInterval;
        this.implicitBatchWriteTransactions = builder.implicitBatchWriteTransactions;
        this.sleepBetweenAttempts = builder.sleepBetweenAttempts;
        this.numberOfAttempts = builder.numberOfAttempts;
        this.metrics = new MetricsSettings(builder.metrics);
        this.discovery = new DiscoverySettings(builder.discovery);
        this.translation = new TranslationSettings(builder.translation);
    }

    /**
     * Creates a new builder for SystemSettings.
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Merges this settings instance with a base, using base values for any null fields.
     * This enables the 4-level priority hierarchy.
     *
     * @param base the base settings to use for null fields
     * @return a new SystemSettings with merged values
     */
    public SystemSettings mergeWith(SystemSettings base) {
        if (base == null) {
            return this;
        }

        Builder merged = builder();

        // Connections
        merged.minimumConnectionsPerNode = this.minimumConnectionsPerNode != null
            ? this.minimumConnectionsPerNode : base.minimumConnectionsPerNode;
        merged.maximumConnectionsPerNode = this.maximumConnectionsPerNode != null
            ? this.maximumConnectionsPerNode : base.maximumConnectionsPerNode;
        merged.maximumSocketIdleTime = this.maximumSocketIdleTime != null
            ? this.maximumSocketIdleTime : base.maximumSocketIdleTime;
        merged.maximumSocketIdleTimeOnCheckout = this.maximumSocketIdleTimeOnCheckout != null
            ? this.maximumSocketIdleTimeOnCheckout : base.maximumSocketIdleTimeOnCheckout;

        // Circuit Breaker
        merged.numTendIntervalsInErrorWindow = this.numTendIntervalsInErrorWindow != null
            ? this.numTendIntervalsInErrorWindow : base.numTendIntervalsInErrorWindow;
        merged.maximumErrorsInErrorWindow = this.maximumErrorsInErrorWindow != null
            ? this.maximumErrorsInErrorWindow : base.maximumErrorsInErrorWindow;

        // Refresh
        merged.tendInterval = this.tendInterval != null
            ? this.tendInterval : base.tendInterval;

        // Transactions
        merged.implicitBatchWriteTransactions = this.implicitBatchWriteTransactions != null
            ? this.implicitBatchWriteTransactions : base.implicitBatchWriteTransactions;
        merged.sleepBetweenAttempts = this.sleepBetweenAttempts != null
            ? this.sleepBetweenAttempts : base.sleepBetweenAttempts;
        merged.numberOfAttempts = this.numberOfAttempts != null
            ? this.numberOfAttempts : base.numberOfAttempts;

        // Metrics
        merged.metrics = this.metrics.mergeWith(base.metrics);

        // Discovery
        merged.discovery = this.discovery.mergeWith(base.discovery);
        merged.translation = this.translation.mergeWith(base.translation);

        return merged.build();
    }

    // Getters
    public Integer getMinimumConnectionsPerNode() { return minimumConnectionsPerNode; }
    public Integer getMaximumConnectionsPerNode() { return maximumConnectionsPerNode; }
    public Duration getMaximumSocketIdleTime() { return maximumSocketIdleTime; }
    public Duration getMaximumSocketIdleTimeOnCheckout() { return maximumSocketIdleTimeOnCheckout; }
    public Integer getNumTendIntervalsInErrorWindow() { return numTendIntervalsInErrorWindow; }
    public Integer getMaximumErrorsInErrorWindow() { return maximumErrorsInErrorWindow; }
    public Duration getTendInterval() { return tendInterval; }
    public Boolean getImplicitBatchWriteTransactions() { return implicitBatchWriteTransactions; }
    public Duration getSleepBetweenAttempts() { return sleepBetweenAttempts; }
    public Integer getNumberOfAttempts() { return numberOfAttempts; }
    public MetricsSettings getMetrics() { return metrics; }
    public DiscoverySettings getDiscovery() { return discovery; }
    public TranslationSettings getTranslation() { return translation; }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        SystemSettings that = (SystemSettings) o;
        return Objects.equals(minimumConnectionsPerNode, that.minimumConnectionsPerNode) &&
               Objects.equals(maximumConnectionsPerNode, that.maximumConnectionsPerNode) &&
               Objects.equals(maximumSocketIdleTime, that.maximumSocketIdleTime) &&
               Objects.equals(maximumSocketIdleTimeOnCheckout, that.maximumSocketIdleTimeOnCheckout) &&
               Objects.equals(numTendIntervalsInErrorWindow, that.numTendIntervalsInErrorWindow) &&
               Objects.equals(maximumErrorsInErrorWindow, that.maximumErrorsInErrorWindow) &&
               Objects.equals(tendInterval, that.tendInterval) &&
               Objects.equals(implicitBatchWriteTransactions, that.implicitBatchWriteTransactions) &&
               Objects.equals(sleepBetweenAttempts, that.sleepBetweenAttempts) &&
               Objects.equals(numberOfAttempts, that.numberOfAttempts) &&
               Objects.equals(metrics, that.metrics) &&
               Objects.equals(discovery, that.discovery) &&
               Objects.equals(translation, that.translation);
    }

    @Override
    public int hashCode() {
        return Objects.hash(minimumConnectionsPerNode, maximumConnectionsPerNode, maximumSocketIdleTime,
           maximumSocketIdleTimeOnCheckout, numTendIntervalsInErrorWindow, maximumErrorsInErrorWindow, tendInterval,
           implicitBatchWriteTransactions, sleepBetweenAttempts, numberOfAttempts, metrics,
           discovery, translation);
    }

    @Override
    public String toString() {
        return "SystemSettings{" +
               "minConns=" + minimumConnectionsPerNode +
               ", maxConns=" + maximumConnectionsPerNode +
               ", socketIdleTime=" + maximumSocketIdleTime +
               ", socketIdleTimeOnCheckout=" + maximumSocketIdleTimeOnCheckout +
               ", errorWindow=" + numTendIntervalsInErrorWindow +
               ", maxErrors=" + maximumErrorsInErrorWindow +
               ", tendInterval=" + tendInterval +
               ", implicitBatchWriteTransactions=" + implicitBatchWriteTransactions +
               ", sleepBetweenAttempts=" + sleepBetweenAttempts +
               ", numberOfAttempts=" + numberOfAttempts +
               ", metrics=" + metrics +
               ", discovery=" + discovery +
               ", translation=" + translation +
               '}';
    }

    /**
     * Builder for SystemSettings with lambda-based configuration.
     */
    public static class Builder {
        private Integer minimumConnectionsPerNode;
        private Integer maximumConnectionsPerNode;
        private Duration maximumSocketIdleTime;
        private Duration maximumSocketIdleTimeOnCheckout;
        private Integer numTendIntervalsInErrorWindow;
        private Integer maximumErrorsInErrorWindow;
        private Duration tendInterval;
        private Boolean implicitBatchWriteTransactions;
        private Duration sleepBetweenAttempts;
        private Integer numberOfAttempts;
        private MetricsSettings.Builder metrics = MetricsSettings.builder();
        private DiscoverySettings.Builder discovery = DiscoverySettings.builder();
        private TranslationSettings.Builder translation = TranslationSettings.builder();

        /**
         * Configure connection settings using a lambda.
         *
         * <p>Example:</p>
         * <pre>{@code
         * builder.connections(ops -> ops
         *     .minimumConnectionsPerNode(100)
         *     .maximumConnectionsPerNode(400)
         * )
         * }</pre>
         *
         * @param configurator lambda to configure connection settings
         * @return this builder for method chaining
         */
        public Builder connections(Consumer<ConnectionsTweaks> configurator) {
            configurator.accept(new ConnectionsTweaksImpl(this));
            return this;
        }

        /**
         * Configure circuit breaker settings using a lambda.
         *
         * <p>Example:</p>
         * <pre>{@code
         * builder.circuitBreaker(ops -> ops
         *     .numTendIntervalsInErrorWindow(2)
         *     .maximumErrorsInErrorWindow(50)
         * )
         * }</pre>
         *
         * @param configurator lambda to configure circuit breaker settings
         * @return this builder for method chaining
         */
        public Builder circuitBreaker(Consumer<CircuitBreakerTweaks> configurator) {
            configurator.accept(new CircuitBreakerTweaksImpl(this));
            return this;
        }

        /**
         * Configure cluster refresh settings using a lambda.
         *
         * <p>Example:</p>
         * <pre>{@code
         * builder.refresh(ops -> ops
         *     .tendInterval(Duration.ofSeconds(2))
         * )
         * }</pre>
         *
         * @param configurator lambda to configure refresh settings
         * @return this builder for method chaining
         */
        public Builder refresh(Consumer<RefreshTweaks> configurator) {
            configurator.accept(new RefreshTweaksImpl(this));
            return this;
        }

        /**
         * Configure transaction settings using a lambda.
         *
         * <p>These settings control transaction retry behavior and batch write transaction handling
         * at the system level. They apply to all transactions executed on the cluster.</p>
         *
         * <p>Example:</p>
         * <pre>{@code
         * builder.transactions(ops -> ops
         *     .implicitBatchWriteTransactions(true)
         *     .numberOfAttempts(5)
         *     .sleepBetweenAttempts(Duration.ofMillis(500))
         * )
         * }</pre>
         *
         * @param configurator lambda to configure transaction settings
         * @return this builder for method chaining
         */
        public Builder transactions(Consumer<TransactionsTweaks> configurator) {
            configurator.accept(new TransactionsTweaksImpl(this));
            return this;
        }

        /**
         * Configure metrics settings using a lambda.
         *
         * <p>Example:</p>
         * <pre>{@code
         * builder.metrics(ops -> ops
         *     .enabled(true)
         * )
         * }</pre>
         *
         * @param configurator lambda to configure transaction settings
         * @return this builder for method chaining
         */
        public Builder metrics(Consumer<MetricsTweaks> configurator) {
            configurator.accept(new MetricsSettings.MetricsTweaksImpl(metrics));
            return this;
        }

        /**
         * Configure network discovery settings using a lambda.
         *
         * @param configurator lambda to configure discovery settings
         * @return this builder for method chaining
         */
        public Builder discovery(Consumer<DiscoveryTweaks> configurator) {
            configurator.accept(new DiscoverySettings.DiscoveryTweaksImpl(discovery));
            return this;
        }

        /**
         * Configure network translation settings using a lambda.
         *
         * @param configurator lambda to configure translation settings
         * @return this builder for method chaining
         */
        public Builder translation(Consumer<TranslationTweaks> configurator) {
            configurator.accept(new TranslationSettings.TranslationTweaksImpl(translation));
            return this;
        }

        /**
         * Builds the SystemSettings instance.
         */
        public SystemSettings build() {
            return new SystemSettings(this);
        }
    }

    // -----------------------------------------------------------------------------------
    // Tweaks interfaces for lambda-based configuration
    // -----------------------------------------------------------------------------------

    /**
     * Interface for configuring connection-related settings.
     */
    public interface ConnectionsTweaks {
        /**
         * Sets the minimum number of synchronous connections per server node.
         *
         * @param n minimum connections (0 or greater)
         * @return this tweaks instance for method chaining
         */
        ConnectionsTweaks minimumConnectionsPerNode(int n);

        /**
         * Sets the maximum number of synchronous connections per server node.
         *
         * @param n maximum connections (must be greater than minimum)
         * @return this tweaks instance for method chaining
         */
        ConnectionsTweaks maximumConnectionsPerNode(int n);

        /**
         * Sets the maximum socket idle time before connection closed.
         *
         * @param duration maximum idle time
         * @return this tweaks instance for method chaining
         */
        ConnectionsTweaks maximumSocketIdleTime(Duration duration);

        /**
         * Sets the maximum time a pooled connection may have been idle when a command takes it
         * from the pool. A connection idle longer is closed and another is used. Zero disables
         * the check.
         * <p>
         * {@link #maximumSocketIdleTime} only trims connections above
         * {@link #minimumConnectionsPerNode}, so the reserve connections kept by
         * minimumConnectionsPerNode are never closed for being idle. Set this when something
         * between the client and the server drops idle connections, such as an AWS Network Load
         * Balancer (350 second idle timeout), or a server with {@code proto-fd-idle-ms} set: use a
         * value a few seconds under that timeout, so a command never uses a connection that was
         * already dropped.
         * <p>
         * Default: 0 (no check)
         *
         * @param duration maximum idle time at checkout, or zero for no check
         * @return this tweaks instance for method chaining
         */
        ConnectionsTweaks maximumSocketIdleTimeOnCheckout(Duration duration);
    }

    /**
     * Interface for configuring circuit breaker settings.
     */
    public interface CircuitBreakerTweaks {
        /**
         * Sets the number of tend intervals to track for error rate calculation.
         *
         * @param n number of intervals
         * @return this tweaks instance for method chaining
         */
        CircuitBreakerTweaks numTendIntervalsInErrorWindow(int n);

        /**
         * Sets the maximum number of errors allowed in the error window before
         * triggering the circuit breaker.
         *
         * @param n maximum errors
         * @return this tweaks instance for method chaining
         */
        CircuitBreakerTweaks maximumErrorsInErrorWindow(int n);
    }

    /**
     * Interface for configuring cluster refresh settings.
     */
    public interface RefreshTweaks {
        /**
         * Sets the interval between cluster tend operations.
         * Tend operations refresh the cluster topology and node health status.
         *
         * @param interval tend interval
         * @return this tweaks instance for method chaining
         */
        RefreshTweaks tendInterval(Duration interval);
    }

    /**
     * Interface for configuring transaction settings.
     *
     * <p>These settings control transaction retry behavior and batch write transaction handling
     * at the system level. They apply to all transactions executed on the cluster.</p>
     *
     * <p><b>Example Usage:</b></p>
     * <pre>{@code
     * SystemSettings settings = SystemSettings.builder()
     *     .transactions(ops -> ops
     *         .implicitBatchWriteTransactions(true)
     *         .numberOfAttempts(5)
     *         .sleepBetweenAttempts(Duration.ofMillis(500))
     *     )
     *     .build();
     * }</pre>
     */
    public interface TransactionsTweaks {
        /**
         * Enables or disables implicit batch write transactions.
         *
         * <p>When enabled, batch write operations will automatically use transactions
         * to ensure atomicity across all records in the batch. When disabled, batch
         * writes are performed without transaction guarantees.</p>
         *
         * <p>This setting affects all batch write operations at the system level.
         * Individual behaviors can override this setting per-operation.</p>
         *
         * @param b {@code true} to enable implicit batch write transactions,
         *          {@code false} to disable
         * @return this tweaks instance for method chaining
         */
        TransactionsTweaks implicitBatchWriteTransactions(boolean b);

        /**
         * Sets the sleep duration between transaction retry attempts.
         *
         * <p>When a transaction fails with a retryable error (such as MRT_BLOCKED,
         * MRT_VERSION_MISMATCH, or TXN_FAILED), the client will wait this duration
         * before retrying the transaction.</p>
         *
         * @param duration sleep duration between retry attempts
         * @return this tweaks instance for method chaining
         */
        TransactionsTweaks sleepBetweenAttempts(Duration duration);

        /**
         * Sets the maximum number of transaction retry attempts.
         *
         * <p>When a transaction fails with a retryable error, the client will retry
         * up to this many times before giving up and throwing an exception.</p>
         *
         * <p>A value of 1 means no retries (only the initial attempt). Higher values
         * allow for more retry attempts, which can help handle transient failures
         * but may increase latency.</p>
         *
         * @param n maximum number of retry attempts (1 or greater)
         * @return this tweaks instance for method chaining
         */
        TransactionsTweaks numberOfAttempts(int n);
    }

    // -----------------------------------------------------------------------------------
    // Internal implementations of tweaks interfaces
    // -----------------------------------------------------------------------------------

    private static class ConnectionsTweaksImpl implements ConnectionsTweaks {
        private final Builder builder;

        ConnectionsTweaksImpl(Builder builder) {
            this.builder = builder;
        }

        @Override
        public ConnectionsTweaks minimumConnectionsPerNode(int n) {
            builder.minimumConnectionsPerNode = n;
            return this;
        }

        @Override
        public ConnectionsTweaks maximumConnectionsPerNode(int n) {
            builder.maximumConnectionsPerNode = n;
            return this;
        }

        @Override
        public ConnectionsTweaks maximumSocketIdleTime(Duration duration) {
            builder.maximumSocketIdleTime = duration;
            return this;
        }

        @Override
        public ConnectionsTweaks maximumSocketIdleTimeOnCheckout(Duration duration) {
            builder.maximumSocketIdleTimeOnCheckout = duration;
            return this;
        }
    }

    private static class CircuitBreakerTweaksImpl implements CircuitBreakerTweaks {
        private final Builder builder;

        CircuitBreakerTweaksImpl(Builder builder) {
            this.builder = builder;
        }

        @Override
        public CircuitBreakerTweaks numTendIntervalsInErrorWindow(int n) {
            builder.numTendIntervalsInErrorWindow = n;
            return this;
        }

        @Override
        public CircuitBreakerTweaks maximumErrorsInErrorWindow(int n) {
            builder.maximumErrorsInErrorWindow = n;
            return this;
        }
    }

    private static class RefreshTweaksImpl implements RefreshTweaks {
        private final Builder builder;

        RefreshTweaksImpl(Builder builder) {
            this.builder = builder;
        }

        @Override
        public RefreshTweaks tendInterval(Duration interval) {
            builder.tendInterval = interval;
            return this;
        }
    }

    private static class TransactionsTweaksImpl implements TransactionsTweaks {
        private final Builder builder;

        TransactionsTweaksImpl(Builder builder) {
            this.builder = builder;
        }

        @Override
        public TransactionsTweaks implicitBatchWriteTransactions(boolean b) {
            builder.implicitBatchWriteTransactions = b;
            return this;
        }

        @Override
        public TransactionsTweaks sleepBetweenAttempts(Duration duration) {
            builder.sleepBetweenAttempts = duration;
            return this;
        }

        @Override
        public TransactionsTweaks numberOfAttempts(int n) {
            builder.numberOfAttempts = n;
            return this;
        }
    }
}
