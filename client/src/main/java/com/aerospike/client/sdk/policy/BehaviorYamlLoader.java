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
package com.aerospike.client.sdk.policy;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.Constructor;
import org.yaml.snakeyaml.introspector.BeanAccess;
import org.yaml.snakeyaml.introspector.MissingProperty;
import org.yaml.snakeyaml.introspector.Property;
import org.yaml.snakeyaml.introspector.PropertyUtils;
import org.yaml.snakeyaml.nodes.Node;
import org.yaml.snakeyaml.nodes.ScalarNode;
import org.yaml.snakeyaml.nodes.Tag;

import com.aerospike.client.sdk.SystemSettings;
import com.aerospike.client.sdk.SystemSettingsRegistry;
import com.aerospike.client.sdk.metrics.MetricsExporterType;
import com.aerospike.client.sdk.util.Util;

/**
 * Loads {@link Behavior} definitions and system settings from YAML.
 *
 * <p>Under each {@code behaviors:} entry, policy fields must appear under a <em>selector block</em>
 * (for example {@code allOperations}, {@code retryableWrites}, {@code batchReads}), matching
 * {@link Behavior.Selectors}. Only {@code parent} and optional {@code name} are recognized beside those
 * blocks; other keys at the behavior root are not part of the schema and are skipped when loading.</p>
 */
public class BehaviorYamlLoader {

    private static final Yaml yaml;

    static {
        LoaderOptions loaderOptions = new LoaderOptions();
        // Enum values are matched without regard to case, so merge, MERGE and Merge are the same.
        loaderOptions.setEnumCaseSensitive(false);
        CustomConstructor constructor = new CustomConstructor(BehaviorYamlConfig.class, loaderOptions);
        yaml = new Yaml(constructor);
    }

    /**
     * Custom SnakeYAML constructor that handles Duration parsing and property name mapping
     */
    private static class CustomConstructor extends Constructor {

        public CustomConstructor(Class<?> theRoot, LoaderOptions loadingConfig) {
            super(theRoot, loadingConfig);

            // Register Duration constructor
            this.yamlConstructors.put(new Tag(Duration.class), new DurationConstruct());

            // YAML keys are snake_case; map them onto the camelCase bean properties
            // of BehaviorYamlConfig and skip anything that does not resolve.
            PropertyUtils propertyUtils = new SnakeCasePropertyUtils();
            propertyUtils.setSkipMissingProperties(true);
            this.setPropertyUtils(propertyUtils);
        }

        @Override
        protected Object constructObject(Node node) {
            if (node instanceof ScalarNode) {
                ScalarNode scalarNode = (ScalarNode) node;
                String value = scalarNode.getValue();

                // Try to detect if this is a Duration value based on format. Only Duration
                // properties are converted: String properties (e.g. "10mb" sizes) are parsed by the
                // loader, and free-form values (discovery options) are passed through unchanged.
                if (node.getType() == Duration.class && isDurationValue(value)) {
                    return DurationConstruct.parseDuration(value);
                }
            }
            return super.constructObject(node);
        }

        private boolean isDurationValue(String value) {
            if (value == null || value.isEmpty()) {
                return false;
            }
            // Check if it looks like a duration (number followed by time unit or ISO-8601)
            return value.matches("^\\d+\\s*[a-zA-Z]+$") || value.startsWith("PT") || value.startsWith("P");
        }
    }

    /**
     * Binds the {@code snake_case} keys used in the YAML configuration file to the
     * {@code camelCase} JavaBean properties of {@link BehaviorYamlConfig}.
     *
     * <p>The configuration file is snake_case only: a key that is not valid snake_case
     * (a legacy {@code camelCase} key, for example) is reported as missing and skipped
     * rather than being bound to a property.</p>
     */
    static class SnakeCasePropertyUtils extends PropertyUtils {

        @Override
        public Property getProperty(Class<?> type, String name, BeanAccess beanAccess) {
            String propertyName = toCamelCase(name);

            if (propertyName == null) {
                // Not a snake_case key, so it is not part of the schema.
                return new MissingProperty(name);
            }

            try {
                return super.getProperty(type, propertyName, beanAccess);
            }
            catch (Exception e) {
                // If property not found, skip it
                return new MissingProperty(name);
            }
        }

        /**
         * Convert a snake_case YAML key to the equivalent camelCase property name,
         * for example {@code allow_inline_ssd_access} to {@code allowInlineSsdAccess}.
         *
         * @param name the YAML key
         * @return the camelCase property name, or null when the key is not valid snake_case
         */
        static String toCamelCase(String name) {
            if (name == null || name.isEmpty()) {
                return null;
            }

            StringBuilder sb = new StringBuilder(name.length());
            boolean toUpper = false;

            for (int i = 0; i < name.length(); i++) {
                char c = name.charAt(i);

                if (Character.isUpperCase(c)) {
                    // snake_case keys never contain upper case characters.
                    return null;
                }

                if (c == '_') {
                    toUpper = true;
                    continue;
                }

                sb.append(toUpper ? Character.toUpperCase(c) : c);
                toUpper = false;
            }
            return sb.length() == 0 ? null : sb.toString();
        }
    }

    /**
     * Load a Behavior from a YAML file using the new selector-based API
     *
     * @param file The YAML file to load
     * @return A new Behavior instance created from the YAML configuration
     * @throws IOException if there's an error reading or parsing the file
     */
    public static Behavior loadFromFile(File file) throws IOException {
        BehaviorYamlConfig config = loadYamlConfig(file);
        Map<String, Behavior> behaviors = convertToBehaviors(config);
        // Return the first behavior or DEFAULT if none found
        return behaviors.isEmpty() ? Behavior.DEFAULT : behaviors.values().iterator().next();
    }

    /**
     * Load behaviors from a YAML file and register them in the tree structure
     *
     * @param file The YAML file to load
     * @return Map of behavior names to behaviors
     * @throws IOException if there's an error reading or parsing the file
     */
    public static Map<String, Behavior> loadBehaviorsFromFile(File file) throws IOException {
        BehaviorYamlConfig config = loadYamlConfig(file);
        //System.out.println("FILE: " + config);
        return updateBehaviorsFromConfig(config);
    }

    /**
     * TODO: we might not want this methods for the public API
     * Load behaviors from a YAML string and register them in the tree structure
     *
     * @param yamlString The YAML string to load
     * @return Map of behavior names to behaviors
     * @throws IOException if there's an error parsing the YAML
     */
    public static Map<String, Behavior> loadBehaviorsFromString(String yamlString) throws IOException {
        BehaviorYamlConfig config = loadYamlConfigFromString(yamlString);
        return updateBehaviorsFromConfig(config);
    }

    /**
     * Load YAML configuration from file using SnakeYAML
     */
    private static BehaviorYamlConfig loadYamlConfig(File file) throws IOException {
        try (InputStream inputStream = new FileInputStream(file)) {
            return yaml.load(inputStream);
        } catch (Exception e) {
            throw new IOException("Failed to parse YAML file: " + file, e);
        }
    }

    /**
     * Load YAML configuration from string using SnakeYAML
     */
    private static BehaviorYamlConfig loadYamlConfigFromString(String yamlString) throws IOException {
        try (InputStream inputStream = new ByteArrayInputStream(yamlString.getBytes(StandardCharsets.UTF_8))) {
            return yaml.load(inputStream);
        } catch (Exception e) {
            throw new IOException("Failed to parse YAML string", e);
        }
    }

    /**
     * Update existing behaviors from YAML configuration, creating new ones if they don't exist
     *
     * @param config The YAML configuration
     * @return Map of behavior names to behaviors (including existing ones)
     */
    static Map<String, Behavior> updateBehaviorsFromConfig(BehaviorYamlConfig config) {
        BehaviorRegistry registry = BehaviorRegistry.getInstance();
        Map<String, Behavior> updatedBehaviors = new HashMap<>();

        if (config.getBehaviors() != null) {
            for (Map.Entry<String, BehaviorYamlConfig.BehaviorConfig> entry : config.getBehaviors().entrySet()) {
                String behaviorName = entry.getKey();
                BehaviorYamlConfig.BehaviorConfig behaviorConfig = entry.getValue();

                // Check if behavior already exists
                Optional<Behavior> existingBehavior = registry.getBehavior(behaviorName);

                final Behavior applied;
                if (existingBehavior.isPresent()) {
                    applied = updateExistingBehavior(existingBehavior.get(), behaviorName, behaviorConfig);
                } else {
                    applied = createNewBehavior(behaviorName, behaviorConfig);
                }
                updatedBehaviors.put(behaviorName, applied);
            }
        }

        // Load system settings
        loadSystemSettings(config);

        return updatedBehaviors;
    }

    private static Behavior resolveYamlParent(BehaviorYamlConfig.BehaviorConfig config) {
        Behavior parent = Behavior.DEFAULT;
        if (config.getParent() != null
                && !Behavior.DEFAULT.name().equalsIgnoreCase(config.getParent())) {
            Optional<Behavior> parentOpt = BehaviorRegistry.getInstance().getBehavior(config.getParent());
            if (parentOpt.isPresent()) {
                parent = parentOpt.get();
            }
        }
        return parent;
    }

    /**
     * Updates an existing registry behavior in place when its YAML parent matches the current parent;
     * otherwise replaces it with a newly derived behavior (for example when {@code parent:} changes).
     */
    private static Behavior updateExistingBehavior(Behavior existing, String behaviorName,
            BehaviorYamlConfig.BehaviorConfig behaviorConfig) {
        if (existing == Behavior.DEFAULT) {
            Behavior.DEFAULT.reloadDefaultRootFromYaml(behaviorConfig);
            return Behavior.DEFAULT;
        }
        Behavior parent = resolveYamlParent(behaviorConfig);
        if (existing.getParent() != parent) {
            return createNewBehavior(behaviorName, behaviorConfig);
        }
        existing.reloadDerivedProfileFromYaml(parent, behaviorName, behaviorConfig);
        return existing;
    }

    /**
     * Create a new behavior from configuration using the new selector-based API
     *
     * @param name The behavior name (from the map key)
     * @param config The behavior configuration
     * @return A new Behavior instance
     */
    private static Behavior createNewBehavior(String name, BehaviorYamlConfig.BehaviorConfig config) {
        Behavior parent = resolveYamlParent(config);

        // Use deriveWithChanges to create the behavior with parent inheritance
        Behavior behavior = parent.deriveWithChanges(name, builder -> {
            applyBehaviorConfigToBuilder(builder, config);
        });

        return behavior;
    }

    /**
     * Convert a YAML configuration object to a map of behaviors using the new selector-based API
     *
     * @param config The YAML configuration
     * @return Map of behavior names to behaviors
     */
    static Map<String, Behavior> convertToBehaviors(BehaviorYamlConfig config) {
        Map<String, Behavior> behaviors = new HashMap<>();

        // Create all behaviors (parent relationships are handled in createNewBehavior)
        if (config.getBehaviors() != null) {
            for (Map.Entry<String, BehaviorYamlConfig.BehaviorConfig> entry : config.getBehaviors().entrySet()) {
                String name = entry.getKey();
                BehaviorYamlConfig.BehaviorConfig behaviorConfig = entry.getValue();
                Behavior behavior = createNewBehavior(name, behaviorConfig);
                behaviors.put(name, behavior);
            }
        }

        // Load system settings
        loadSystemSettings(config);

        return behaviors;
    }

    /**
     * Apply behavior configuration to a builder using the selector-based API.
     * Each populated nested section on {@code config} becomes one or more {@code builder.on(Behavior.Selectors...)} patches.
     */
    static void applyBehaviorConfigToBuilder(Behavior.BehaviorBuilder builder, BehaviorYamlConfig.BehaviorConfig config) {
        // Apply all operations configuration
        if (config.getAllOperations() != null) {
            builder.on(Behavior.Selectors.all(), ops -> {
                applyCommonConfig(ops, config.getAllOperations());
                // Apply read-specific properties if present
                if (config.getAllOperations().getResetTtlOnReadAtPercent() != null) {
                    ops.resetTtlOnReadAtPercent(config.getAllOperations().getResetTtlOnReadAtPercent());
                }
            });
        }

        // Apply consistency mode reads (CP reads)
        if (config.getConsistencyModeReads() != null) {
            builder.on(Behavior.Selectors.reads().cp(), ops -> {
                applyCommonConfig(ops, config.getConsistencyModeReads());
                if (config.getConsistencyModeReads().getReadConsistency() != null) {
                    ops.consistency(config.getConsistencyModeReads().getReadConsistency());
                }
            });
        }

        // Apply availability mode reads (AP reads)
        if (config.getAvailabilityModeReads() != null) {
            builder.on(Behavior.Selectors.reads().ap(), ops -> {
                applyCommonConfig(ops, config.getAvailabilityModeReads());
                if (config.getAvailabilityModeReads().getMigrationReadConsistency() != null) {
                    ops.readMode(config.getAvailabilityModeReads().getMigrationReadConsistency());
                }
            });
        }

        // Apply retryable writes configuration
        if (config.getRetryableWrites() != null) {
            builder.on(Behavior.Selectors.writes().retryable(), ops -> {
                applyCommonConfig(ops, config.getRetryableWrites());
                if (config.getRetryableWrites().getUseDurableDelete() != null) {
                    ops.useDurableDelete(config.getRetryableWrites().getUseDurableDelete());
                }
            });
        }

        // Apply non-retryable writes configuration
        if (config.getNonRetryableWrites() != null) {
            builder.on(Behavior.Selectors.writes().nonRetryable(), ops -> {
                applyCommonConfig(ops, config.getNonRetryableWrites());
                if (config.getNonRetryableWrites().getUseDurableDelete() != null) {
                    ops.useDurableDelete(config.getNonRetryableWrites().getUseDurableDelete());
                }
            });
        }

        // Apply batch reads configuration
        if (config.getBatchReads() != null) {
            builder.on(Behavior.Selectors.reads().batch(), ops -> {
                applyCommonConfig(ops, config.getBatchReads());
                applyBatchConfig(ops, config.getBatchReads());
            });
        }

        // Apply batch writes configuration
        if (config.getBatchWrites() != null) {
            builder.on(Behavior.Selectors.writes().batch(), ops -> {
                applyCommonConfig(ops, config.getBatchWrites());
                applyBatchConfig(ops, config.getBatchWrites());
            });
        }

        // Apply query configuration
        if (config.getQuery() != null) {
            builder.on(Behavior.Selectors.reads().query(), ops -> {
                applyCommonConfig(ops, config.getQuery());
                if (config.getQuery().getRecordQueueSize() != null) {
                    ops.recordQueueSize(config.getQuery().getRecordQueueSize());
                }
                if (config.getQuery().getAllowScansWithWhere() != null) {
                    ops.allowScansWithWhere(config.getQuery().getAllowScansWithWhere());
                }
            });
        }

        // Apply transaction - txnVerify configuration
        if (config.getSystemTxnVerify() != null) {
            builder.on(Behavior.Selectors.transaction().txnVerify(), ops -> {
                applyCommonConfig(ops, config.getSystemTxnVerify());
                if (config.getSystemTxnVerify().getConsistency() != null) {
                    ops.consistency(config.getSystemTxnVerify().getConsistency());
                }
            });
        }

        // Apply transaction - txnRoll configuration
        if (config.getSystemTxnRoll() != null) {
            builder.on(Behavior.Selectors.transaction().txnRoll(), ops -> {
                applyCommonConfig(ops, config.getSystemTxnRoll());
            });
        }
    }

    /**
     * Apply common policy configuration using the new API
     *
     * @param tweaks The tweaks view (any common tweaks interface)
     * @param config The policy configuration from YAML
     */
    private static void applyCommonConfig(Behavior.CommonTweaks tweaks, BehaviorYamlConfig.PolicyConfig config) {
        if (config.getAbandonCallAfter() != null) {
            tweaks.abandonCallAfter(config.getAbandonCallAfter());
        }
        if (config.getDelayBetweenRetries() != null) {
            tweaks.delayBetweenRetries(config.getDelayBetweenRetries());
        }
        if (config.getMaximumNumberOfCallAttempts() != null) {
            tweaks.maximumNumberOfCallAttempts(config.getMaximumNumberOfCallAttempts());
        }
        if (config.getReplicaOrder() != null) {
            tweaks.replicaOrder(config.getReplicaOrder());
        }
        if (config.getSendKey() != null) {
            tweaks.sendKey(config.getSendKey());
        }
        if (config.getUseCompression() != null) {
            tweaks.useCompression(config.getUseCompression());
        }
        if (config.getWaitForCallToComplete() != null) {
            tweaks.waitForCallToComplete(config.getWaitForCallToComplete());
        }
        if (config.getWaitForConnectionToComplete() != null) {
            tweaks.waitForConnectionToComplete(config.getWaitForConnectionToComplete());
        }
        if (config.getWaitForSocketResponseAfterCallFails() != null) {
            tweaks.waitForSocketResponseAfterCallFails(config.getWaitForSocketResponseAfterCallFails());
        }
    }

    /**
     * Apply batch-specific configuration using the new API
     *
     * @param tweaks The batch tweaks view
     * @param config The batch configuration from YAML
     */
    private static void applyBatchConfig(Behavior.BatchTweaks tweaks, BehaviorYamlConfig.BatchConfig config) {
        if (config.getMaxConcurrentServers() != null) {
            tweaks.maxConcurrentNodes(config.getMaxConcurrentServers());
        }
        if (config.getAllowInlineMemoryAccess() != null) {
            tweaks.allowInlineMemoryAccess(config.getAllowInlineMemoryAccess());
        }
        if (config.getAllowInlineSsdAccess() != null) {
            tweaks.allowInlineSsdAccess(config.getAllowInlineSsdAccess());
        }
        if (config.getAllowSingleNodeBatchReads() != null) {
            tweaks.allowSingleNodeBatchReads(config.getAllowSingleNodeBatchReads());
        }
    }

    /**
     * Load system settings from YAML configuration and register them in the registry.
     *
     * @param config The YAML configuration containing system settings
     */
    /**
     * Convert a metrics exporter name to {@link MetricsExporterType}, ignoring case.
     */
    static MetricsExporterType parseExporterType(String value) {
        try {
            return MetricsExporterType.valueOf(value.trim().toUpperCase(Locale.ROOT));
        }
        catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Invalid metrics exporter: '" + value +
                "'. Expected one of " + Arrays.toString(MetricsExporterType.values()), e);
        }
    }

    private static void loadSystemSettings(BehaviorYamlConfig config) {
        if (config.getSystem() == null) {
            return;
        }

        SystemSettingsRegistry registry = SystemSettingsRegistry.getInstance();

        for (Map.Entry<String, BehaviorYamlConfig.SystemSettingsConfig> entry : config.getSystem().entrySet()) {
            String name = entry.getKey();
            BehaviorYamlConfig.SystemSettingsConfig settingsConfig = entry.getValue();
            SystemSettings settings = convertToSystemSettings(settingsConfig);

            if (Behavior.DEFAULT.name().equalsIgnoreCase(name)) {
                // Update default settings
                registry.updateDefaultSettings(settings);
            } else {
                // Update cluster-specific settings
                registry.updateClusterSettings(name, settings);
            }
        }
    }

    /**
     * Convert a SystemSettingsConfig from YAML to a SystemSettings instance.
     *
     * @param config The system settings configuration from YAML
     * @return A SystemSettings instance
     */
    private static SystemSettings convertToSystemSettings(BehaviorYamlConfig.SystemSettingsConfig config) {
        SystemSettings.Builder builder = SystemSettings.builder();

        // Apply connections settings
        if (config.getConnections() != null) {
            BehaviorYamlConfig.SystemConnectionsConfig connConfig = config.getConnections();
            builder.connections(ops -> {
                if (connConfig.getMinimumConnectionsPerNode() != null) {
                    ops.minimumConnectionsPerNode(connConfig.getMinimumConnectionsPerNode());
                }
                if (connConfig.getMaximumConnectionsPerNode() != null) {
                    ops.maximumConnectionsPerNode(connConfig.getMaximumConnectionsPerNode());
                }
                if (connConfig.getMaximumSocketIdleTime() != null) {
                    ops.maximumSocketIdleTime(connConfig.getMaximumSocketIdleTime());
                }
                if (connConfig.getMaximumSocketIdleTimeOnCheckout() != null) {
                    ops.maximumSocketIdleTimeOnCheckout(connConfig.getMaximumSocketIdleTimeOnCheckout());
                }
            });
        }

        // Apply circuit breaker settings
        if (config.getCircuitBreaker() != null) {
            BehaviorYamlConfig.SystemCircuitBreakerConfig cbConfig = config.getCircuitBreaker();
            builder.circuitBreaker(ops -> {
                if (cbConfig.getNumTendIntervalsInErrorWindow() != null) {
                    ops.numTendIntervalsInErrorWindow(cbConfig.getNumTendIntervalsInErrorWindow());
                }
                if (cbConfig.getMaximumErrorsInErrorWindow() != null) {
                    ops.maximumErrorsInErrorWindow(cbConfig.getMaximumErrorsInErrorWindow());
                }
            });
        }

        // Apply refresh settings
        if (config.getRefresh() != null) {
            BehaviorYamlConfig.SystemRefreshConfig refreshConfig = config.getRefresh();
            builder.refresh(ops -> {
                if (refreshConfig.getTendInterval() != null) {
                    ops.tendInterval(refreshConfig.getTendInterval());
                }
            });
        }

        // Apply transactions settings
        if (config.getTransactions() != null) {
            BehaviorYamlConfig.SystemTransactionsConfig transactionsConfig = config.getTransactions();
            builder.transactions(ops -> {
                if (transactionsConfig.getImplicitBatchWriteTransactions() != null) {
                    ops.implicitBatchWriteTransactions(transactionsConfig.getImplicitBatchWriteTransactions());
                }
                if (transactionsConfig.getSleepBetweenAttempts() != null) {
                    ops.sleepBetweenAttempts(transactionsConfig.getSleepBetweenAttempts());
                }
                if (transactionsConfig.getNumberOfAttempts() != null) {
                    ops.numberOfAttempts(transactionsConfig.getNumberOfAttempts());
                }
            });
        }

        // Apply metrics settings
        if (config.getMetrics() != null) {
            BehaviorYamlConfig.SystemMetricsConfig metricsConfig = config.getMetrics();
            builder.metrics (ops -> {
                if (metricsConfig.getLabels() != null) {
                    ops.labels(metricsConfig.getLabels());
                }
                if (metricsConfig.getExporter() != null) {
                    ops.exporter(parseExporterType(metricsConfig.getExporter()));
                }
                if (metricsConfig.getReportDir() != null) {
                    ops.reportDir(metricsConfig.getReportDir());
                }
                if (metricsConfig.getReportSizeLimit() != null) {
                    ops.reportSizeLimit(Util.parseSize(metricsConfig.getReportSizeLimit()));
                }
                if (metricsConfig.getExportSampleRate() != null) {
                    ops.exportSampleRate(metricsConfig.getExportSampleRate());
                }
                if (metricsConfig.getExportInterval() != null) {
                    ops.exportInterval(metricsConfig.getExportInterval());
                }
                if (metricsConfig.getEnabled() != null) {
                    ops.enabled(metricsConfig.getEnabled());
                }
                if (metricsConfig.getExtended() != null) {
                    BehaviorYamlConfig.MetricsExtendedConfig extendedConfig = metricsConfig.getExtended();
                    ops.extended(ext -> {
                        if (extendedConfig.getOperational() != null) {
                            BehaviorYamlConfig.MetricsOperationalConfig operationalConfig = extendedConfig.getOperational();
                            ext.operational(opc -> {
                                if (operationalConfig.getLatencyUnit() != null) {
                                    opc.latencyUnit(operationalConfig.getLatencyUnit());
                                }
                                if (operationalConfig.getLatencyColumns() != null) {
                                    opc.latencyColumns(operationalConfig.getLatencyColumns());
                                }
                                if (operationalConfig.getLatencyShift() != null) {
                                    opc.latencyShift(operationalConfig.getLatencyShift());
                                }
                                if (operationalConfig.getEnabled() != null) {
                                    opc.enabled(operationalConfig.getEnabled());
                                }
                                if (operationalConfig.getSampler() != null) {
                                    BehaviorYamlConfig.MetricsSamplerConfig samplerConfig = operationalConfig.getSampler();
                                    opc.sampler(sam -> {
                                        if (samplerConfig.getRange() != null) {
                                            sam.range(samplerConfig.getRange());
                                        }
                                        if (samplerConfig.getThreshold() != null) {
                                            sam.threshold(samplerConfig.getThreshold());
                                        }
                                    });
                                }
                            });
                        }
                        if (extendedConfig.getUsage() != null) {
                            BehaviorYamlConfig.MetricsUsageConfig usageConfig = extendedConfig.getUsage();
                            ext.usage(usage -> {
                                if (usageConfig.getEnabled() != null) {
                                    usage.enabled(usageConfig.getEnabled());
                                }
                            });
                        }
                    });
                }
            });
        }

        // Apply discovery settings
        if (config.getDiscovery() != null) {
            BehaviorYamlConfig.SystemDiscoveryConfig discoveryConfig = config.getDiscovery();
            builder.discovery (ops -> {
                if (discoveryConfig.getProvider() != null) {
                    ops.provider(discoveryConfig.getProvider());
                }
                if (discoveryConfig.getOptions() != null) {
                    ops.options(discoveryConfig.getOptions());
                }
                if (discoveryConfig.getExecutionMode() != null) {
                    ops.executionMode(discoveryConfig.getExecutionMode());
                }
                if (discoveryConfig.getMergePolicy() != null) {
                    ops.mergePolicy(discoveryConfig.getMergePolicy());
                }
                if (discoveryConfig.getRefreshInterval() != null) {
                    ops.refreshInterval(discoveryConfig.getRefreshInterval());
                }
                if (discoveryConfig.getRefreshTimeout() != null) {
                    ops.refreshTimeout(discoveryConfig.getRefreshTimeout());
                }
                if (discoveryConfig.getTendRefreshDeadline() != null) {
                    ops.tendRefreshDeadline(discoveryConfig.getTendRefreshDeadline());
                }
                if (discoveryConfig.getDns() != null) {
                    BehaviorYamlConfig.DnsConfig dnsConfig = discoveryConfig.getDns();
                    ops.dns(ext -> {
                        if (dnsConfig.getNames() != null) {
                            ext.names(dnsConfig.getNames());
                        }
                        if (dnsConfig.getServers() != null) {
                            ext.servers(dnsConfig.getServers());
                        }
                        if (dnsConfig.getRecordType() != null) {
                            ext.recordType(dnsConfig.getRecordType());
                        }
                        if (dnsConfig.getPort() != null) {
                            ext.port(dnsConfig.getPort());
                        }
                        if (dnsConfig.getTlsName() != null) {
                            ext.tlsName(dnsConfig.getTlsName());
                        }
                        if (dnsConfig.getTimeout() != null) {
                            ext.timeout(dnsConfig.getTimeout());
                        }
                    });
                }
                if (discoveryConfig.getAws() != null) {
                    BehaviorYamlConfig.AwsConfig awsConfig = discoveryConfig.getAws();
                    ops.aws(ext -> {
                        if (awsConfig.getRegion() != null) {
                            ext.region(awsConfig.getRegion());
                        }
                        if (awsConfig.getFilters() != null) {
                            ext.filters(awsConfig.getFilters());
                        }
                        if (awsConfig.getAddressField() != null) {
                            ext.addressField(awsConfig.getAddressField());
                        }
                        if (awsConfig.getPort() != null) {
                            ext.port(awsConfig.getPort());
                        }
                        if (awsConfig.getTlsName() != null) {
                            ext.tlsName(awsConfig.getTlsName());
                        }
                        if (awsConfig.getTimeout() != null) {
                            ext.timeout(awsConfig.getTimeout());
                        }
                    });
                }
            });
        }

        // Apply translation settings
        if (config.getTranslation() != null) {
            BehaviorYamlConfig.SystemTranslationConfig translationConfig = config.getTranslation();
            builder.translation(ops -> {
                if (translationConfig.getProvider() != null) {
                    ops.provider(translationConfig.getProvider());
                }
                if (translationConfig.getOnMiss() != null) {
                    ops.onMiss(translationConfig.getOnMiss());
                }
                if (translationConfig.getStaticMap() != null) {
                    ops.staticMap(translationConfig.getStaticMap());
                }
                if (translationConfig.getPortMap() != null) {
                    ops.portMap(translationConfig.getPortMap());
                }
                if (translationConfig.getUseServicesAlternate() != null) {
                    ops.useServicesAlternate(translationConfig.getUseServicesAlternate());
                }
            });
        }

        return builder.build();
    }
}
