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
package com.aerospike.client.sdk.metrics;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import com.aerospike.client.sdk.Cluster;
import com.aerospike.client.sdk.ClusterDefinition;
import com.aerospike.client.sdk.Node;
import com.aerospike.client.sdk.command.Buffer;
import com.aerospike.client.sdk.util.Util;

/**
 * Metrics snapshot.
 */
public final class MetricsSnapshot {
	public final LocalDateTime timestamp;
    public final String clusterName;
    public final String clientType;
    public final String clientVersion;
    public final String appId;
    public final Map<String,String> labels;
    public final int totalNodes;
    public final int recoverQueueSize;
    public final int invalidNodeCount;
    public final long commandCount;
    public final long commandRetries;
    public final long udfCount;
    public final long queryUdfCount;
    public final long queryOperateCount;
    public final long indexUsageCount;
    public final long truncateCount;
    public final long validationOpenFailure;
    public final long validationTlsHandshakeFailure;
    public final long validationAuthFailure;
    public final long batchPartialFailure;
    public final double cpuPercent;
    public final long memoryBytes;
    public final boolean metricsEnabled;
    public final boolean operationalMetricsEnabled;
    public final boolean usageMetricsEnabled;
    public final List<LatencySnapshot> clusterLatencies; // per command (including retries)
    public final NodeMetricsSnapshot[] nodes;
    public final NodeMetricsSnapshot[] nodesDeparted;
    public final UsageMetricsSnapshot usage;
    public final TimeUnit latencyUnit;
    public final int latencyColumns;
    public final int latencyShift;
    // public final long openConnections; This is a rollup. Why is it in the spec?
    // public final long batchPartialFailure;

    /**
     * Metrics snapshot constructor.
     */
    public MetricsSnapshot(Cluster cluster, MetricsSettings settings) {
        this.timestamp = LocalDateTime.now();
        this.clusterName = (cluster.getClusterName() != null)? cluster.getClusterName() : "";
        this.clientType = "java-sdk";
        this.clientVersion = cluster.getClusterDefinition().getClientVersion();

        ClusterDefinition def = cluster.getClusterDefinition();

        if (def.getAppId() != null) {
            this.appId = def.getAppId();
        }
        else {
            byte[] userBytes = def.getUserName();

            if (userBytes != null && userBytes.length > 0) {
                this.appId = Buffer.utf8ToString(userBytes, 0, userBytes.length);
            }
            else {
                this.appId = "not-set";
            }
        }

        this.labels = (settings.getLabels() != null)? settings.getLabels() : new HashMap<>();
        this.recoverQueueSize = cluster.getRecoverQueueSize();
        this.invalidNodeCount = cluster.getInvalidNodeCount();
        this.commandCount = cluster.getCommandCount();
        this.commandRetries = cluster.getRetryCount();
        this.udfCount = cluster.getUdfCount();
        this.queryUdfCount = cluster.getQueryUdfCount();
        this.queryOperateCount = cluster.getQueryOperateCount();
        this.indexUsageCount = cluster.getIndexUsageCount();
        this.truncateCount = cluster.getTruncateCount();
        this.validationOpenFailure = cluster.getConnOpenFailure();
        this.validationAuthFailure = cluster.getConnAuthFailure();
        this.validationTlsHandshakeFailure = cluster.getTlsHandshakeFailures();
        this.batchPartialFailure = cluster.getBatchPartialFailures();
        this.cpuPercent = Util.getProcessCpuLoad();
        this.memoryBytes = Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory();
        this.metricsEnabled = settings.getEnabled();

        MetricsExtended me = settings.getExtended();
        Node[] nodes = cluster.getNodes();

        this.totalNodes = nodes.length;
        this.nodes = new NodeMetricsSnapshot[totalNodes];

        for (int i = 0; i < totalNodes; i++) {
            NodeMetricsSnapshot nms = new NodeMetricsSnapshot(nodes[i]);
            this.nodes[i] = nms;
        }

        List<NodeMetricsSnapshot> list = cluster.getNodesDeparted();
        this.nodesDeparted = list.toArray(new NodeMetricsSnapshot[0]);

        MetricsOperational mo = me.getOperational();

        this.operationalMetricsEnabled = mo.getEnabled();
        this.latencyUnit = mo.getLatencyUnit();
        this.latencyColumns = mo.getLatencyColumns();
        this.latencyShift = mo.getLatencyShift();

        MetricsUsage mu = me.getUsage();

        this.usageMetricsEnabled = mu.getEnabled();
        this.usage = new UsageMetricsSnapshot(cluster);

        Histogram histogram = cluster.getHistogram();

        if (histogram != null) {
            this.clusterLatencies = new ArrayList<>(LatencyType.commandTypes.length);

            for (LatencyType type :  LatencyType.commandTypes) {
                LatencyBuckets buckets = histogram.getBuckets(type);

                if (buckets.getCount() > 0) {
                    LatencySnapshot ls = new LatencySnapshot(type, buckets);
                    this.clusterLatencies.add(ls);
                }
            }
        }
        else {
            this.clusterLatencies = new ArrayList<>(0);
        }
    }

    @Override
    public String toString() {
        return "MetricsSnapshot{"
            + "timestamp=" + timestamp
            + ", clusterName=" + clusterName
            + ", clientType=" + clientType
            + ", clientVersion=" + clientVersion
            + ", appId=" + appId
            + ", labels=" + labels
            + ", totalNodes=" + totalNodes
            + ", recoverQueueSize=" + recoverQueueSize
            + ", invalidNodeCount=" + invalidNodeCount
            + ", commandCount=" + commandCount
            + ", commandRetries=" + commandRetries
            + ", udfCount=" + udfCount
            + ", queryUdfCount=" + queryUdfCount
            + ", queryOperateCount=" + queryOperateCount
            + ", indexUsageCount=" + indexUsageCount
            + ", truncateCount=" + truncateCount
            + ", connectionOpenFailure=" + validationOpenFailure
            + ", connectionTlsHandshakeFailure=" + validationTlsHandshakeFailure
            + ", connectionAuthFailure=" + validationAuthFailure
            + ", batchPartialFailure=" + batchPartialFailure
            + ", cpuPercent=" + cpuPercent
            + ", memoryBytes=" + memoryBytes
            + ", metricsEnabled=" + metricsEnabled
            + ", operationalMetricsEnabled=" + operationalMetricsEnabled
            + ", usageMetricsEnabled=" + usageMetricsEnabled
            + ", latencies=" + clusterLatencies.toString()
            + ", nodes=" + Arrays.toString(nodes)
            + ", nodesDeparted=" + Arrays.toString(nodesDeparted)
            + ", usage=" + usage
            + ", latencyUnit=" + latencyUnit
            + ", latencyColumns=" + latencyColumns
            + ", latencyShift=" + latencyShift
            + '}';
    }
}
