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

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.aerospike.client.sdk.AerospikeException;
import com.aerospike.client.sdk.Loggers;
import com.aerospike.client.sdk.util.Util;

/**
 * Default metrics listener. This implementation writes periodic metrics snapshots to a file which
 * will later be read and forwarded to OpenTelemetry by a separate offline application.
 */
public final class MetricsWriter implements IMetricsExporter {
    private static final Logger log = LoggerFactory.getLogger(Loggers.METRICS);
    private static final DateTimeFormatter FilenameFormat = DateTimeFormatter.ofPattern("yyyyMMddHHmmss");
	private static final DateTimeFormatter TimestampFormat = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");
	private static final int MinFileSize = 1000000;

	private String dir;
	private StringBuilder sb;
	private FileWriter writer;
	private long size;
	private long maxSize;
    private TimeUnit latencyUnit;
	private int latencyColumns;
	private int latencyShift;
	private boolean enabled;

	/**
	 * Metrics writer constructor. Open timestamped metrics file in append mode and write header
	 * indicating what metrics will be stored.
	 */
	public MetricsWriter(MetricsSettings settings) {
        if (settings.getReportSizeLimit() != 0 && settings.getReportSizeLimit() < MinFileSize) {
            throw new AerospikeException("MetricsSettings.reportSizeLimit " + settings.getReportSizeLimit() +
                " must be at least " + MinFileSize);
        }

        this.dir = settings.getReportDir();
        this.sb = new StringBuilder(8192);
        this.maxSize = settings.getReportSizeLimit();

        MetricsExtended extended = settings.getExtended();
        MetricsOperational operational = extended.getOperational();
        this.latencyUnit = operational.getLatencyUnit();
        this.latencyColumns = operational.getLatencyColumns();
        this.latencyShift = operational.getLatencyShift();

        try {
            Files.createDirectories(Paths.get(dir));
            open();
        }
        catch (IOException ioe) {
            throw new AerospikeException(ioe);
        }

        enabled = true;
	}

	/**
	 * Write cluster metrics snapshot to file.
	 */
	@Override
	public void export(MetricsSnapshot snapshot) {
		if (enabled) {
			writeCluster(snapshot);
		}
	}

	/**
	 * Write final cluster metrics snapshot to file and then close the file.
	 */
	public void onDisable() {
		if (enabled) {
			try {
				enabled = false;
				writer.close();
			}
			catch (Throwable e) {
			    if (log.isErrorEnabled()) {
                    log.error("Failed to close metrics writer: " + Util.getErrorMessage(e));
                }
			}
		}
	}

	private void open() throws IOException {
		LocalDateTime now = LocalDateTime.now();
		String path = dir + File.separator + "metrics-" + now.format(FilenameFormat) + ".log";
		writer = new FileWriter(path, false);
		size = 0;

		// Must use separate StringBuilder instance to avoid conflicting with metrics detail write.
		sb.setLength(0);
		sb.append(now.format(TimestampFormat));
		sb.append(" header(7)");
		sb.append(" cluster[cluster_name,client_type,client_version,app_id,labels[],cpu,mem,recover_queue_size,nodes_invalid,command_count,blocking_count,deferred_count,background_count,shape_point,shape_batch,shape_query,object_mapping_read,object_mapping_write,filter_ael,filter_exp,operate_ael,operate_exp,transaction,query_partition_filter,command_retries,udf_record,background_udf,background_operate,admin_index,admin_truncate,validation_open_failure,validation_tls_handshake_failure,validation_auth_failure,batch_partial_failure,nodes_active,cluster_latencies[],nodes[]]");
		sb.append(" labels[name,value]");
		sb.append(" nodes[name,address,port,error_rate,connection_open_failure,connection_tls_handshake_failure,connection_auth_failure,connection_closed_error,connection_closed_idle,connection_closed_pool_shrink,connection_closed_node_removed,pool_exhausted,conns_in_use,conns_in_pool,conns_opened,conns_closed,conn_latency[],namespaces[]]");
		sb.append(" namespaces[name,errors,client_timeouts,server_timeouts,key_busy,record_too_big,device_overload,bytes_in,bytes_out,latency[]]");
		sb.append(" latency(");
        sb.append(latencyUnit);
        sb.append(',');
		sb.append(latencyColumns);
		sb.append(',');
		sb.append(latencyShift);
		sb.append(')');
		sb.append("[type[min,max,sum,count,[l1,l2,l3...]]]");
		writeLine();
	}

	private void writeCluster(MetricsSnapshot ms) {
		sb.setLength(0);
		sb.append(ms.timestamp.format(TimestampFormat));
		sb.append(" cluster[");
		sb.append(ms.clusterName);
		sb.append(',');
		sb.append("java-sdk"); // client_type
		sb.append(',');
		sb.append(ms.clientVersion); // client_version
		sb.append(',');
        sb.append(ms.appId); // app_id
		sb.append(',');

		Map<String,String> map = ms.labels; // label.*

		sb.append("[");
		for (String key : map.keySet()) {
			sb.append("[").append(key).append(",").append(map.get(key)).append("],");
		}

		if (map.size() > 0) {
            sb.deleteCharAt(sb.length() - 1);
        }
		sb.append("]");

		sb.append(',');
		sb.append(ms.cpuPercent); // cluster.cpu.percent
		sb.append(',');
		sb.append(ms.memoryBytes); // cluster.memory.bytes
		sb.append(',');
		sb.append(ms.recoverQueueSize); // cluster.recover_queue.size
		sb.append(',');
		sb.append(ms.invalidNodeCount); // cluster.nodes.invalid
        sb.append(',');
        sb.append(ms.commandCount); // cluster.command.count

        UsageMetricsSnapshot usage = ms.usage;

        sb.append(',');
        sb.append(usage.blocking); // feature.api.blocking
        sb.append(',');
        sb.append(usage.deferred); // feature.api.deferred
        sb.append(',');
        sb.append(usage.background); // feature.api.background
        sb.append(',');
        sb.append(usage.shapePoint); // feature.shape.point
        sb.append(',');
        sb.append(usage.shapeBatch); // feature.shape.batch
        sb.append(',');
        sb.append(usage.shapeQuery); // feature.shape.query
        sb.append(',');
        sb.append(usage.objectMappingRead); // feature.object_mapping.read
        sb.append(',');
        sb.append(usage.objectMappingWrite); // feature.object_mapping.write
        sb.append(',');
        sb.append(usage.filterAel); // feature.filter.ael
        sb.append(',');
        sb.append(usage.filterExp); // feature.filter.exp
        sb.append(',');
        sb.append(usage.operateAel); // feature.operate.ael
        sb.append(',');
        sb.append(usage.operateExp); // feature.operate.exp
        sb.append(',');
        sb.append(usage.transaction); // feature.transaction
        sb.append(',');
        sb.append(usage.queryPartitionFilter); // feature.query.partition_filter

        sb.append(',');
		sb.append(ms.commandRetries); // cluster.command.retries
        sb.append(',');
        sb.append(ms.udfCount); // feature.udf.record
        sb.append(',');
        sb.append(ms.queryUdfCount); // feature.background.udf
        sb.append(',');
        sb.append(ms.queryOperateCount); // feature.background.operate
        sb.append(',');
        sb.append(ms.indexUsageCount); // feature.admin.index
        sb.append(',');
        sb.append(ms.truncateCount); // feature.admin.truncate
        sb.append(',');
        sb.append(ms.validationOpenFailure); // cluster.validation.open.failure
        sb.append(',');
        sb.append(ms.validationTlsHandshakeFailure); // cluster.validation.tls.handshake.failure
        sb.append(',');
        sb.append(ms.validationAuthFailure); // cluster.validation.auth.failure
        sb.append(',');
        sb.append(ms.batchPartialFailure); // batch.partial_failure
        sb.append(',');
        sb.append(ms.nodes.length); // cluster.nodes.active
        sb.append(',');
        writeLatencies(ms.clusterLatencies);
        sb.append(",[");

		int count = 0;

        for (NodeMetricsSnapshot node : ms.nodes) {
            if (count > 0) {
                sb.append(',');
            }
            writeNode(node);
            count++;
        }

        for (NodeMetricsSnapshot node : ms.nodesDeparted) {
            if (count > 0) {
                sb.append(',');
            }
            writeNode(node);
            count++;
        }

		sb.append("]");
		writeLine();
	}

	private void writeNode(NodeMetricsSnapshot node) {
 		sb.append('[');
		sb.append(node.nodeName);
		sb.append(',');
		sb.append(node.nodeAddress);
		sb.append(',');
		sb.append(node.nodePort);
        sb.append(',');
        sb.append(node.errorRate); // node.error_rate
        sb.append(',');
        sb.append(node.connectionOpenFailure); // connection.open.failure
        sb.append(',');
        sb.append(node.connectionTlsHandshakeFailure); // connection.tls.handshake.failure
        sb.append(',');
        sb.append(node.connectionAuthFailure); // connection.auth.failure
        sb.append(',');
        sb.append(node.connectionClosedError); // connection.closed.error
        sb.append(',');
        sb.append(node.connectionClosedIdle); // connection.closed.error
        sb.append(',');
        sb.append(node.connectionClosedPoolShrink); // connection.closed.pool_shrink
        sb.append(',');
        sb.append(node.connectionClosedNodeRemoved); // connection.closed.node_removed
        sb.append(',');
        sb.append(node.poolExhausted); // node.connections.pool.exhausted

		ConnectionMetricsSnapshot cms = node.connections;

        sb.append(',');
        sb.append(cms.inUse); // node.connections.in_use
        sb.append(',');
        sb.append(cms.inPool); // node.connections.in_pool
        sb.append(',');
        sb.append(cms.opened); // node.connections.opened
        sb.append(',');
        sb.append(cms.closed); // node.connections.closed
        sb.append(",[");

        if (node.connLatency != null) {
            writeLatency(node.connLatency); // node.latency.conn
        }
		sb.append("],[");

		NamespaceMetricsSnapshot[] nms = node.namespaces;

        for (int i = 0; i < nms.length; i++) {
            if (i > 0) {
                sb.append(",[");
            }

            NamespaceMetricsSnapshot ns = nms[i];

            sb.append(ns.namespace);
            sb.append(',');
            sb.append(ns.errors); // namespace.errors
            sb.append(',');
            sb.append(ns.clientTimeouts); // command.timeout.client
            sb.append(',');
            sb.append(ns.serverTimeouts); // command.timeout.server
            sb.append(',');
            sb.append(ns.keyBusy); // namespace.key_busy
            sb.append(',');
            sb.append(ns.recordTooBig); // namespace.record_too_big
            sb.append(',');
            sb.append(ns.deviceOverload); // namespace.device_overload
            sb.append(',');
            sb.append(ns.bytesIn); //namespace.bytes_in
            sb.append(',');
            sb.append(ns.bytesOut); // namespace.bytes_out
            sb.append(',');
            writeLatencies(ns.latencies);
            sb.append(']');
        }
        sb.append("]]");
	}

	private void writeLatencies(List<LatencySnapshot> latencies) {
        sb.append('[');

        boolean comma = false;

        for (LatencySnapshot latency : latencies) {
            if (comma) {
                sb.append(',');
            }
            else {
                comma = true;
            }

            // {cluster,namespace}.latency.{read,write,batch,query}
            writeLatency(latency);
        }
        sb.append(']');
	}

    private void writeLatency(LatencySnapshot latency) {
        sb.append(latency.type.getLabel());
        sb.append('[');
        sb.append(latency.min);
        sb.append(',');
        sb.append(latency.max);
        sb.append(',');
        // Plain integer form; StringBuilder.append(double) would use exponent notation.
        sb.append(new BigDecimal(latency.sum).toPlainString());
        sb.append(',');
        sb.append(latency.count);
        sb.append(',');
        sb.append('[');

        long[] buckets = latency.bucketCounts;

        for (int i = 0; i < buckets.length; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(buckets[i]);
        }
        sb.append("]]");
    }

    private void writeLine() {
		try {
			sb.append(System.lineSeparator());
			writer.write(sb.toString());
			size += sb.length();
			writer.flush();

			if (maxSize > 0 && size >= maxSize) {
				writer.close();

				// This call is recursive since open() calls writeLine() to write the header.
				open();
			}
		}
		catch (IOException ioe) {
			enabled = false;

			try {
				writer.close();
			}
			catch (Throwable t) {
			}

			throw new AerospikeException(ioe);
		}
	}
}
