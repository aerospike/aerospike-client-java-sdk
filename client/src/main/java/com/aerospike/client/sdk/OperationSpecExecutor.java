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

import java.util.ArrayList;
import java.util.List;

import com.aerospike.client.sdk.command.Batch;
import com.aerospike.client.sdk.command.BatchAttr;
import com.aerospike.client.sdk.command.BatchCommand;
import com.aerospike.client.sdk.command.BatchDelete;
import com.aerospike.client.sdk.command.BatchExecutor;
import com.aerospike.client.sdk.command.BatchNode;
import com.aerospike.client.sdk.command.BatchNodes;
import com.aerospike.client.sdk.command.BatchRead;
import com.aerospike.client.sdk.command.BatchRecord;
import com.aerospike.client.sdk.command.BatchSingle;
import com.aerospike.client.sdk.command.BatchStatus;
import com.aerospike.client.sdk.command.BatchUDF;
import com.aerospike.client.sdk.command.BatchWrite;
import com.aerospike.client.sdk.command.DeleteExecutor;
import com.aerospike.client.sdk.command.ExistsExecutor;
import com.aerospike.client.sdk.command.IBatchCommand;
import com.aerospike.client.sdk.command.OperateArgs;
import com.aerospike.client.sdk.command.OperateReadCommand;
import com.aerospike.client.sdk.command.OperateReadExecutor;
import com.aerospike.client.sdk.command.OperateWriteCommand;
import com.aerospike.client.sdk.command.OperateWriteExecutor;
import com.aerospike.client.sdk.command.ReadAttr;
import com.aerospike.client.sdk.command.ReadCommand;
import com.aerospike.client.sdk.command.ReadExecutor;
import com.aerospike.client.sdk.command.TouchExecutor;
import com.aerospike.client.sdk.command.Txn;
import com.aerospike.client.sdk.command.TxnMonitor;
import com.aerospike.client.sdk.command.UdfCommand;
import com.aerospike.client.sdk.command.UdfExecutor;
import com.aerospike.client.sdk.command.WriteCommand;
import com.aerospike.client.sdk.exp.Expression;
import com.aerospike.client.sdk.metrics.LatencyType;
import com.aerospike.client.sdk.policy.Behavior;
import com.aerospike.client.sdk.policy.Behavior.Mode;
import com.aerospike.client.sdk.policy.Behavior.OpKind;
import com.aerospike.client.sdk.policy.Behavior.OpShape;
import com.aerospike.client.sdk.policy.ResolvedSettings;
import com.aerospike.client.sdk.tend.Partitions;

/**
 * Executor for heterogeneous batch operations.
 * This class converts OperationSpec objects to the appropriate BatchRecord types
 * and executes them as a single batch operation.
 *
 * <p>The executor handles mixed operation types including:
 * <ul>
 *   <li>Write operations (upsert, update, insert, replace) - converted to BatchWrite</li>
 *   <li>Delete operations - converted to BatchDelete</li>
 *   <li>Touch operations - converted to BatchWrite with Operation.touch()</li>
 *   <li>Exists operations - converted to BatchRead with no bins</li>
 *   <li>Query/read operations - converted to BatchRead with specified bins</li>
 * </ul>
 * </p>
 */
class OperationSpecExecutor {

    /**
     * Resolve the TTL for an operation spec.
     * Resolution order: spec explicit > chain default > server default (0).
     */
    private static long resolveTtl(OperationSpec spec, long defaultExpirationInSeconds) {
        if (spec.hasExplicitExpiration()) {
            return spec.getExpirationInSeconds();
        }
        if (defaultExpirationInSeconds != AbstractOperationBuilder.NOT_EXPLICITLY_SET) {
            return defaultExpirationInSeconds;
        }
        return AbstractOperationBuilder.TTL_SERVER_DEFAULT;
    }

    /**
     * Execute a batch of heterogeneous operations with errors embedded in the stream.
     * Used by async paths where error routing is handled at the builder level.
     */
    public static RecordStream execute(
        Session session, List<OperationSpec> specs, Expression defaultWhereClause,
        long defaultExpirationInSeconds, Txn txn, boolean notInAnyTransaction,
        Boolean durableDeleteDefault
    ) {
        return execute(session, specs, defaultWhereClause, defaultExpirationInSeconds, txn,
            notInAnyTransaction, ErrorDisposition.IN_STREAM, durableDeleteDefault);
    }

    /**
     * Execute a batch of heterogeneous operations with the given error disposition.
     *
     * @param session the session to use for execution
     * @param specs the list of operation specifications
     * @param defaultWhereClause optional default filter for operations without explicit where clause
     * @param defaultExpirationInSeconds default TTL for operations without explicit expiration (NOT_EXPLICITLY_SET if not set)
     * @param txn optional transaction to use
     * @param notInAnyTransaction disallow implicit transactions
     * @param disposition how to handle per-record errors (throw, embed in stream, or dispatch to handler)
     * @return RecordStream containing the results of all operations
     */
    public static RecordStream execute(
        Session session, List<OperationSpec> specs, Expression defaultWhereClause,
        long defaultExpirationInSeconds, Txn txn, boolean notInAnyTransaction,
        ErrorDisposition disposition, Boolean durableDeleteDefault
    ) {
        if (specs.isEmpty()) {
            return new RecordStream();
        }

        Cluster cluster = session.getCluster();
        boolean latencyEnabled = cluster.isLatencyEnabled();
        long begin = (latencyEnabled) ? System.nanoTime() : 0L;

        // Single-key optimization: bypass batch infrastructure for single-spec, single-key operations
        if (specs.size() == 1) {
            OperationSpec spec = specs.get(0);
            List<Key> keys = spec.getKeys();

            if (keys.size() == 1) {
                Key key = keys.get(0);
                Expression filterExp = spec.getWhereClause() != null ?
                    spec.getWhereClause() : defaultWhereClause;

                if (filterExp != null) {
                    if (filterExp.isFromAelString()) {
                        cluster.addAelFilterCount();
                    }
                    else {
                        cluster.addExpFilterCount();
                    }
                }

                return executeSingleKey(session, spec, key, filterExp, defaultExpirationInSeconds,
                    txn, disposition, durableDeleteDefault, latencyEnabled, begin);
            }
        }

        // TODO Track count of keys in builders, so it can be used here.
        List<BatchRecord> records = new ArrayList<>(512);
        List<Class<?>> readMappingPerRecord = new ArrayList<>(512);
        Behavior behavior = session.getBehavior();
        // TODO: Put in hashmap
        BatchAttr attr = new BatchAttr();
        BatchStatus status = new BatchStatus(cluster, latencyEnabled);
        AerospikeException except = null;
        String namespace = null;
        boolean multipleNamespaces = false;
        boolean includeMissingKeys = false;
        boolean failOnFilteredOut = false;
        Mode mode = Mode.AP;
        boolean linearize = false;
        boolean hasWrite = false;
        // A batch retry resends every record on the node, so the batch is retryable only if all of
        // its writes are.
        boolean writesRetryable = true;

        for (OperationSpec spec : specs) {
            // Set isIncludeMissingKeys if any spec has isIncludeMissingKeys.
            if (spec.isIncludeMissingKeys()) {
                includeMissingKeys = true;
            }

            if (spec.isFailOnFilteredOut()) {
                failOnFilteredOut = true;
            }

            Expression filterExp = spec.getWhereClause();

            if (filterExp != null) {
                int size = spec.getKeys().size();

                if (filterExp.isFromAelString()) {
                    cluster.addAelFilterCount(size);
                }
                else {
                    cluster.addExpFilterCount(size);
                }
            }

            // Create BatchRecord(s) for each key in this spec
            for (Key key : spec.getKeys()) {
                if (!multipleNamespaces) {
                    if (namespace == null) {
                        namespace = key.namespace;
                    }
                    else if (!namespace.equals(key.namespace)) {
                        multipleNamespaces = true;
                        namespace = null;
                    }
                }

                Partitions partitions;

                try {
                    partitions = cluster.getPartitions(key.namespace);
                }
                catch (AerospikeException ae) {
                    // Create record and set to error state.
                    BatchRecord rec = new BatchRecord(key, false);
                    rec.setError(ae, false);
                    records.add(rec);
                    readMappingPerRecord.add(null);

                    if (except == null) {
                        except = ae;
                    }
                    continue;
                }

                boolean scMode = partitions.scMode;
                BatchRecord rec;

                if (spec.isQuery()) {
                    // Query (read) operation
                    ResolvedSettings settings = behavior.getSettings(OpKind.READ, OpShape.BATCH, scMode);
                    int ttl = settings.getResetTtlOnReadAtPercent();

                    attr.setRead(settings, scMode);

                    if (attr.linearize) {
                        linearize = true;
                    }

                    List<Operation> ops = spec.getOperations();
                    if (ops != null && !ops.isEmpty()) {
                        // Use operations for CDT reads, selectFrom, etc.
                        rec = new BatchRead(key, spec.getWhereClause(), attr, ttl, ops);
                    }
                    else if (spec.getProjectedBins() != null) {
                        if (spec.getProjectedBins().length > 0) {
                            // Read specific bins
                            rec = new BatchRead(key, spec.getWhereClause(), attr, ttl, spec.getProjectedBins());
                        } else {
                            // Empty array = withNoBins (header only)
                            rec = new BatchRead(key, spec.getWhereClause(), attr, ttl, false);
                        }
                    }
                    else {
                        // null = Read all bins (default)
                        rec = new BatchRead(key, spec.getWhereClause(), attr, ttl, true);
                    }
                }
                else if (spec.getOpType() == OpType.EXISTS) {
                    ResolvedSettings settings = behavior.getSettings(OpKind.READ, OpShape.BATCH, scMode);
                    int ttl = settings.getResetTtlOnReadAtPercent();

                    attr.setRead(settings, scMode);

                    if (attr.linearize) {
                        linearize = true;
                    }

                    rec = new BatchRead(key, spec.getWhereClause(), attr, ttl, false);
                }
                else {
                    OpKind writeKind = AbstractOperationBuilder.writeKind(
                        spec.getOpType(), spec.getGeneration(), spec.getOperations());
                    ResolvedSettings settings = behavior.getSettings(writeKind, OpShape.BATCH, scMode);
                    hasWrite = true;

                    if (writeKind == OpKind.WRITE_NON_RETRYABLE) {
                        writesRetryable = false;
                    }

                    switch (spec.getOpType()) {
                    case UPSERT:
                    case UPDATE:
                    case INSERT:
                    case REPLACE:
                    case REPLACE_IF_EXISTS:
                        attr.setWrite(settings, spec.getOpType(), durableDeleteDefault, spec.getDurableDelete());
                        rec = new BatchWrite(key, attr, spec);
                        break;

                    case TOUCH:
                        attr.setTouch(settings);
                        rec = new BatchWrite(key, attr, spec, List.of(Operation.touch()), OpType.TOUCH);
                        break;

                    case DELETE:
                        attr.setDelete(settings, durableDeleteDefault, spec.getDurableDelete());
                        rec = new BatchDelete(key, attr, spec);
                        break;

                    case UDF:
                        attr.setUDF(settings, spec.getOpType(), durableDeleteDefault, spec.getDurableDelete());
                        Expression udfWhereClause = spec.getWhereClause() != null ? spec.getWhereClause() : defaultWhereClause;
                        Value[] udfArgs = spec.getUdfArguments();
                        int udfTtl = (int) resolveTtl(spec, defaultExpirationInSeconds);
                        rec = new BatchUDF(key, udfWhereClause, attr, spec.getUdfPackageName(),
                            spec.getUdfFunctionName(), udfArgs != null ? udfArgs : new Value[0], udfTtl);
                        break;

                    default:
                        throw new IllegalStateException("Unknown operation type: " + spec.getOpType());
                    }
                }

                if (scMode) {
                    mode = Mode.CP;
                }

                records.add(rec);
                Class<?> readHint = (spec.isQuery() || spec.isUdf()) ? spec.getReadMappingClass() : null;
                readMappingPerRecord.add(readHint);
            }
        }

        if (except != null) {
            // Fatal if no key requests were generated on initialization.
            if (records.size() == 0) {
                throw except;
            }
            else {
                status.batchKeyError(except);
            }
        }

        OpKind kind = !hasWrite ? OpKind.READ :
            writesRetryable ? OpKind.WRITE_RETRYABLE : OpKind.WRITE_NON_RETRYABLE;
        ResolvedSettings settings = behavior.getSettings(kind, OpShape.BATCH, mode);

        // Note: latency namespace will be null when at least one key has a different namespace.
        BatchCommand parent = new BatchCommand(cluster, null, txn, namespace, records,
            defaultWhereClause, includeMissingKeys, failOnFilteredOut, linearize, latencyEnabled,
            settings);

        List<BatchNode> bns = BatchNodes.generate(cluster, parent, records, status);

        IBatchCommand[] commands = new IBatchCommand[bns.size()];
        int count = 0;

        for (BatchNode bn : bns) {
            if (bn.offsetsSize == 1) {
                int i = bn.offsets[0];
                BatchRecord rec = records.get(i);

                switch (rec.getType()) {
                case BATCH_READ:
                    commands[count++] = new BatchSingle.ReadRecordSync(cluster, parent,
                        (BatchRead)rec, status, bn.node);
                    break;

                case BATCH_WRITE:
                    commands[count++] = new BatchSingle.OperateRecordSync(cluster, parent,
                        (BatchWrite)rec, status, bn.node);
                    break;

                case BATCH_UDF:
                    commands[count++] = new BatchSingle.Udf(cluster, parent, (BatchUDF)rec, status,
                        bn.node);
                    break;

                case BATCH_DELETE:
                    commands[count++] = new BatchSingle.Delete(cluster, parent,
                        (BatchDelete)rec, status, bn.node);
                    break;
               }
            }
            else {
                commands[count++] = new Batch.OperateListSync(cluster, parent, bn, records, status);
            }
        }

        cluster.addBatchCount(latencyEnabled);
        cluster.addBlockingCount();

        if (txn != null) {
            TxnMonitor.addKeysBatchReadWrite(txn, session, records);
            BatchExecutor.execute(cluster, commands, status);
        }
        else if (!notInAnyTransaction && hasWrite && mode == Mode.CP &&
            cluster.allowImplicitBatchWriteTransactions()) {
            // Create implicit transaction for the batch.
            session.doInTransaction(txnSession -> {
                TxnMonitor.addKeysBatchReadWrite(txnSession.getCurrentTransaction(), txnSession, records);
                BatchExecutor.execute(cluster, commands, status);
            });
        }
        else {
            BatchExecutor.execute(cluster, commands, status);
        }

        AsyncRecordStream recordStream = new AsyncRecordStream(records.size());

        try {
            for (int i = 0; i < records.size(); i++) {
                BatchRecord br = records.get(i);

                if (!shouldIncludeResult(br.resultCode, includeMissingKeys, failOnFilteredOut, br.hasWrite, true)) {
                    continue;
                }

                Class<?> readHint = i < readMappingPerRecord.size() ? readMappingPerRecord.get(i) : null;
                Session mappingSession = readHint == null ? null : session;
                RecordResult result = createBatchRecordResult(
                    br, settings, i, mappingSession, readHint);

                AbstractFilterableBuilder.routeBatchResult(
                    result, br.resultCode, disposition, recordStream, br.hasWrite);
            }

            RecordStream rs = new RecordStream(recordStream);

            if (latencyEnabled) {
                long elapsed = System.nanoTime() - begin;
                cluster.addLatency(LatencyType.BATCH, elapsed);
            }

            return includeMissingKeys ? rs.markMissingKeysExpected() : rs;
        }
        finally {
            recordStream.complete();
        }
    }

    /**
     * Build RecordStream from batch results, respecting includeMissingKeys and failOnFilteredOut flags.
     */
    /*
    private static RecordStream buildRecordStream(List<BatchRecord> batchRecords,
                                                   List<OperationSpec> specs,
                                                   Settings settings) {
        List<RecordResult> results = new ArrayList<>();

        int recordIndex = 0;

        for (OperationSpec spec : specs) {
            for (int keyIndex = 0; keyIndex < spec.getKeys().size(); keyIndex++) {
                BatchRecord br = batchRecords.get(recordIndex);

                // Determine if we should include this result
                boolean includeResult = shouldIncludeResult(br.resultCode, spec);

                if (includeResult) {
                    RecordResult result;
                    if (settings.getStackTraceOnException() && AbstractFilterableBuilder.isActionableError(br.resultCode, spec.isIncludeMissingKeys())) {
                        result = new RecordResult(
                            br,
                            AerospikeException.resultCodeToException(br.resultCode, null, br.inDoubt),
                            recordIndex);
                    } else {
                        result = new RecordResult(br, recordIndex);
                    }
                    results.add(result);
                }

                recordIndex++;
            }
        }

        return new RecordStream(results, 0);
    }
*/
    /**
     * Determine if a result should be included based on result code and operation flags.
     */
/*
    private static boolean shouldIncludeResult(int resultCode, OperationSpec spec) {
        return shouldIncludeResult(resultCode, spec.isIncludeMissingKeys(), spec.isFailOnFilteredOut());
    }
*/
    /**
     * Determine if a result should be included based on result code, flags, and operation context.
     * FILTERED_OUT: batch writes always include; otherwise depends on failOnFilteredOut.
     * KEY_NOT_FOUND: writes always include; reads depend on includeMissingKeys.
     */
    private static boolean shouldIncludeResult(int resultCode, boolean includeMissingKeys,
            boolean failOnFilteredOut, boolean hasWrite, boolean isBatch) {
        switch (resultCode) {
        case ResultCode.OK:
            return true;
        case ResultCode.FILTERED_OUT:
            if (isBatch && hasWrite) {
                return true;
            }
            return failOnFilteredOut;
        case ResultCode.KEY_NOT_FOUND_ERROR:
            if (hasWrite) {
                return true;
            }
            return includeMissingKeys;
        default:
            return true;
        }
    }

    /**
     * Execute a single-key operation using direct point executors, bypassing batch infrastructure.
     * This is more efficient than going through BatchNodes, BatchRecord, and BatchExecutor.
     */
    private static RecordStream executeSingleKey(
        Session session, OperationSpec spec, Key key, Expression filterExp,
        long defaultExpirationInSeconds, Txn txn, ErrorDisposition disposition,
        Boolean durableDeleteDefault, boolean latencyEnabled, long begin
    ) {
        Cluster cluster = session.getCluster();
        Behavior behavior = session.getBehavior();
        Partitions partitions;

        try {
            partitions = cluster.getPartitions(key.namespace);
        }
        catch (AerospikeException ae) {
            return handleSingleKeyError(key, ae, spec, disposition);
        }

        boolean scMode = partitions.scMode;
        boolean includeMissingKeys = spec.isIncludeMissingKeys();
        boolean failOnFilteredOut = spec.isFailOnFilteredOut();
        long ttl = resolveTtl(spec, defaultExpirationInSeconds);
        LatencyType latencyType;
        RecordStream rs;

        cluster.addPointCount(latencyEnabled);
        cluster.addBlockingCount();

        try {
            switch (spec.getOpType()) {
            case null:
                latencyType = LatencyType.READ;
                rs = executeSingleKeyRead(session, cluster, behavior, partitions, spec, key,
                    filterExp, txn, scMode, includeMissingKeys, failOnFilteredOut, disposition,
                    latencyEnabled);
                break;

            case EXISTS:
                latencyType = LatencyType.READ;
                rs = executeSingleKeyExists(session, cluster, behavior, partitions, spec, key,
                    filterExp, txn, scMode, failOnFilteredOut, latencyEnabled);
                break;

            case TOUCH:
                latencyType = LatencyType.WRITE;
                rs = executeSingleKeyTouch(session, cluster, behavior, partitions, spec, key,
                    filterExp, ttl, txn, scMode, failOnFilteredOut, latencyEnabled);
                break;

            case DELETE:
                latencyType = LatencyType.WRITE;
                rs = executeSingleKeyDelete(session, cluster, behavior, partitions, spec, key,
                    filterExp, txn, scMode, failOnFilteredOut, durableDeleteDefault, latencyEnabled);
                break;

            case UDF:
                latencyType = LatencyType.WRITE;
                rs = executeSingleKeyUdf(session, cluster, behavior, partitions, spec, key,
                    filterExp, ttl, txn, scMode, includeMissingKeys, failOnFilteredOut,
                    durableDeleteDefault, disposition, latencyEnabled);
                break;

            default:
                latencyType = LatencyType.WRITE;
                rs = executeSingleKeyWrite(session, cluster, behavior, partitions, spec, key,
                    filterExp, ttl, txn, scMode, includeMissingKeys, failOnFilteredOut,
                    durableDeleteDefault, disposition, latencyEnabled);
                break;
            }

            if (latencyEnabled) {
                long elapsed = System.nanoTime() - begin;
                cluster.addLatency(latencyType, elapsed);
            }

            return rs;
        }
        catch (AerospikeException ae) {
            return handleSingleKeyError(key, ae, spec, disposition);
        }
    }

    private static RecordStream handleSingleKeyError(
        Key key, AerospikeException ae, OperationSpec spec, ErrorDisposition disposition
    ) {
        if (ae.getResultCode() == ResultCode.KEY_NOT_FOUND_ERROR && spec.isQuery()) {
            return spec.isIncludeMissingKeys() ? streamNotFound(key) : new RecordStream();
        }

        boolean hasWrite = spec.getOpType() != null;
        if (!shouldIncludeResult(ae.getResultCode(), spec.isIncludeMissingKeys(), spec.isFailOnFilteredOut(), hasWrite, false)) {
            return new RecordStream();
        }

        return switch (disposition) {
            case ErrorDisposition.Throw ignored -> throw ae;
            case ErrorDisposition.InStream ignored -> new RecordStream(new RecordResult(key, ae, 0));
            case ErrorDisposition.Handler h -> {
                h.errorHandler().handle(key, 0, ae);
                yield new RecordStream();
            }
        };
    }

    /**
     * Execute a single-key read operation using ReadExecutor or OperateReadExecutor.
     */
    private static RecordStream executeSingleKeyRead(
        Session session, Cluster cluster, Behavior behavior, Partitions partitions,
        OperationSpec spec, Key key, Expression filterExp, Txn txn,
        boolean scMode, boolean includeMissingKeys, boolean failOnFilteredOut,
        ErrorDisposition disposition, boolean latencyEnabled
    ) {
        ResolvedSettings settings = behavior.getSettings(OpKind.READ, OpShape.POINT, scMode);
        ReadAttr attr = new ReadAttr(partitions, settings);

        if (txn != null) {
            txn.prepareRead(key.namespace);
        }

        List<Operation> ops = spec.getOperations();
        Record rec;

        if (ops != null && !ops.isEmpty()) {
            OperateArgs operateArgs = new OperateArgs(ops);
            OperateReadCommand cmd = new OperateReadCommand(cluster, partitions, txn, key, ops, operateArgs,
                filterExp, failOnFilteredOut, settings, attr, latencyEnabled);
            OperateReadExecutor exec = new OperateReadExecutor(cluster, cmd);
            exec.execute();
            rec = exec.getRecord();
        }
        else {
            String[] binNames = spec.getProjectedBins();
            // withNoBins is true ONLY if explicitly set (empty array), not if null (null = read all bins)
            boolean withNoBins = binNames != null && binNames.length == 0;
            ReadCommand cmd = new ReadCommand(cluster, partitions, txn, key, binNames, withNoBins,
                filterExp, failOnFilteredOut, settings, attr, latencyEnabled);
            ReadExecutor exec = new ReadExecutor(cluster, cmd);
            exec.execute();
            rec = exec.getRecord();
            if (rec == null && exec.getResultCode() == ResultCode.FILTERED_OUT) {
                return new RecordStream();
            }
        }

        return createRecordStream(session, key, rec, includeMissingKeys, spec.getReadMappingClass());
    }

    /**
     * Execute a single-key write operation using OperateWriteExecutor.
     */
    private static RecordStream executeSingleKeyWrite(
        Session session, Cluster cluster, Behavior behavior, Partitions partitions,
        OperationSpec spec, Key key, Expression filterExp, long ttl, Txn txn,
        boolean scMode, boolean includeMissingKeys, boolean failOnFilteredOut,
        Boolean durableDeleteDefault, ErrorDisposition disposition, boolean latencyEnabled
    ) {
        int gen = spec.getGeneration();
        List<Operation> ops = spec.getOperations();
        OpType opType = spec.getOpType();
        ResolvedSettings settings = behavior.getSettings(
            AbstractOperationBuilder.writeKind(opType, gen, ops), OpShape.POINT, scMode);

        if (txn != null) {
            TxnMonitor.addKey(txn, session, key);
        }

        OperateArgs operateArgs = new OperateArgs(ops);
        OperateWriteCommand cmd = new OperateWriteCommand(cluster, partitions, txn, key, ops, operateArgs,
            opType, gen, (int) ttl, filterExp, failOnFilteredOut, settings, durableDeleteDefault,
            spec.getDurableDelete(), latencyEnabled);
        OperateWriteExecutor exec = new OperateWriteExecutor(cluster, cmd);
        exec.execute();
        Record rec = exec.getRecord();

        return createRecordStream(session, key, rec, includeMissingKeys, spec.getReadMappingClass());
    }

    private static RecordStream createRecordStream(
        Session session, Key key, Record rec, boolean includeMissingKeys, Class<?> readMappingClass
    ) {
        if (rec != null) {
            Session mappingSession = readMappingClass == null ? null : session;
            return new RecordStream(key, rec, mappingSession, readMappingClass);
        }
        else if (includeMissingKeys) {
            return streamNotFound(key);
        }
        return new RecordStream();
    }

    /**
     * Execute a single-key exists operation using ExistsExecutor.
     */
    private static RecordStream executeSingleKeyExists(
        Session session, Cluster cluster, Behavior behavior, Partitions partitions,
        OperationSpec spec, Key key, Expression filterExp, Txn txn,
        boolean scMode, boolean failOnFilteredOut, boolean latencyEnabled
    ) {
        ResolvedSettings settings = behavior.getSettings(OpKind.READ, OpShape.POINT, scMode);
        ReadAttr attr = new ReadAttr(partitions, settings);

        if (txn != null) {
            txn.prepareRead(key.namespace);
        }

        ReadCommand cmd = new ReadCommand(cluster, partitions, txn, key, null, true,
            filterExp, failOnFilteredOut, settings, attr, latencyEnabled);
        ExistsExecutor exec = new ExistsExecutor(cluster, cmd);
        exec.execute();

        return streamExisted(key, exec.exists());
    }

    /**
     * Execute a single-key touch operation using TouchExecutor.
     */
    private static RecordStream executeSingleKeyTouch(
        Session session, Cluster cluster, Behavior behavior, Partitions partitions,
        OperationSpec spec, Key key, Expression filterExp, long ttl, Txn txn,
        boolean scMode, boolean failOnFilteredOut, boolean latenycEnabled
    ) {
        int gen = spec.getGeneration();
        ResolvedSettings settings = behavior.getSettings(
            AbstractOperationBuilder.writeKind(OpType.TOUCH, gen, null), OpShape.POINT, scMode);

        if (txn != null) {
            TxnMonitor.addKey(txn, session, key);
        }

        WriteCommand cmd = new WriteCommand(cluster, partitions, txn, key, OpType.TOUCH,
            gen, (int) ttl, filterExp, failOnFilteredOut, settings, latenycEnabled);
        TouchExecutor exec = new TouchExecutor(cluster, cmd);
        exec.execute();

        return streamExisted(key, exec.touched());
    }

    /**
     * Execute a single-key delete operation using DeleteExecutor.
     */
    private static RecordStream executeSingleKeyDelete(
        Session session, Cluster cluster, Behavior behavior, Partitions partitions,
        OperationSpec spec, Key key, Expression filterExp, Txn txn,
        boolean scMode, boolean failOnFilteredOut, Boolean durableDeleteDefault,
        boolean latenycEnabled
    ) {
        int gen = spec.getGeneration();
        int ttl = (int) spec.getExpirationInSeconds();
        ResolvedSettings settings = behavior.getSettings(
            AbstractOperationBuilder.writeKind(OpType.DELETE, gen, null), OpShape.POINT, scMode);

        if (txn != null) {
            TxnMonitor.addKey(txn, session, key);
        }

        WriteCommand cmd = new WriteCommand(cluster, partitions, txn, key, OpType.DELETE,
            gen, ttl, filterExp, failOnFilteredOut, settings, durableDeleteDefault,
            spec.getDurableDelete(), latenycEnabled);
        DeleteExecutor exec = new DeleteExecutor(cluster, cmd);
        exec.execute();

        return streamExisted(key, exec.existed());
     }

    /**
     * Execute a single-key UDF operation.
     * UDF execution requires server-side Lua functions to be registered.
     */
    private static RecordStream executeSingleKeyUdf(
        Session session, Cluster cluster, Behavior behavior, Partitions partitions,
        OperationSpec spec, Key key, Expression where, long ttl, Txn txn,
        boolean scMode, boolean includeMissingKeys, boolean failOnFilteredOut,
        Boolean durableDeleteDefault, ErrorDisposition disposition, boolean latenycEnabled
    ) {
        ResolvedSettings settings = behavior.getSettings(
            AbstractOperationBuilder.writeKind(OpType.UDF, 0, null), OpShape.POINT, scMode);

        if (txn != null) {
            TxnMonitor.addKey(txn, session, key);
        }

        UdfCommand cmd = new UdfCommand(cluster, partitions, txn, key, spec, (int)ttl, where,
            failOnFilteredOut, settings, durableDeleteDefault, spec.getDurableDelete(),
            latenycEnabled);

        cluster.addUdfCount();

        UdfExecutor exec = new UdfExecutor(cluster, cmd);
        exec.execute();

        Record rec = exec.getRecord();

        if (rec != null) {
            Object udfResult = extractUdfResult(rec);
            Class<?> readMappingClass = spec.getReadMappingClass();
            Session mappingSession = readMappingClass == null ? null : session;
            return new RecordStream(new RecordResult(key, udfResult, 0, mappingSession, readMappingClass));
        }
        else if (includeMissingKeys) {
            return streamNotFound(key);
        }

        return new RecordStream();
    }

    private static RecordStream streamExisted(Key key, boolean existed) {
        if (existed) {
            return new RecordStream(new RecordResult(key, 0));
        }
        else {
            return streamNotFound(key);
        }
    }

    /**
     * A stream holding the one missing key the caller asked to see. The entry is marked expected, so
     * inspecting it does not throw - see {@link RecordStream#markMissingKeysExpected()}.
     */
    @SuppressWarnings("resource")
    private static RecordStream streamNotFound(Key key) {
        return new RecordStream(new RecordResult(key, ResultCode.KEY_NOT_FOUND_ERROR, SubCode.NONE,
            ResultCode.getResultString(ResultCode.KEY_NOT_FOUND_ERROR), 0, false))
            .markMissingKeysExpected();
    }

    /**
     * Build a {@link RecordResult} from a {@link BatchRecord}, handling the special case for
     * typed batch UDF results. Successful UDF records with a read-mapping class need the
     * return value extracted from {@code record.bins["SUCCESS"]} so that
     * {@link RecordResult#udfResultAsObject()} can map it. The generic BatchRecord constructor
     * does not do this, so we use the UDF-specific RecordResult constructor for that case.
     * All other records (non-UDF, non-typed, or errors) go through the standard path which
     * preserves resultCode and exception info.
     */
    private static RecordResult createBatchRecordResult(
        BatchRecord br, ResolvedSettings settings, int index,
        Session mappingSession, Class<?> readMappingClass
    ) {
        if (br.getType() == BatchRecord.Type.BATCH_UDF && readMappingClass != null
                && br.resultCode == ResultCode.OK) {
            Object udfResult = extractUdfResult(br.record);
            return new RecordResult(br.key, udfResult, index, mappingSession, readMappingClass);
        }
        return AbstractFilterableBuilder.createRecordResultFromBatchRecord(
            br, settings, index, mappingSession, readMappingClass);
    }

    /**
     * Extract the UDF return value from a record.
     * UDFs typically return their result in a special bin.
     */
    private static Object extractUdfResult(Record record) {
        if (record == null || record.bins == null) {
            return null;
        }
        Object result = record.bins.get("SUCCESS");
        if (result != null) {
            return result;
        }
        Object failure = record.bins.get("FAILURE");
        if (failure != null) {
            throw AerospikeException.toException(ResultCode.UDF_BAD_RESPONSE, "UDF execution failed: " + failure);
        }
        if (record.bins.size() == 1) {
            return record.bins.values().iterator().next();
        }
        return record.bins;
    }
}
