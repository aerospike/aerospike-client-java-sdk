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

import java.util.Objects;
import java.util.Random;
import java.util.concurrent.ExecutorService;

import com.aerospike.client.sdk.ael.BooleanExpression;
import com.aerospike.client.sdk.command.BackgroundQueryCommand;
import com.aerospike.client.sdk.command.BackgroundQueryNodeExecutor;
import com.aerospike.client.sdk.command.NodeStatus;
import com.aerospike.client.sdk.exp.Exp;
import com.aerospike.client.sdk.exp.Expression;
import com.aerospike.client.sdk.metrics.LatencyType;
import com.aerospike.client.sdk.policy.Behavior.Mode;
import com.aerospike.client.sdk.policy.Behavior.OpKind;
import com.aerospike.client.sdk.policy.Behavior.OpShape;
import com.aerospike.client.sdk.policy.ResolvedSettings;
import com.aerospike.client.sdk.query.Filter;
import com.aerospike.client.sdk.query.PreparedAel;
import com.aerospike.client.sdk.query.WhereClauseProcessor;
import com.aerospike.client.sdk.task.ExecuteTask;

/**
 * Builder for server-side background operations that run on entire sets.
 *
 * <p>Background operations execute asynchronously on the server and return
 * an {@link ExecuteTask} for monitoring completion. Unlike regular operations,
 * background operations:</p>
 * <ul>
 *   <li>Operate on entire sets (no specific keys)</li>
 *   <li>Run as server-side scans/queries</li>
 *   <li>Cannot be part of transactions</li>
 *   <li>Do not return record data, only completion status</li>
 *   <li>Support only UPDATE, DELETE, and TOUCH operations</li>
 * </ul>
 *
 * <p>Obtain instances via {@link BackgroundTaskSession}, which is accessed
 * through {@link Session#backgroundTask()}.</p>
 *
 * <p><b>Example:</b></p>
 * <pre>{@code
 * ExecuteTask task = session.backgroundTask()
 *     .update(customerDataSet)
 *     .filter(Filter.rangeByIndex("idx_customer_age", 30, 65))
 *     .where("$.age > 30")
 *     .bin("category").setTo("senior")
 *     .expireRecordAfter(Duration.ofDays(90))
 *     .execute();
 *
 * // Monitor completion
 * task.waitTillComplete();
 * System.out.println("Records processed: " + task.getRecordsRead());
 * }</pre>
 *
 * <p>String and {@link com.aerospike.client.sdk.query.PreparedAel} {@code where(...)}
 * residuals require server 8.2+ AEL support. Use programmatic {@link Exp} or
 * {@link Expression} residuals for baseline-compatible filtering.</p>
 *
 * @see BackgroundTaskSession
 * @see Session#backgroundTask()
 */
public class BackgroundOperationBuilder extends AbstractOperationBuilder<BackgroundOperationBuilder> implements FilterableOperation<BackgroundOperationBuilder> {
    private final DataSet dataset;
    private int recordsPerSecond = 0;
    private Filter filter;

    /**
     * Constructs a background operation builder.
     *
     * @param session The session to use for the operation
     * @param dataset The dataset (namespace + set) to operate on
     * @param opType The operation type (must be UPDATE, DELETE, or TOUCH)
     * @throws IllegalArgumentException if operation type is not UPDATE, DELETE, or TOUCH
     * @throws IllegalStateException if called within a transaction
     */
    public BackgroundOperationBuilder(Session session, DataSet dataset, OpType opType) {
        super(session, opType);

        // Validate operation type - only UPDATE, DELETE, TOUCH allowed
        if (opType != OpType.UPDATE && opType != OpType.DELETE && opType != OpType.TOUCH) {
            throw new IllegalArgumentException(
                "Background operations only support UPDATE, DELETE, and TOUCH. Got: " + opType);
        }

        // Validate no active transaction
        if (session.getCurrentTransaction() != null) {
            throw new IllegalStateException(
                "Background operations cannot be used within transactions");
        }

        this.dataset = dataset;
    }

    /**
     * Adds an explicit secondary-index filter that selects candidate records for the background
     * operation.
     *
     * <p>The filter is sent as the index access path. Any {@code where(...)} clause is sent beside
     * it as a residual filter expression that decides which candidate records are actually written,
     * deleted, or touched. Only one explicit filter can be attached.</p>
     *
     * @param filter the secondary-index filter to use as the access path
     * @return This builder for method chaining
     * @throws NullPointerException if {@code filter} is null
     * @throws IllegalArgumentException if an explicit filter is already attached
     */
    public BackgroundOperationBuilder filter(Filter filter) {
        Objects.requireNonNull(filter, "filter");
        if (this.filter != null) {
            throw new IllegalArgumentException("Only one explicit filter can be specified");
        }
        this.filter = filter;
        return this;
    }

    Filter getFilter() {
        return filter;
    }

    /**
     * Adds a where clause filter to the background operation using a AEL string.
     * The filter determines which records in the set will be affected.
     *
     * <p>When {@link #filter(Filter)} is also attached, the explicit filter selects secondary-index
     * candidates and this {@code where} clause is sent as the residual filter expression.</p>
     *
     * @param ael The AEL filter expression (e.g., "$.age > 30")
     * @param params The parameters to substitute into the AEL expression
     * @return This builder for method chaining
     */
    @Override
    public BackgroundOperationBuilder where(String ael, Object... params) {
        setWhereClause(createWhereClauseProcessor(ael, params));
        return this;
    }

    /**
     * Adds a where clause filter to the background operation using a BooleanExpression.
     * The filter determines which records in the set will be affected.
     *
     * <p>When {@link #filter(Filter)} is also attached, the explicit filter selects secondary-index
     * candidates and this {@code where} clause is sent as the residual filter expression.</p>
     *
     * @param ael The BooleanExpression filter
     * @return This builder for method chaining
     * @deprecated The programmatic AEL builder in {@code com.aerospike.client.sdk.ael} will be
     *     removed in the next major release. Use the string AEL or {@code PreparedAel}
     *     overload instead.
     */
    @Override
    @Deprecated(forRemoval = true)
    @SuppressWarnings("removal")
    public BackgroundOperationBuilder where(BooleanExpression ael) {
        setWhereClause(WhereClauseProcessor.from(ael));
        return this;
    }

    /**
     * Adds a where clause filter to the background operation using a PreparedAel.
     * The filter determines which records in the set will be affected.
     *
     * <p>When {@link #filter(Filter)} is also attached, the explicit filter selects secondary-index
     * candidates and this {@code where} clause is sent as the residual filter expression.</p>
     *
     * @param ael The PreparedAel filter
     * @param params Parameters to bind to the prepared AEL
     * @return This builder for method chaining
     */
    @Override
    public BackgroundOperationBuilder where(PreparedAel ael, Object... params) {
        setWhereClause(WhereClauseProcessor.from(ael, params));
        return this;
    }

    /**
     * Adds a where clause filter to the background operation using an Exp operation.
     * The filter determines which records in the set will be affected.
     *
     * <p>When {@link #filter(Filter)} is also attached, the explicit filter selects secondary-index
     * candidates and this {@code where} clause is sent as the residual filter expression.</p>
     *
     * @param exp The expression to validate the records against
     * @return This builder for method chaining
     */
    @Override
    public BackgroundOperationBuilder where(Exp exp) {
        setWhereClause(WhereClauseProcessor.from(exp));
        return this;
    }

    /**
     * Adds a where clause filter to the background operation using an Expression operation.
     * The filter determines which records in the set will be affected.
     *
     * <p>When {@link #filter(Filter)} is also attached, the explicit filter selects secondary-index
     * candidates and this {@code where} clause is sent as the residual filter expression.</p>
     *
     * @param e The expression to validate the records against
     * @return This builder for method chaining
     */
    @Override
    public BackgroundOperationBuilder where(Expression e) {
        setWhereClause(WhereClauseProcessor.from(e));
        return this;
    }

    /**
     * Rate limit the records per second processed by this background operation.
     *
     * <p>This can be used to limit the server-side load of background operations
     * to prevent them from impacting normal operations.</p>
     *
     * @param recordsPerSecond the maximum records per second to process (0 = unlimited)
     * @return This builder for method chaining
     */
    public BackgroundOperationBuilder recordsPerSecond(int recordsPerSecond) {
        this.recordsPerSecond = recordsPerSecond;
        return this;
    }

    /**
     * Not applicable for background operations since they operate on entire sets, not specific keys.
     *
     * @return This builder for method chaining (no-op)
     * @throws UnsupportedOperationException as this method is not applicable to background operations
     */
    @Override
    public BackgroundOperationBuilder failOnFilteredOut() {
        throw new UnsupportedOperationException(
            "failOnFilteredOut() is not applicable to background operations. " +
            "This method is only for key-based operations.");
    }

    /**
     * Not applicable for background operations since they operate on entire sets, not specific keys.
     *
     * @return This builder for method chaining (no-op)
     * @throws UnsupportedOperationException as this method is not applicable to background operations
     */
    @Override
    public BackgroundOperationBuilder includeMissingKeys() {
        throw new UnsupportedOperationException(
            "includeMissingKeys() is not applicable to background operations. " +
            "This method is only for key-based operations.");
    }

    /**
     * Execute the background operation on the server.
     *
     * <p>This method submits the operation to the server for asynchronous execution
     * and immediately returns an ExecuteTask that can be used to monitor progress
     * and completion.</p>
     *
     * @return ExecuteTask for monitoring the background operation
     * @throws com.aerospike.client.sdk.AerospikeException if the operation fails to start
     */
    public ExecuteTask execute() {
        Cluster cluster = session.getCluster();
        Node[] nodes = cluster.validateNodes();
        boolean latencyEnabled = cluster.isLatencyEnabled();

        cluster.addQueryCount(latencyEnabled);
        cluster.addBackgroundCount();

        boolean retryable = areOperationsRetryable(ops);

        ResolvedSettings settings = session.getBehavior().getSettings(
            retryable ? OpKind.WRITE_RETRYABLE : OpKind.WRITE_NON_RETRYABLE,
            OpShape.QUERY,
            Mode.ANY
        );

        // Set the ops to be valid based on the opType
        if (ops.isEmpty()) {
            switch (opType) {
            case DELETE:
                ops.add(Operation.delete());
                break;
            case TOUCH:
                ops.add(Operation.touch());
                break;
            default:
                throw AerospikeException.toException(
                        ResultCode.PARAMETER_ERROR, "No operations were passed to an update() running as a background task.");
            }
        }

        long taskId = new Random().nextLong();
        BackgroundQueryCommand cmd = buildCommand(cluster, settings, taskId, latencyEnabled);

        final NodeStatus status = new NodeStatus();

        long begin = (latencyEnabled) ? System.nanoTime() : 0L;

        try (ExecutorService es = cluster.getExecutorService()) {
            for (Node node : nodes) {
                es.submit(() -> {
                    try {
                        BackgroundQueryNodeExecutor exec = new BackgroundQueryNodeExecutor(cluster, cmd, node, status);
                        exec.execute();
                    }
                    catch (AerospikeException ae) {
                        status.setException(ae);
                    }
                    catch (Throwable t) {
                        status.setException(new AerospikeException(t));
                    }
                });
            }
        }

        status.checkException();

        if (latencyEnabled) {
            long elapsed = System.nanoTime() - begin;
            cluster.addLatency(LatencyType.QUERY, elapsed);
        }

        return new ExecuteTask(cluster, taskId, cmd.socketTimeout);
    }

    BackgroundQueryCommand buildCommand(
        Cluster cluster, ResolvedSettings settings, long taskId, boolean latencyEnabled
    ) {
        Expression filterExp = ael != null
            ? ael.toFilterExpression(session)
            : null;

        if (filterExp != null) {
            if (filterExp.isFromAelString()) {
                cluster.addAelFilterCount();
            }
            else {
                cluster.addExpFilterCount();
            }
        }

        cluster.addQueryOperateCount();

        return new BackgroundQueryCommand(cluster, dataset, taskId, opType,
            ops, getExpirationAsInt(), filter, filterExp, settings, recordsPerSecond,
            durableDeleteDefault, latencyEnabled);
    }

    // Note: areOperationsRetryable() is inherited from AbstractOperationBuilder
}

