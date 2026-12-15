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
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Function;

import com.aerospike.client.sdk.CdtGetOrRemoveBuilder.CdtOperation;
import com.aerospike.client.sdk.Value.HLLValue;
import com.aerospike.client.sdk.ael.BooleanExpression;
import com.aerospike.client.sdk.cdt.ListOperation;
import com.aerospike.client.sdk.cdt.ListOrder;
import com.aerospike.client.sdk.cdt.MapOperation;
import com.aerospike.client.sdk.cdt.path.CdtPathExpressionAel;
import com.aerospike.client.sdk.exp.Exp;
import com.aerospike.client.sdk.exp.ExpReadFlags;
import com.aerospike.client.sdk.exp.Expression;
import com.aerospike.client.sdk.operation.BitOperation;
import com.aerospike.client.sdk.operation.HLLOperation;
import com.aerospike.client.sdk.operation.StringOperation;
import com.aerospike.client.sdk.query.PreparedAel;

/**
 * Builder for bin-level read operations in query contexts.
 *
 * <p>This builder is used by {@link ChainableQueryBuilder} for query operations
 * and only supports read operations (no write operations like setTo, insertFrom, etc.)</p>
 *
 * <p>Example usage:</p>
 * <pre>{@code
 * // Simple read
 * session.query(key)
 *     .bin("name").get()
 *     .bin("ageIn20Years").selectFrom("$.age + 20")
 *     .execute();
 *
 * // CDT read operations
 * session.query(key)
 *     .bin("settings").onMapKey("theme").getValues()
 *     .bin("scores").onListIndex(0).getValues()
 *     .execute();
 * }</pre>
 */
public final class QueryBinBuilder<P> implements CdtOperationAcceptor<P> {
    private final ChainableQueryBuilder queryBuilder;
    private final String binName;
    private final Function<ChainableQueryBuilder, P> wrapParent;

    QueryBinBuilder(ChainableQueryBuilder queryBuilder, String binName) {
        this(queryBuilder, binName, identityParent());
    }

    QueryBinBuilder(ChainableQueryBuilder queryBuilder, String binName, Function<ChainableQueryBuilder, P> wrapParent) {
        this.queryBuilder = queryBuilder;
        this.binName = binName;
        this.wrapParent = wrapParent;
    }

    @SuppressWarnings("unchecked")
    private static <P> Function<ChainableQueryBuilder, P> identityParent() {
        return (Function<ChainableQueryBuilder, P>) Function.<ChainableQueryBuilder>identity();
    }

    private P wrapResult() {
        return wrapParent.apply(queryBuilder);
    }

    // ========================================
    // CdtOperationAcceptor implementation
    // ========================================

    @Override
    public void acceptOp(Operation op) {
        queryBuilder.addOperation(op);
    }

    @Override
    public P getParentBuilder() {
        return wrapResult();
    }

    /**
     * Create a read bin operation.
     *
     * @return the query builder for method chaining
     */
    public P get() {
        queryBuilder.addOperation(Operation.get(binName));
        return wrapResult();
    }

    /**
     * Read the number of entries in the map bin.
     *
     * @return the query builder for method chaining
     */
    public P mapSize() {
        queryBuilder.addOperation(MapOperation.size(binName));
        return wrapResult();
    }

    /**
     * Read the number of elements in the list bin.
     *
     * @return the query builder for method chaining
     */
    public P listSize() {
        queryBuilder.addOperation(ListOperation.size(binName));
        return wrapResult();
    }

    /**
     * Read the element at {@code index} from the list bin.
     *
     * @param index list index (0-based)
     * @return the query builder for method chaining
     */
    public P listGet(int index) {
        queryBuilder.addOperation(ListOperation.get(binName, index));
        return wrapResult();
    }

    /**
     * Read from {@code index} through the end of the list bin.
     *
     * @param index start index (0-based)
     * @return the query builder for method chaining
     */
    public P listGetRange(int index) {
        queryBuilder.addOperation(ListOperation.getRange(binName, index));
        return wrapResult();
    }

    /**
     * Read {@code count} elements starting at {@code index} from the list bin.
     *
     * @param index start index (0-based)
     * @param count number of elements
     * @return the query builder for method chaining
     */
    public P listGetRange(int index, int count) {
        queryBuilder.addOperation(ListOperation.getRange(binName, index, count));
        return wrapResult();
    }

    /**
     * Concatenate the string items of the list bin and returns the result as a
     * single string, with no separator between items. Every item must be a string;
     * a non-string item returns {@code AEROSPIKE_ERR_PARAMETER}. An empty list returns
     * an empty string.
     *
     * @return the query builder for method chaining
     */
    public P listJoin() {
        queryBuilder.addOperation(ListOperation.join(binName));
        return wrapResult();
   }

    /**
     * Concatenate the string items of the list bin, placing {@code separator}
     * between consecutive items, and returns the result as a single string. Every item
     * must be a string; a non-string item returns {@code AEROSPIKE_ERR_PARAMETER}. An
     * empty list returns an empty string, and a single-item list returns that item
     * with no separator applied.
     *
     * @param separator separator between strings in list.
     * @return the query builder for method chaining
     */
    public P listJoin(String separator) {
        queryBuilder.addOperation(ListOperation.join(binName, separator));
        return wrapResult();
    }

    // ----------------------------------------
    // selectFrom - Read expression operations
    // Supports all 5 AEL input types
    // ----------------------------------------

    /**
     * Read a computed value from this bin using a AEL expression.
     * The result appears as a virtual bin in the returned record.
     *
     * <pre>{@code
     * // Compute total from price and quantity
     * session.query(key)
     *     .bin("total").selectFrom("$.price * $.quantity")
     *     .execute();
     * }</pre>
     *
     * @param ael the AEL expression string
     * @see #selectFrom(String, Consumer) for options like ignoreEvalFailure()
     */
    public P selectFrom(String ael) {
        queryBuilder.addOperation(ExpressionOpHelper.createReadOp(binName, ael, ExpReadFlags.DEFAULT,
            queryBuilder.getSession().getCluster()));
        return wrapResult();
    }

    /**
     * Read a computed value with options.
     *
     * <pre>{@code
     * // Ignore errors if expression can't evaluate
     * session.query(key)
     *     .bin("ratio").selectFrom("$.a / $.b", opt -> opt.ignoreEvalFailure())
     *     .execute();
     * }</pre>
     *
     * @param ael the AEL expression string
     * @param options configure via {@code ignoreEvalFailure()}
     */
    public P selectFrom(String ael, Consumer<ExpressionReadOptions> options) {
        ExpressionReadOptions opts = new ExpressionReadOptions();
        options.accept(opts);
        queryBuilder.addOperation(ExpressionOpHelper.createReadOp(binName, ael, opts.getFlags(),
            queryBuilder.getSession().getCluster()));
        return wrapResult();
    }

    /**
     * Read a computed value with pre-built options.
     *
     * <p>This is the direct-options overload of {@link #selectFrom(String, Consumer)}. Use it
     * when read options have already been built (for example shared across many bins) rather
     * than configured via a lambda.</p>
     *
     * @param ael     the AEL expression string
     * @param options the read options to apply (e.g. configured via
     *                {@link ExpressionReadOptions#ignoreEvalFailure()})
     * @return the parent query builder for continued chaining
     */
    public P selectFrom(String ael, ExpressionReadOptions options) {
        queryBuilder.addOperation(ExpressionOpHelper.createReadOp(binName, ael, options.getFlags(),
            queryBuilder.getSession().getCluster()));
        return wrapResult();
    }

    /**
     * Read a computed value using a programmatic BooleanExpression.
     *
     * <pre>{@code
     * session.query(key)
     *     .bin("isAdult").selectFrom(Exp.ge(Exp.intBin("age"), Exp.val(18)))
     *     .execute();
     * }</pre>
     *
     * @param ael the boolean expression to evaluate
     * @deprecated The programmatic AEL builder in {@code com.aerospike.client.sdk.ael} will be
     *     removed in the next major release. Use the string AEL or {@code PreparedAel}
     *     overload instead.
     */
    @Deprecated(forRemoval = true)
    @SuppressWarnings("removal")
    public P selectFrom(BooleanExpression ael) {
        queryBuilder.addOperation(ExpressionOpHelper.createReadOp(binName, ael, ExpReadFlags.DEFAULT));
        return wrapResult();
    }

    /**
     * Read a computed value using a BooleanExpression with options.
     *
     * <pre>{@code
     * session.query(key)
     *     .bin("isAdult").selectFrom(myBoolExpr, opt -> opt.ignoreEvalFailure())
     *     .execute();
     * }</pre>
     *
     * @param ael the boolean expression to evaluate
     * @param options configure via {@code ignoreEvalFailure()}
     * @deprecated The programmatic AEL builder in {@code com.aerospike.client.sdk.ael} will be
     *     removed in the next major release. Use the string AEL or {@code PreparedAel}
     *     overload instead.
     */
    @Deprecated(forRemoval = true)
    @SuppressWarnings("removal")
    public P selectFrom(BooleanExpression ael, Consumer<ExpressionReadOptions> options) {
        ExpressionReadOptions opts = new ExpressionReadOptions();
        options.accept(opts);
        queryBuilder.addOperation(ExpressionOpHelper.createReadOp(binName, ael, opts.getFlags()));
        return wrapResult();
    }

    /**
     * Read a computed value using a {@link BooleanExpression} with pre-built options.
     *
     * <p>This is the direct-options overload of {@link #selectFrom(BooleanExpression, Consumer)}.</p>
     *
     * @param ael     the boolean expression to evaluate
     * @param options the read options to apply
     * @return the parent query builder for continued chaining
     * @deprecated The programmatic AEL builder in {@code com.aerospike.client.sdk.ael} will be
     *     removed in the next major release. Use the string AEL or {@code PreparedAel}
     *     overload instead.
     */
    @Deprecated(forRemoval = true)
    @SuppressWarnings("removal")
    public P selectFrom(BooleanExpression ael, ExpressionReadOptions options) {
        queryBuilder.addOperation(ExpressionOpHelper.createReadOp(binName, ael, options.getFlags()));
        return wrapResult();
    }

    /**
     * Read a computed value using a PreparedAel with bound parameters.
     *
     * <pre>{@code
     * PreparedAel calc = PreparedAel.prepare("$.price * ?0");
     * session.query(key)
     *     .bin("total").selectFrom(calc, quantity)
     *     .execute();
     * }</pre>
     *
     * @param ael the prepared AEL statement
     * @param params parameter values to bind
     */
    public P selectFrom(PreparedAel ael, Object... params) {
        queryBuilder.addOperation(ExpressionOpHelper.createReadOp(binName, ael, params, ExpReadFlags.DEFAULT,
            queryBuilder.getSession().getCluster()));
        return wrapResult();
    }

    /**
     * Read a computed value using a PreparedAel with options and bound parameters.
     *
     * <pre>{@code
     * PreparedAel calc = PreparedAel.prepare("$.a / ?0");
     * session.query(key)
     *     .bin("ratio").selectFrom(calc, opt -> opt.ignoreEvalFailure(), divisor)
     *     .execute();
     * }</pre>
     *
     * @param ael the prepared AEL statement
     * @param options configure via {@code ignoreEvalFailure()}
     * @param params parameter values to bind
     */
    public P selectFrom(PreparedAel ael, Consumer<ExpressionReadOptions> options, Object... params) {
        ExpressionReadOptions opts = new ExpressionReadOptions();
        options.accept(opts);
        queryBuilder.addOperation(ExpressionOpHelper.createReadOp(binName, ael, params, opts.getFlags(),
            queryBuilder.getSession().getCluster()));
        return wrapResult();
    }

    /**
     * Read a computed value using a {@link PreparedAel} with pre-built options and bound
     * parameters.
     *
     * <p>This is the direct-options overload of
     * {@link #selectFrom(PreparedAel, Consumer, Object...)}.</p>
     *
     * @param ael     the prepared AEL statement
     * @param options the read options to apply
     * @param params  parameter values to bind to the prepared statement
     * @return the parent query builder for continued chaining
     */
    public P selectFrom(PreparedAel ael, ExpressionReadOptions options, Object... params) {
        queryBuilder.addOperation(ExpressionOpHelper.createReadOp(binName, ael, params, options.getFlags(),
            queryBuilder.getSession().getCluster()));
        return wrapResult();
    }

    /**
     * Read a computed value using a low-level Exp expression.
     *
     * <pre>{@code
     * Exp computation = Exp.mul(Exp.intBin("price"), Exp.intBin("quantity"));
     * session.query(key)
     *     .bin("total").selectFrom(computation)
     *     .execute();
     * }</pre>
     *
     * @param exp the Exp expression to evaluate
     */
    public P selectFrom(Exp exp) {
        Cluster cluster = queryBuilder.getSession().getCluster();
        queryBuilder.addOperation(ExpressionOpHelper.createReadOp(binName, exp, ExpReadFlags.DEFAULT, cluster));
        return wrapResult();
    }

    /**
     * Read a computed value using a low-level Exp expression with options.
     *
     * <pre>{@code
     * session.query(key)
     *     .bin("ratio").selectFrom(myExp, opt -> opt.ignoreEvalFailure())
     *     .execute();
     * }</pre>
     *
     * @param exp the Exp expression to evaluate
     * @param options configure via {@code ignoreEvalFailure()}
     */
    public P selectFrom(Exp exp, Consumer<ExpressionReadOptions> options) {
        Cluster cluster = queryBuilder.getSession().getCluster();
        ExpressionReadOptions opts = new ExpressionReadOptions();
        options.accept(opts);
        queryBuilder.addOperation(ExpressionOpHelper.createReadOp(binName, exp, opts.getFlags(), cluster));
        return wrapResult();
    }

    /**
     * Read a computed value using a low-level {@link Exp} expression with pre-built options.
     *
     * <p>This is the direct-options overload of {@link #selectFrom(Exp, Consumer)}.</p>
     *
     * @param exp     the Exp expression to evaluate
     * @param options the read options to apply
     * @return the parent query builder for continued chaining
     */
    public P selectFrom(Exp exp, ExpressionReadOptions options) {
        Cluster cluster = queryBuilder.getSession().getCluster();
        queryBuilder.addOperation(ExpressionOpHelper.createReadOp(binName, exp, options.getFlags(), cluster));
        return wrapResult();
    }

    /**
     * Read a computed value using a pre-compiled Expression.
     *
     * <pre>{@code
     * Expression compiled = Exp.build(Exp.mul(Exp.intBin("price"), Exp.intBin("qty")));
     * session.query(key)
     *     .bin("total").selectFrom(compiled)
     *     .execute();
     * }</pre>
     *
     * @param exp the compiled expression to evaluate
     */
    public P selectFrom(Expression exp) {
        Cluster cluster = queryBuilder.getSession().getCluster();
        queryBuilder.addOperation(ExpressionOpHelper.createReadOp(binName, exp, ExpReadFlags.DEFAULT, cluster));
        return wrapResult();
    }

    /**
     * Read a computed value using a pre-compiled Expression with options.
     *
     * <pre>{@code
     * session.query(key)
     *     .bin("ratio").selectFrom(compiledExp, opt -> opt.ignoreEvalFailure())
     *     .execute();
     * }</pre>
     *
     * @param exp the compiled expression to evaluate
     * @param options configure via {@code ignoreEvalFailure()}
     */
    public P selectFrom(Expression exp, Consumer<ExpressionReadOptions> options) {
        Cluster cluster = queryBuilder.getSession().getCluster();
        ExpressionReadOptions opts = new ExpressionReadOptions();
        options.accept(opts);
        queryBuilder.addOperation(ExpressionOpHelper.createReadOp(binName, exp, opts.getFlags(), cluster));
        return wrapResult();
    }

    /**
     * Read a computed value using a pre-compiled {@link Expression} with pre-built options.
     *
     * <p>This is the direct-options overload of {@link #selectFrom(Expression, Consumer)}.</p>
     *
     * @param exp     the compiled expression to evaluate
     * @param options the read options to apply
     * @return the parent query builder for continued chaining
     */
    public P selectFrom(Expression exp, ExpressionReadOptions options) {
        Cluster cluster = queryBuilder.getSession().getCluster();
        queryBuilder.addOperation(ExpressionOpHelper.createReadOp(binName, exp, options.getFlags(), cluster));
        return wrapResult();
    }

    // ========================================
    // CDT Navigation Methods (Read-Only)
    // ========================================

    /**
     * Begin path iteration at this query projection bin's root ({@link com.aerospike.client.sdk.cdt.CTX#allChildren()}).
     *
     * <p>Same semantics as {@link BinBuilder#onEachChild()} but returns a read-only path builder for
     * {@code session.query(...)} chains.</p>
     *
     * <p><b>Example</b>:</p>
     * <pre>{@code
     * session.query(key).bin("nums").onEachChild().collectValues().execute();
     * }</pre>
     *
     * @return read-only CDT path builder rooted at this bin
     * @see CdtReadContextBuilder#onEachChild()
     */
    public CdtReadContextBuilder<P> onEachChild() {
        return new CdtReadOnlyBuilder<>(binName, this, CdtOperationParams.forEachChildAtBinRoot());
    }

    /**
     * Same as {@link #onEachChild()} with a per-child filter
     * ({@link com.aerospike.client.sdk.cdt.CTX#allChildrenWithFilter(com.aerospike.client.sdk.exp.Exp)}).
     *
     * @param filter server-side predicate for each child at the bin root
     * @return read-only CDT path builder for this bin
     * @see CdtReadContextBuilder#onEachChild(Exp)
     */
    public CdtReadContextBuilder<P> onEachChild(Exp filter) {
        return new CdtReadOnlyBuilder<>(binName, this, CdtOperationParams.forEachChildAtBinRootWithFilter(filter));
    }

    /**
     * Same as {@link #onEachChild(Exp)} with AEL filter text (not yet supported for path fragments).
     *
     * @param ael AEL predicate
     * @return read-only path builder (unreachable until supported)
     * @throws UnsupportedOperationException until path-scoped AEL compiles
     * @see CdtReadContextBuilder#onEachChild(String)
     */
    public CdtReadContextBuilder<P> onEachChild(String ael) {
        CdtPathExpressionAel.throwAelNotSupported();
        throw new AssertionError("unreachable");
    }

    /**
     * Same as {@link #onEachChild(String)} with {@link PreparedAel} bind parameters.
     *
     * @param ael prepared AEL template
     * @param bindParams bind values
     * @return read-only path builder (unreachable until supported)
     * @throws UnsupportedOperationException until path-scoped AEL compiles
     * @see CdtReadContextBuilder#onEachChild(PreparedAel, Object...)
     */
    public CdtReadContextBuilder<P> onEachChild(PreparedAel ael, Object... bindParams) {
        CdtPathExpressionAel.throwPreparedAelNotSupported(ael, bindParams);
        throw new AssertionError("unreachable");
    }

    /**
     * Navigate to a map element by index.
     *
     * <p>Example:</p>
     * <pre>{@code
     * session.query(key)
     *     .bin("settings").onMapIndex(0).getValues()
     *     .execute();
     * }</pre>
     *
     * @param index the index to access
     * @return read-only CDT builder for further navigation or terminal operations
     */
    public CdtReadContextBuilder<P> onMapIndex(int index) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.MAP_BY_INDEX, index));
    }

    /**
     * Navigate to a map element by key.
     *
     * <p>Example:</p>
     * <pre>{@code
     * session.query(key)
     *     .bin("settings").onMapKey("theme").getValues()
     *     .execute();
     * }</pre>
     *
     * @param key the key to access
     * @return read-only CDT builder for further navigation or terminal operations
     */
    public CdtReadContextBuilder<P> onMapKey(long key) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.MAP_BY_KEY, Value.get(key)));
    }

    /** Navigate to a map element by key. */
    public CdtReadContextBuilder<P> onMapKey(String key) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.MAP_BY_KEY, Value.get(key)));
    }

    /** Navigate to a map element by key. */
    public CdtReadContextBuilder<P> onMapKey(byte[] key) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.MAP_BY_KEY, Value.get(key)));
    }

    /**
     * Navigate to a map element by rank.
     *
     * @param rank the rank to access (0 = lowest value)
     * @return read-only CDT builder for further navigation or terminal operations
     */
    public CdtReadContextBuilder<P> onMapRank(int rank) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.MAP_BY_RANK, rank));
    }

    /**
     * Navigate to map elements by value.
     *
     * @param value the value to match
     * @return read-only CDT builder for further navigation or terminal operations
     */
    public CdtReadContextInvertableBuilder<P> onMapValue(long value) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.MAP_BY_VALUE, Value.get(value)));
    }

    /** Navigate to map elements by value. */
    public CdtReadContextInvertableBuilder<P> onMapValue(String value) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.MAP_BY_VALUE, Value.get(value)));
    }

    /** Navigate to map elements by value. */
    public CdtReadContextInvertableBuilder<P> onMapValue(byte[] value) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.MAP_BY_VALUE, Value.get(value)));
    }

    /** Navigate to map elements by value. */
    public CdtReadContextInvertableBuilder<P> onMapValue(double value) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.MAP_BY_VALUE, Value.get(value)));
    }

    /** Navigate to map elements by value. */
    public CdtReadContextInvertableBuilder<P> onMapValue(boolean value) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.MAP_BY_VALUE, Value.get(value)));
    }

    /** Navigate to map elements by value. */
    public CdtReadContextInvertableBuilder<P> onMapValue(List<?> value) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.MAP_BY_VALUE, Value.get(value)));
    }

    /** Navigate to map elements by value. */
    public CdtReadContextInvertableBuilder<P> onMapValue(Map<?,?> value) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.MAP_BY_VALUE, Value.get(value)));
    }

    /** Navigate to map elements by value. */
    public CdtReadContextInvertableBuilder<P> onMapValue(SpecialValue value) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.MAP_BY_VALUE, value.toAerospikeValue()));
    }

    /**
     * Navigate to map elements by index range.
     *
     * @param index the starting index
     * @param count the number of elements
     * @return read-only CDT builder for terminal operations
     */
    public CdtReadActionInvertableBuilder<P> onMapIndexRange(int index, int count) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.MAP_BY_INDEX_RANGE, index, count));
    }

    /** Navigate to map elements by index range (from index to end). */
    public CdtReadActionInvertableBuilder<P> onMapIndexRange(int index) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.MAP_BY_INDEX_RANGE, index));
    }

    /**
     * Navigate to map elements by key range.
     *
     * @param startIncl inclusive start key
     * @param endExcl exclusive end key
     * @return read-only CDT builder for terminal operations
     */
    public CdtReadActionInvertableBuilder<P> onMapKeyRange(long startIncl, long endExcl) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.MAP_BY_KEY_RANGE, Value.get(startIncl), Value.get(endExcl)));
    }

    /** Navigate to map elements by key range. */
    public CdtReadActionInvertableBuilder<P> onMapKeyRange(String startIncl, String endExcl) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.MAP_BY_KEY_RANGE, Value.get(startIncl), Value.get(endExcl)));
    }

    /** Navigate to map elements by key range. */
    public CdtReadActionInvertableBuilder<P> onMapKeyRange(byte[] startIncl, byte[] endExcl) {
        return mapKeyRange(Value.get(startIncl), Value.get(endExcl));
    }

    /** Navigate to map elements by key range. */
    public CdtReadActionInvertableBuilder<P> onMapKeyRange(double startIncl, double endExcl) {
        return mapKeyRange(Value.get(startIncl), Value.get(endExcl));
    }

    public CdtReadActionInvertableBuilder<P> onMapKeyRange(SpecialValue startIncl, SpecialValue endExcl) {
        return mapKeyRange(startIncl.toAerospikeValue(), endExcl.toAerospikeValue());
    }

    public CdtReadActionInvertableBuilder<P> onMapKeyRange(SpecialValue startIncl, long endExcl) {
        return mapKeyRange(startIncl.toAerospikeValue(), Value.get(endExcl));
    }

    public CdtReadActionInvertableBuilder<P> onMapKeyRange(SpecialValue startIncl, String endExcl) {
        return mapKeyRange(startIncl.toAerospikeValue(), Value.get(endExcl));
    }

    public CdtReadActionInvertableBuilder<P> onMapKeyRange(SpecialValue startIncl, byte[] endExcl) {
        return mapKeyRange(startIncl.toAerospikeValue(), Value.get(endExcl));
    }

    public CdtReadActionInvertableBuilder<P> onMapKeyRange(SpecialValue startIncl, double endExcl) {
        return mapKeyRange(startIncl.toAerospikeValue(), Value.get(endExcl));
    }

    public CdtReadActionInvertableBuilder<P> onMapKeyRange(long startIncl, SpecialValue endExcl) {
        return mapKeyRange(Value.get(startIncl), endExcl.toAerospikeValue());
    }

    public CdtReadActionInvertableBuilder<P> onMapKeyRange(String startIncl, SpecialValue endExcl) {
        return mapKeyRange(Value.get(startIncl), endExcl.toAerospikeValue());
    }

    public CdtReadActionInvertableBuilder<P> onMapKeyRange(byte[] startIncl, SpecialValue endExcl) {
        return mapKeyRange(Value.get(startIncl), endExcl.toAerospikeValue());
    }

    public CdtReadActionInvertableBuilder<P> onMapKeyRange(double startIncl, SpecialValue endExcl) {
        return mapKeyRange(Value.get(startIncl), endExcl.toAerospikeValue());
    }

    private CdtReadActionInvertableBuilder<P> mapKeyRange(Value startIncl, Value endExcl) {
        return new CdtReadOnlyBuilder<>(binName, this,
            new CdtOperationParams(CdtOperation.MAP_BY_KEY_RANGE, startIncl, endExcl));
    }

    public CdtReadActionInvertableBuilder<P> onMapKeyRelativeIndexRange(long key, int index) {
        return mapKeyRelativeIndexRange(Value.get(key), index);
    }

    public CdtReadActionInvertableBuilder<P> onMapKeyRelativeIndexRange(String key, int index) {
        return mapKeyRelativeIndexRange(Value.get(key), index);
    }

    public CdtReadActionInvertableBuilder<P> onMapKeyRelativeIndexRange(byte[] key, int index) {
        return mapKeyRelativeIndexRange(Value.get(key), index);
    }

    public CdtReadActionInvertableBuilder<P> onMapKeyRelativeIndexRange(long key, int index, int count) {
        return mapKeyRelativeIndexRange(Value.get(key), index, count);
    }

    public CdtReadActionInvertableBuilder<P> onMapKeyRelativeIndexRange(String key, int index, int count) {
        return mapKeyRelativeIndexRange(Value.get(key), index, count);
    }

    public CdtReadActionInvertableBuilder<P> onMapKeyRelativeIndexRange(byte[] key, int index, int count) {
        return mapKeyRelativeIndexRange(Value.get(key), index, count);
    }

    private CdtReadActionInvertableBuilder<P> mapKeyRelativeIndexRange(Value key, int index) {
        return new CdtReadOnlyBuilder<>(binName, this,
            new CdtOperationParams(CdtOperation.MAP_BY_KEY_REL_INDEX_RANGE, key, index));
    }

    private CdtReadActionInvertableBuilder<P> mapKeyRelativeIndexRange(Value key, int index, int count) {
        return new CdtReadOnlyBuilder<>(binName, this,
            new CdtOperationParams(CdtOperation.MAP_BY_KEY_REL_INDEX_RANGE, key, index, count));
    }

    /**
     * Navigate to map elements by rank range.
     *
     * @param rank the starting rank (0 = lowest value)
     * @param count the number of elements
     * @return read-only CDT builder for terminal operations
     */
    public CdtReadActionInvertableBuilder<P> onMapRankRange(int rank, int count) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.MAP_BY_RANK_RANGE, rank, count));
    }

    /** Navigate to map elements by rank range (from rank to end). */
    public CdtReadActionInvertableBuilder<P> onMapRankRange(int rank) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.MAP_BY_RANK_RANGE, rank));
    }

    /**
     * Navigate to map elements by value range.
     *
     * @param startIncl inclusive start value
     * @param endExcl exclusive end value
     * @return read-only CDT builder for terminal operations
     */
    public CdtReadActionInvertableBuilder<P> onMapValueRange(long startIncl, long endExcl) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.MAP_BY_VALUE_RANGE, Value.get(startIncl), Value.get(endExcl)));
    }

    /** Navigate to map elements by value range. */
    public CdtReadActionInvertableBuilder<P> onMapValueRange(String startIncl, String endExcl) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.MAP_BY_VALUE_RANGE, Value.get(startIncl), Value.get(endExcl)));
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRange(byte[] startIncl, byte[] endExcl) {
        return mapValueRange(Value.get(startIncl), Value.get(endExcl));
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRange(double startIncl, double endExcl) {
        return mapValueRange(Value.get(startIncl), Value.get(endExcl));
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRange(boolean startIncl, boolean endExcl) {
        return mapValueRange(Value.get(startIncl), Value.get(endExcl));
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRange(List<?> startIncl, List<?> endExcl) {
        return mapValueRange(Value.get(startIncl), Value.get(endExcl));
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRange(Map<?,?> startIncl, Map<?,?> endExcl) {
        return mapValueRange(Value.get(startIncl), Value.get(endExcl));
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRange(SpecialValue startIncl, SpecialValue endExcl) {
        return mapValueRange(startIncl.toAerospikeValue(), endExcl.toAerospikeValue());
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRange(SpecialValue startIncl, long endExcl) {
        return mapValueRange(startIncl.toAerospikeValue(), Value.get(endExcl));
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRange(SpecialValue startIncl, String endExcl) {
        return mapValueRange(startIncl.toAerospikeValue(), Value.get(endExcl));
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRange(SpecialValue startIncl, byte[] endExcl) {
        return mapValueRange(startIncl.toAerospikeValue(), Value.get(endExcl));
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRange(SpecialValue startIncl, double endExcl) {
        return mapValueRange(startIncl.toAerospikeValue(), Value.get(endExcl));
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRange(SpecialValue startIncl, boolean endExcl) {
        return mapValueRange(startIncl.toAerospikeValue(), Value.get(endExcl));
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRange(SpecialValue startIncl, List<?> endExcl) {
        return mapValueRange(startIncl.toAerospikeValue(), Value.get(endExcl));
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRange(SpecialValue startIncl, Map<?,?> endExcl) {
        return mapValueRange(startIncl.toAerospikeValue(), Value.get(endExcl));
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRange(long startIncl, SpecialValue endExcl) {
        return mapValueRange(Value.get(startIncl), endExcl.toAerospikeValue());
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRange(String startIncl, SpecialValue endExcl) {
        return mapValueRange(Value.get(startIncl), endExcl.toAerospikeValue());
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRange(byte[] startIncl, SpecialValue endExcl) {
        return mapValueRange(Value.get(startIncl), endExcl.toAerospikeValue());
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRange(double startIncl, SpecialValue endExcl) {
        return mapValueRange(Value.get(startIncl), endExcl.toAerospikeValue());
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRange(boolean startIncl, SpecialValue endExcl) {
        return mapValueRange(Value.get(startIncl), endExcl.toAerospikeValue());
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRange(List<?> startIncl, SpecialValue endExcl) {
        return mapValueRange(Value.get(startIncl), endExcl.toAerospikeValue());
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRange(Map<?,?> startIncl, SpecialValue endExcl) {
        return mapValueRange(Value.get(startIncl), endExcl.toAerospikeValue());
    }

    private CdtReadActionInvertableBuilder<P> mapValueRange(Value startIncl, Value endExcl) {
        return new CdtReadOnlyBuilder<>(binName, this,
            new CdtOperationParams(CdtOperation.MAP_BY_VALUE_RANGE, startIncl, endExcl));
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRelativeRankRange(long value, int rank) {
        return mapValueRelativeRankRange(Value.get(value), rank);
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRelativeRankRange(String value, int rank) {
        return mapValueRelativeRankRange(Value.get(value), rank);
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRelativeRankRange(byte[] value, int rank) {
        return mapValueRelativeRankRange(Value.get(value), rank);
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRelativeRankRange(double value, int rank) {
        return mapValueRelativeRankRange(Value.get(value), rank);
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRelativeRankRange(boolean value, int rank) {
        return mapValueRelativeRankRange(Value.get(value), rank);
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRelativeRankRange(List<?> value, int rank) {
        return mapValueRelativeRankRange(Value.get(value), rank);
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRelativeRankRange(Map<?,?> value, int rank) {
        return mapValueRelativeRankRange(Value.get(value), rank);
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRelativeRankRange(SpecialValue value, int rank) {
        return mapValueRelativeRankRange(value.toAerospikeValue(), rank);
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRelativeRankRange(long value, int rank, int count) {
        return mapValueRelativeRankRange(Value.get(value), rank, count);
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRelativeRankRange(String value, int rank, int count) {
        return mapValueRelativeRankRange(Value.get(value), rank, count);
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRelativeRankRange(byte[] value, int rank, int count) {
        return mapValueRelativeRankRange(Value.get(value), rank, count);
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRelativeRankRange(double value, int rank, int count) {
        return mapValueRelativeRankRange(Value.get(value), rank, count);
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRelativeRankRange(boolean value, int rank, int count) {
        return mapValueRelativeRankRange(Value.get(value), rank, count);
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRelativeRankRange(List<?> value, int rank, int count) {
        return mapValueRelativeRankRange(Value.get(value), rank, count);
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRelativeRankRange(Map<?,?> value, int rank, int count) {
        return mapValueRelativeRankRange(Value.get(value), rank, count);
    }

    public CdtReadActionInvertableBuilder<P> onMapValueRelativeRankRange(SpecialValue value, int rank, int count) {
        return mapValueRelativeRankRange(value.toAerospikeValue(), rank, count);
    }

    private CdtReadActionInvertableBuilder<P> mapValueRelativeRankRange(Value value, int rank) {
        return new CdtReadOnlyBuilder<>(binName, this,
            new CdtOperationParams(CdtOperation.MAP_BY_VALUE_REL_RANK_RANGE, value, rank));
    }

    private CdtReadActionInvertableBuilder<P> mapValueRelativeRankRange(Value value, int rank, int count) {
        return new CdtReadOnlyBuilder<>(binName, this,
            new CdtOperationParams(CdtOperation.MAP_BY_VALUE_REL_RANK_RANGE, value, rank, count));
    }

    /**
     * Navigate to map elements by a list of keys.
     *
     * @param keys the keys to match
     * @return read-only CDT builder for terminal operations
     */
    public CdtReadContextInvertableBuilder<P> onMapKeyList(List<?> keys) {
        List<Value> values = new ArrayList<>(keys.size());
        for (Object key : keys) {
            values.add(Value.get(key));
        }
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.MAP_BY_KEY_LIST, values));
    }

    /**
     * Navigate to map elements by a list of values.
     *
     * @param valueList the values to match
     * @return read-only CDT builder for terminal operations
     */
    public CdtReadContextInvertableBuilder<P> onMapValueList(List<?> valueList) {
        List<Value> values = new ArrayList<>(valueList.size());
        for (Object v : valueList) {
            values.add(Value.get(v));
        }
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.MAP_BY_VALUE_LIST, values));
    }

    /**
     * Navigate to a list element by index.
     *
     * <p>Example:</p>
     * <pre>{@code
     * session.query(key)
     *     .bin("scores").onListIndex(0).getValues()
     *     .execute();
     * }</pre>
     *
     * @param index the index to access
     * @return read-only CDT builder for further navigation or terminal operations
     */
    public CdtReadContextBuilder<P> onListIndex(int index) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_INDEX, index));
    }

    /** Navigate to a list element by index with create options. */
    public CdtReadContextBuilder<P> onListIndex(int index, ListOrder order, boolean pad) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_INDEX, index, order, pad));
    }

    /**
     * Navigate to a list element by rank.
     *
     * @param rank the rank to access (0 = lowest value)
     * @return read-only CDT builder for further navigation or terminal operations
     */
    public CdtReadContextBuilder<P> onListRank(int rank) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_RANK, rank));
    }

    /**
     * Navigate to list elements by value.
     *
     * @param value the value to match
     * @return read-only CDT builder for terminal operations
     */
    public CdtReadContextInvertableBuilder<P> onListValue(long value) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_VALUE, Value.get(value)));
    }

    /** Navigate to list elements by value. */
    public CdtReadContextInvertableBuilder<P> onListValue(String value) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_VALUE, Value.get(value)));
    }

    /** Navigate to list elements by value. */
    public CdtReadContextInvertableBuilder<P> onListValue(byte[] value) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_VALUE, Value.get(value)));
    }

    public CdtReadContextInvertableBuilder<P> onListValue(SpecialValue value) {
        return new CdtReadOnlyBuilder<>(binName, this,
            new CdtOperationParams(CdtOperation.LIST_BY_VALUE, value.toAerospikeValue()));
    }

    public CdtReadContextInvertableBuilder<P> onListValue(double value) {
        return new CdtReadOnlyBuilder<>(binName, this,
            new CdtOperationParams(CdtOperation.LIST_BY_VALUE, Value.get(value)));
    }

    public CdtReadContextInvertableBuilder<P> onListValue(boolean value) {
        return new CdtReadOnlyBuilder<>(binName, this,
            new CdtOperationParams(CdtOperation.LIST_BY_VALUE, Value.get(value)));
    }

    public CdtReadContextInvertableBuilder<P> onListValue(List<?> value) {
        return new CdtReadOnlyBuilder<>(binName, this,
            new CdtOperationParams(CdtOperation.LIST_BY_VALUE, Value.get(value)));
    }

    public CdtReadContextInvertableBuilder<P> onListValue(Map<?,?> value) {
        return new CdtReadOnlyBuilder<>(binName, this,
            new CdtOperationParams(CdtOperation.LIST_BY_VALUE, Value.get(value)));
    }

    /**
     * Navigate to list elements by index range (from index to end).
     *
     * @param index the starting index
     * @return read-only CDT builder for terminal operations
     */
    public CdtReadActionInvertableBuilder<P> onListIndexRange(int index) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_INDEX_RANGE, index));
    }

    /**
     * Navigate to list elements by index range.
     *
     * @param index the starting index
     * @param count the number of elements
     * @return read-only CDT builder for terminal operations
     */
    public CdtReadActionInvertableBuilder<P> onListIndexRange(int index, int count) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_INDEX_RANGE, index, count));
    }

    /**
     * Navigate to list elements by rank range (from rank to end).
     *
     * @param rank the starting rank (0 = lowest value)
     * @return read-only CDT builder for terminal operations
     */
    public CdtReadActionInvertableBuilder<P> onListRankRange(int rank) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_RANK_RANGE, rank));
    }

    /**
     * Navigate to list elements by rank range.
     *
     * @param rank the starting rank (0 = lowest value)
     * @param count the number of elements
     * @return read-only CDT builder for terminal operations
     */
    public CdtReadActionInvertableBuilder<P> onListRankRange(int rank, int count) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_RANK_RANGE, rank, count));
    }

    /**
     * Navigate to list elements by value range.
     *
     * @param startIncl inclusive start value
     * @param endExcl exclusive end value
     * @return read-only CDT builder for terminal operations
     */
    public CdtReadActionInvertableBuilder<P> onListValueRange(long startIncl, long endExcl) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_VALUE_RANGE, Value.get(startIncl), Value.get(endExcl)));
    }

    /** Navigate to list elements by value range. */
    public CdtReadActionInvertableBuilder<P> onListValueRange(String startIncl, String endExcl) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_VALUE_RANGE, Value.get(startIncl), Value.get(endExcl)));
    }

    /** Navigate to list elements by value range. */
    public CdtReadActionInvertableBuilder<P> onListValueRange(byte[] startIncl, byte[] endExcl) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_VALUE_RANGE, Value.get(startIncl), Value.get(endExcl)));
    }

    /** Navigate to list elements by value range. */
    public CdtReadActionInvertableBuilder<P> onListValueRange(double startIncl, double endExcl) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_VALUE_RANGE, Value.get(startIncl), Value.get(endExcl)));
    }

    /** Navigate to list elements by value range (SpecialValue combinations). */
    public CdtReadActionInvertableBuilder<P> onListValueRange(SpecialValue startIncl, SpecialValue endExcl) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_VALUE_RANGE, startIncl.toAerospikeValue(), endExcl.toAerospikeValue()));
    }

    /** Navigate to list elements by value range. */
    public CdtReadActionInvertableBuilder<P> onListValueRange(SpecialValue startIncl, long endExcl) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_VALUE_RANGE, startIncl.toAerospikeValue(), Value.get(endExcl)));
    }

    /** Navigate to list elements by value range. */
    public CdtReadActionInvertableBuilder<P> onListValueRange(SpecialValue startIncl, String endExcl) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_VALUE_RANGE, startIncl.toAerospikeValue(), Value.get(endExcl)));
    }

    /** Navigate to list elements by value range. */
    public CdtReadActionInvertableBuilder<P> onListValueRange(SpecialValue startIncl, byte[] endExcl) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_VALUE_RANGE, startIncl.toAerospikeValue(), Value.get(endExcl)));
    }

    /** Navigate to list elements by value range. */
    public CdtReadActionInvertableBuilder<P> onListValueRange(SpecialValue startIncl, double endExcl) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_VALUE_RANGE, startIncl.toAerospikeValue(), Value.get(endExcl)));
    }

    /** Navigate to list elements by value range. */
    public CdtReadActionInvertableBuilder<P> onListValueRange(long startIncl, SpecialValue endExcl) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_VALUE_RANGE, Value.get(startIncl), endExcl.toAerospikeValue()));
    }

    /** Navigate to list elements by value range. */
    public CdtReadActionInvertableBuilder<P> onListValueRange(String startIncl, SpecialValue endExcl) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_VALUE_RANGE, Value.get(startIncl), endExcl.toAerospikeValue()));
    }

    /** Navigate to list elements by value range. */
    public CdtReadActionInvertableBuilder<P> onListValueRange(byte[] startIncl, SpecialValue endExcl) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_VALUE_RANGE, Value.get(startIncl), endExcl.toAerospikeValue()));
    }

    /** Navigate to list elements by value range. */
    public CdtReadActionInvertableBuilder<P> onListValueRange(double startIncl, SpecialValue endExcl) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_VALUE_RANGE, Value.get(startIncl), endExcl.toAerospikeValue()));
    }

    public CdtReadActionInvertableBuilder<P> onListValueRange(boolean startIncl, boolean endExcl) {
        return listValueRange(Value.get(startIncl), Value.get(endExcl));
    }

    public CdtReadActionInvertableBuilder<P> onListValueRange(List<?> startIncl, List<?> endExcl) {
        return listValueRange(Value.get(startIncl), Value.get(endExcl));
    }

    public CdtReadActionInvertableBuilder<P> onListValueRange(Map<?,?> startIncl, Map<?,?> endExcl) {
        return listValueRange(Value.get(startIncl), Value.get(endExcl));
    }

    public CdtReadActionInvertableBuilder<P> onListValueRange(SpecialValue startIncl, boolean endExcl) {
        return listValueRange(startIncl.toAerospikeValue(), Value.get(endExcl));
    }

    public CdtReadActionInvertableBuilder<P> onListValueRange(boolean startIncl, SpecialValue endExcl) {
        return listValueRange(Value.get(startIncl), endExcl.toAerospikeValue());
    }

    public CdtReadActionInvertableBuilder<P> onListValueRange(SpecialValue startIncl, List<?> endExcl) {
        return listValueRange(startIncl.toAerospikeValue(), Value.get(endExcl));
    }

    public CdtReadActionInvertableBuilder<P> onListValueRange(List<?> startIncl, SpecialValue endExcl) {
        return listValueRange(Value.get(startIncl), endExcl.toAerospikeValue());
    }

    public CdtReadActionInvertableBuilder<P> onListValueRange(SpecialValue startIncl, Map<?,?> endExcl) {
        return listValueRange(startIncl.toAerospikeValue(), Value.get(endExcl));
    }

    public CdtReadActionInvertableBuilder<P> onListValueRange(Map<?,?> startIncl, SpecialValue endExcl) {
        return listValueRange(Value.get(startIncl), endExcl.toAerospikeValue());
    }

    private CdtReadActionInvertableBuilder<P> listValueRange(Value startIncl, Value endExcl) {
        return new CdtReadOnlyBuilder<>(binName, this,
            new CdtOperationParams(CdtOperation.LIST_BY_VALUE_RANGE, startIncl, endExcl));
    }

    /**
     * Navigate to list elements by a list of values.
     *
     * @param valueList the values to match
     * @return read-only CDT builder for terminal operations
     */
    public CdtReadContextInvertableBuilder<P> onListValueList(List<?> valueList) {
        List<Value> values = new ArrayList<>(valueList.size());
        for (Object v : valueList) {
            values.add(Value.get(v));
        }
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_VALUE_LIST, values));
    }

    /**
     * Navigate to list elements by value relative to rank range.
     *
     * @param value the reference value
     * @param rank the relative rank offset
     * @return read-only CDT builder for terminal operations
     */
    public CdtReadActionInvertableBuilder<P> onListValueRelativeRankRange(long value, int rank) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_VALUE_REL_RANK_RANGE, Value.get(value), rank));
    }

    /** Navigate to list elements by value relative to rank range. */
    public CdtReadActionInvertableBuilder<P> onListValueRelativeRankRange(String value, int rank) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_VALUE_REL_RANK_RANGE, Value.get(value), rank));
    }

    /** Navigate to list elements by value relative to rank range. */
    public CdtReadActionInvertableBuilder<P> onListValueRelativeRankRange(byte[] value, int rank) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_VALUE_REL_RANK_RANGE, Value.get(value), rank));
    }

    /** Navigate to list elements by value relative to rank range. */
    public CdtReadActionInvertableBuilder<P> onListValueRelativeRankRange(double value, int rank) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_VALUE_REL_RANK_RANGE, Value.get(value), rank));
    }

    /** Navigate to list elements by value relative to rank range. */
    public CdtReadActionInvertableBuilder<P> onListValueRelativeRankRange(SpecialValue value, int rank) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_VALUE_REL_RANK_RANGE, value.toAerospikeValue(), rank));
    }

    /**
     * Navigate to list elements by value relative to rank range with count limit.
     *
     * @param value the reference value
     * @param rank the relative rank offset
     * @param count the maximum number of elements to select
     * @return read-only CDT builder for terminal operations
     */
    public CdtReadActionInvertableBuilder<P> onListValueRelativeRankRange(long value, int rank, int count) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_VALUE_REL_RANK_RANGE, Value.get(value), rank, count));
    }

    /** Navigate to list elements by value relative to rank range with count limit. */
    public CdtReadActionInvertableBuilder<P> onListValueRelativeRankRange(String value, int rank, int count) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_VALUE_REL_RANK_RANGE, Value.get(value), rank, count));
    }

    /** Navigate to list elements by value relative to rank range with count limit. */
    public CdtReadActionInvertableBuilder<P> onListValueRelativeRankRange(byte[] value, int rank, int count) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_VALUE_REL_RANK_RANGE, Value.get(value), rank, count));
    }

    /** Navigate to list elements by value relative to rank range with count limit. */
    public CdtReadActionInvertableBuilder<P> onListValueRelativeRankRange(double value, int rank, int count) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_VALUE_REL_RANK_RANGE, Value.get(value), rank, count));
    }

    /** Navigate to list elements by value relative to rank range with count limit. */
    public CdtReadActionInvertableBuilder<P> onListValueRelativeRankRange(SpecialValue value, int rank, int count) {
        return new CdtReadOnlyBuilder<>(binName, this, new CdtOperationParams(CdtOperation.LIST_BY_VALUE_REL_RANK_RANGE, value.toAerospikeValue(), rank, count));
    }

    public CdtReadActionInvertableBuilder<P> onListValueRelativeRankRange(boolean value, int rank) {
        return listValueRelativeRankRange(Value.get(value), rank);
    }

    public CdtReadActionInvertableBuilder<P> onListValueRelativeRankRange(List<?> value, int rank) {
        return listValueRelativeRankRange(Value.get(value), rank);
    }

    public CdtReadActionInvertableBuilder<P> onListValueRelativeRankRange(Map<?,?> value, int rank) {
        return listValueRelativeRankRange(Value.get(value), rank);
    }

    public CdtReadActionInvertableBuilder<P> onListValueRelativeRankRange(boolean value, int rank, int count) {
        return listValueRelativeRankRange(Value.get(value), rank, count);
    }

    public CdtReadActionInvertableBuilder<P> onListValueRelativeRankRange(List<?> value, int rank, int count) {
        return listValueRelativeRankRange(Value.get(value), rank, count);
    }

    public CdtReadActionInvertableBuilder<P> onListValueRelativeRankRange(Map<?,?> value, int rank, int count) {
        return listValueRelativeRankRange(Value.get(value), rank, count);
    }

    private CdtReadActionInvertableBuilder<P> listValueRelativeRankRange(Value value, int rank) {
        return new CdtReadOnlyBuilder<>(binName, this,
            new CdtOperationParams(CdtOperation.LIST_BY_VALUE_REL_RANK_RANGE, value, rank));
    }

    private CdtReadActionInvertableBuilder<P> listValueRelativeRankRange(Value value, int rank, int count) {
        return new CdtReadOnlyBuilder<>(binName, this,
            new CdtOperationParams(CdtOperation.LIST_BY_VALUE_REL_RANK_RANGE, value, rank, count));
    }

    // ----------------------------------------
    // HyperLogLog (HLL)
    // ----------------------------------------

    /**
     * Read the estimated cardinality of the HLL bin.
     *
     * <p>Server returns the estimated number of unique elements in the bin
     * as a long.</p>
     *
     * @return the query builder for method chaining
     */
    public P hllGetCount() {
        Operation op = HLLOperation.getCount(binName);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Describe the HLL bin's configuration.
     *
     * <p>Server returns a list of two longs containing the {@code indexBitCount}
     * and {@code minHashBitCount} that were used to create the bin.</p>
     *
     * @return the query builder for method chaining
     */
    public P hllDescribe() {
        Operation op = HLLOperation.describe(binName);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Read the union of the HLL bin with the supplied HLL values.
     *
     * <p>Server returns an HLL value that is the union of {@code hlls} together
     * with the bin's current contents. The bin itself is not modified.</p>
     *
     * @param hlls HLL values to union with the bin
     * @return the query builder for method chaining
     */
    public P hllGetUnion(List<HLLValue> hlls) {
        Operation op = HLLOperation.getUnion(binName, hlls);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Read the estimated count of the union of the HLL bin with the supplied
     * HLL values.
     *
     * <p>Server returns the estimated number of unique elements in the union
     * of {@code hlls} with the bin's current contents. The bin itself is not
     * modified.</p>
     *
     * @param hlls HLL values to union with the bin
     * @return the query builder for method chaining
     */
    public P hllGetUnionCount(List<HLLValue> hlls) {
        Operation op = HLLOperation.getUnionCount(binName, hlls);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Read the estimated count of the intersection of the HLL bin with the
     * supplied HLL values.
     *
     * <p>Server returns the estimated number of elements contained in the
     * intersection of {@code hlls} with the bin. The {@code hlls} list may
     * contain at most two values when minhash bits are 0; more are allowed
     * when minhash bits are nonzero.</p>
     *
     * @param hlls HLL values to intersect with the bin
     * @return the query builder for method chaining
     */
    public P hllGetIntersectCount(List<HLLValue> hlls) {
        Operation op = HLLOperation.getIntersectCount(binName, hlls);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Read the estimated Jaccard similarity of the HLL bin with the supplied
     * HLL values.
     *
     * <p>Server returns a double in {@code [0.0, 1.0]} estimating the
     * similarity of the bin to {@code hlls}. The {@code hlls} list may
     * contain at most two values when minhash bits are 0; more are allowed
     * when minhash bits are nonzero.</p>
     *
     * @param hlls HLL values to compare against the bin
     * @return the query builder for method chaining
     */
    public P hllGetSimilarity(List<HLLValue> hlls) {
        Operation op = HLLOperation.getSimilarity(binName, hlls);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    // ----------------------------------------
    // String
    // ----------------------------------------

    /**
     * Return the number of Unicode codepoints in the string.
     *
     * @return the query builder for method chaining
     */
    public P strlen() {
        Operation op = StringOperation.strlen(binName);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Read from {@code start} to the end of the string. Negative indexes count from the end.
     *
     * @return the query builder for method chaining
     */
    public P substr(int start) {
        Operation op = StringOperation.substr(binName, start);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Return the codepoints of the bin from {@code start} (inclusive) to {@code end} (exclusive).
     * Negative indexes count from the end of the string. If, after negative-index normalization,
     * {@code start >= end}, the result is the empty string.
     *
     * @return the query builder for method chaining
     */
    public P substr(int start, int end) {
        Operation op = StringOperation.substr(binName, start, end);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Return the codepoint at {@code index} as a one-codepoint string.
     * Negative indexes count from the end.
     *
     * @return the query builder for method chaining
     */
    public P charAt(int index) {
        Operation op = StringOperation.charAt(binName, index);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Return the codepoint index of the first occurrence of {@code needle}, or {@code -1}
     * if not found.
     *
     * @return the query builder for method chaining
     */
    public P find(String needle) {
        Operation op = StringOperation.find(binName, needle);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Locate a specific {@code occurrence} of {@code needle} ({@code 1} = first match,
     * {@code -1} = last match). Return the codepoint index of that match, or {@code -1}
     * if not found.
     *
     * @return the query builder for method chaining
     */
    public P find(String needle, int occurrence) {
        Operation op = StringOperation.find(binName, needle, occurrence);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Return {@code true} if the bin contains {@code needle} as a substring, {@code false}
     * otherwise.
     *
     * @return the query builder for method chaining
     */
    public P contains(String needle) {
        Operation op = StringOperation.contains(binName, needle);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Return {@code true} if the bin begins with {@code prefix}, {@code false} otherwise.
     *
     * @return the query builder for method chaining
     */
    public P startsWith(String prefix) {
        Operation op = StringOperation.startsWith(binName, prefix);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Return {@code true} if the bin ends with {@code suffix}, {@code false} otherwise.
     *
     * @return the query builder for method chaining
     */
    public P endsWith(String suffix) {
        Operation op = StringOperation.endsWith(binName, suffix);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Parse the string as an int64. Returns {@code AEROSPIKE_ERR_PARAMETER} if the bin
     * cannot be parsed as an integer.
     *
     * @return the query builder for method chaining
     */
    public P stringToInteger() {
        Operation op = StringOperation.toInteger(binName);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Parse the string as a 64-bit float. Returns {@code AEROSPIKE_ERR_PARAMETER} if the
     * bin cannot be parsed as a double.
     *
     * @return the query builder for method chaining
     */
    public P stringToDouble() {
        Operation op = StringOperation.toDouble(binName);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Return the number of UTF-8 bytes in the string (int64). Differs from {@link #strlen}
     * for non-ASCII content where one codepoint can encode to multiple bytes.
     *
     * @return the query builder for method chaining
     */
    public P byteLength() {
        Operation op = StringOperation.byteLength(binName);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Return {@code true} if the bin contains a valid integer or float, {@code false}
     * otherwise.
     *
     * @return the query builder for method chaining
     */
    public P isNumeric() {
        Operation op = StringOperation.isNumeric(binName);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Return {@code true} if the bin contains a number matching {@code numericType}
     * (see {@link com.aerospike.client.sdk.operation.StringNumericType}), {@code false}
     * otherwise. For example, restrict to integer-only or float-only validation.
     *
     * @return the query builder for method chaining
     */
    public P isNumeric(int numericType) {
        Operation op = StringOperation.isNumeric(binName, numericType);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Return {@code true} if every cased codepoint in the bin is uppercase, {@code false}
     * otherwise.
     *
     * @return the query builder for method chaining
     */
    public P isUpper() {
        Operation op = StringOperation.isUpper(binName);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Return {@code true} if every cased codepoint in the bin is lowercase, {@code false}
     * otherwise.
     *
     * @return the query builder for method chaining
     */
    public P isLower() {
        Operation op = StringOperation.isLower(binName);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Return the UTF-8 bytes of the string as a blob (byte[]).
     *
     * @return the query builder for method chaining
     */
    public P stringToBlob() {
        Operation op = StringOperation.toBlob(binName);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Split the bin by Unicode codepoint — each codepoint becomes its own element of the
     * returned list.
     *
     * @return the query builder for method chaining
     */
    public P split() {
        Operation op = StringOperation.split(binName);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Split the bin by the {@code separator} substring. If the separator is absent the
     * result is a singleton list containing the whole string.
     *
     * @return the query builder for method chaining
     */
    public P split(String separator) {
        Operation op = StringOperation.split(binName, separator);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Treat the bin as base64-encoded text and returns the decoded bytes as a string.
     *
     * @return the query builder for method chaining
     */
    public P b64Decode() {
        Operation op = StringOperation.b64Decode(binName);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Match {@code pattern} (ICU regex syntax) against the bin and return {@code true} on
     * match, {@code false} otherwise.
     *
     * @return the query builder for method chaining
     */
    public P regexCompare(String pattern) {
        Operation op = StringOperation.regexCompare(binName, pattern);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Match {@code pattern} (ICU regex syntax) against the bin honoring
     * {@link com.aerospike.client.sdk.operation.StringRegexFlags} (e.g.
     * {@code CASE_INSENSITIVE}), which may be combined with bitwise OR. Returns
     * {@code true} on match, {@code false} otherwise.
     *
     * @return the query builder for method chaining
     */
    public P regexCompare(String pattern, int regexFlags) {
        Operation op = StringOperation.regexCompare(binName, pattern, regexFlags);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    // ----------------------------------------
    // Bit (BLOB)
    // ----------------------------------------

    /**
     * Read {@code bitSize} bits at {@code bitOffset} as raw bytes.
     *
     * @param bitOffset starting bit index
     * @param bitSize   number of bits to read
     * @return the query builder for method chaining
     */
    public P bitGet(int bitOffset, int bitSize) {
        Operation op = BitOperation.get(binName, bitOffset, bitSize);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Count bits set to {@code 1} in the given range.
     *
     * @param bitOffset starting bit index
     * @param bitSize   number of bits to scan
     * @return the query builder for method chaining
     */
    public P bitCount(int bitOffset, int bitSize) {
        Operation op = BitOperation.count(binName, bitOffset, bitSize);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Scan from the left for the first bit matching {@code value}.
     *
     * @param bitOffset starting bit index
     * @param bitSize   number of bits to scan
     * @param value     {@code true} to find a set bit, {@code false} for unset
     * @return the query builder for method chaining
     */
    public P bitLscan(int bitOffset, int bitSize, boolean value) {
        Operation op = BitOperation.lscan(binName, bitOffset, bitSize, value);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Scan from the right for the first bit matching {@code value}.
     *
     * @param bitOffset starting bit index
     * @param bitSize   number of bits to scan
     * @param value     {@code true} to find a set bit, {@code false} for unset
     * @return the query builder for method chaining
     */
    public P bitRscan(int bitOffset, int bitSize, boolean value) {
        Operation op = BitOperation.rscan(binName, bitOffset, bitSize, value);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Decode an integer from {@code bitSize} bits at {@code bitOffset}.
     *
     * @param bitOffset starting bit index
     * @param bitSize   width of the integer in bits
     * @param signed    {@code true} to interpret as two's-complement signed
     * @return the query builder for method chaining
     */
    public P bitGetInt(int bitOffset, int bitSize, boolean signed) {
        Operation op = BitOperation.getInt(binName, bitOffset, bitSize, signed);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Return the base64 text of the whole byte[] bin as a string.
     * Example:
     * <ul>
     * <li>bin = [0b00000001, 0b01000010, 0b00000011]</li>
     * <li>returns "AUID"</li>
     * </ul>
     * <p>
     *
     * @return the query builder for method chaining
     */
    public P bitB64Encode() {
        Operation op = BitOperation.b64Encode(binName);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Return the base64 text of {@code byteSize} bytes of the byte[] bin starting
     * at {@code byteOffset}, as a string. A negative {@code byteOffset} counts back from
     * the end of the blob. Note the span is expressed in <b>bytes</b>, unlike the bit
     * offsets and sizes the other bit read operations take.
     *
     * @param byteOffset starting byte index
     * @param byteSize   width in bytes
     * @return the query builder for method chaining
     */
    public P bitB64Encode(int byteOffset, int byteSize) {
        Operation op = BitOperation.b64Encode(binName, byteOffset, byteSize);
        queryBuilder.addOperation(op);
        return wrapResult();
    }

    /**
     * Create bit "b64Encode" operation on a byte range, with {@code byteSize} measured from
     * the end of the blob.
     * When {@code invertSize} is true, {@code byteSize} counts back from the blob's end
     * rather than forward from {@code byteOffset}, so a {@code byteSize} of 0 means "to the
     * end of the blob".
     *
     * @param byteOffset starting byte index
     * @param byteSize   width in bytes
     * @param invertSize when true, count back from blob's end
     * @return the query builder for method chaining
     */
    public P bitB64Encode(int byteOffset, int byteSize, boolean invertSize) {
        Operation op = BitOperation.b64Encode(binName, byteOffset, byteSize, invertSize);
        queryBuilder.addOperation(op);
        return wrapResult();
    }
}
