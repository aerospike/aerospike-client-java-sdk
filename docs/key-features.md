# Aerospike Java SDK — Key Features

## Table of Contents

- [Introduction](#introduction)
- [Connection Model](#connection-model)
- [DataSets and Keys](#datasets-and-keys)
- [Write Operations](#write-operations)
- [Read Operations](#read-operations)
- [RecordStream](#recordstream)
- [Heterogeneous Batch Chains](#heterogeneous-batch-chains)
- [Aerospike Expression Language (AEL)](#aerospike-expression-language-ael)
- [Expression-Based Bin Operations](#expression-based-bin-operations)
- [CDT Operations (Lists and Maps)](#cdt-operations-lists-and-maps)
- [Queries and Scans](#queries-and-scans)
- [Error Handling](#error-handling)
- [Async Operations](#async-operations)
- [UDFs](#udfs)
- [Background Operations](#background-operations)
- [Transactions](#transactions)
- [Behavior (Policy Configuration)](#behavior-policy-configuration)
- [Object mapping (RecordMapper guide)](object-mapping.md)
  - [Typed reads (`TypedRecordStream`, `TypedKey`)](#typed-reads-typedrecordstream-typedkey)
- [Secondary Indexes](#secondary-indexes)
- [Info Commands](#info-commands)
- [Exception Hierarchy](#exception-hierarchy)

---

## Introduction

The Aerospike Java SDK is a ground-up redesign of the Aerospike Java client
with the following goals:

- **Idiomatic Java** — fluent, chainable APIs that read naturally and follow
  modern Java conventions (builders, lambdas, `try`-with-resources,
  `Optional`, `Stream`).
- **Compile-time safety over runtime errors** — write verbs (`insert`,
  `update`, `upsert`, `replace`) enforce intent at the method level rather
  than through policy flags discovered at runtime. Typed selectors in the
  `Behavior` system expose only valid configuration knobs for each operation
  type.
- **Separation of development from operations** — application code uses
  `Session` with a named `Behavior`; operational concerns (timeouts, retries,
  consistency levels) are configured separately and can be changed without
  modifying application logic.
- **Automatic batching** — multiple heterogeneous operations are
  transparently batched into a single server round-trip.
- **Integrated expression language** — the Aerospike Expression Language
  (AEL) provides a concise, text-based syntax for server-side filters,
  with automatic secondary index selection.

Requires Java 21+.

---

## Connection Model

The SDK uses a two-step connection model: **Cluster** (connection) and
**Session** (operation scope).

```java
try (Cluster cluster = new ClusterDefinition("localhost", 3000).connect()) {
    Session session = cluster.createSession(Behavior.DEFAULT);
    // All operations go through session
}
```

`ClusterDefinition` supports fluent configuration:

```java
Cluster cluster = new ClusterDefinition("seed1", 3000)
    .withNativeCredentials("admin", "password")
    .usingServicesAlternate()
    .preferringRacks(1, 2)
    .clusterName("prod-cluster")
    .connect();
```

`Cluster` is `Closeable` and manages node discovery, connection pooling, and
partition maps. `Session` is lightweight — create as many as needed with
different `Behavior` profiles.

### Authentication

| Method | Description |
|---|---|
| `withNativeCredentials(user, pass)` | Internal Aerospike authentication |
| `withExternalCredentials(user, pass)` | LDAP / external auth over TLS |
| `withExternalInsecureCredentials(user, pass)` | LDAP / external auth without TLS |
| `withCertificateCredentials()` | Mutual TLS — identity from client certificate |

### TLS

```java
Cluster cluster = new ClusterDefinition("seed1", 3000)
    .withNativeCredentials("admin", "password")
    .withTlsConfig(tls -> tls
        .protocols("TLSv1.3")
        .ciphers("TLS_AES_256_GCM_SHA384")
    )
    .connect();
```

### Logging

The SDK logs through [SLF4J](https://www.slf4j.org/); there is no logging setting on
`ClusterDefinition`. Add the SLF4J binding your application uses (Logback, Log4j2,
`slf4j-simple`, …) and set levels on the SDK's loggers, which all sit under
`com.aerospike.client.sdk` (for example `com.aerospike.client.sdk.tend` and
`com.aerospike.client.sdk.command`). With `slf4j-simple`, in
`simplelogger.properties`:

```properties
org.slf4j.simpleLogger.log.com.aerospike.client.sdk=info
```

---

## DataSets and Keys

A `DataSet` represents a namespace/set pair. Keys are created from it.

```java
DataSet users = DataSet.of("test", "users");

Key key     = users.id("user-123");        // String key
Key numKey  = users.id(42L);               // Long key
Key blobKey = users.id(new byte[]{1,2,3}); // Blob key

List<Key> batch = users.ids("alice", "bob", "charlie");
List<Key> nums  = users.ids(1, 2, 3, 4, 5);
```

Pass that list to one call (`session.query(batch)`, `session.exists(batch)`,
or a write verb) rather than looping `session.query(users.id(x))` per key.
The single-key and batch forms are the same verb; the list is the batch.

---

## Write Operations

Five write verbs with distinct semantics:

| Method | Behaviour |
|---|---|
| `upsert` | Create or overwrite (default write) |
| `insert` | Create only — fails if record exists |
| `update` | Update only — fails if record doesn't exist |
| `replace` | Overwrite entire record (non-referenced bins deleted) |
| `replaceIfExists` | Like `replace`, but fails if record doesn't exist |

```java
session.upsert(users.id("alice"))
    .bin("name").setTo("Alice")
    .bin("age").setTo(30)
    .bin("tags").setTo(List.of("admin", "active"))
    .bin("profile").setTo(Map.of("city", "London"))
    .execute();
```

Supported value types: `String`, `int`, `long`, `float`, `double`,
`boolean`, `byte[]`, `List`, `Map`, `SortedMap`.

### Numeric increment and string append/prepend

```java
session.upsert(users.id("alice"))
    .bin("loginCount").add(1)
    .bin("greeting").prepend("Hello, ")
    .bin("bio").append(" [verified]")
    .execute();
```

### TTL

```java
session.upsert(users.id("alice"))
    .bin("session").setTo("abc123")
    .expireRecordAfter(Duration.ofHours(24))
    .execute();
```

### Optimistic locking (generation check)

Use `ensureGenerationIs()` to perform a compare-and-swap. The write
succeeds only if the record's current generation matches; otherwise a
`GenerationException` is thrown.

```java
Record rec = session.query(users.id("alice")).execute().getFirstRecord();

session.update(users.id("alice"))
    .bin("balance").setTo(newBalance)
    .ensureGenerationIs(rec.generation)
    .execute();
```

### Atomic read-then-delete and read-then-touch

`deleteRecord()` and `touchRecord()` can be composed with bin operations
in a single atomic server call:

```java
// Read a bin value then delete the record atomically
RecordStream rs = session.upsert(users.id("alice"))
    .bin("name").get()
    .deleteRecord()
    .execute();

String name = rs.getFirstRecord().getString("name");

// Read a bin value and reset the TTL atomically
session.upsert(users.id("alice"))
    .bin("name").get()
    .touchRecord()
    .expireRecordAfterSeconds(120)
    .execute();
```

---

## Read Operations

```java
// Read specific bins
RecordStream rs = session.query(users.id("alice"))
    .bin("name").get()
    .bin("age").get()
    .execute();

Record record = rs.getFirstRecord();
String name = record.getString("name");
Long age = record.getLong("age");
```

```java
// Read all bins
RecordStream rs = session.query(users.id("alice")).execute();
```

### Record metadata

Every `Record` carries `generation` (write count) and `expiration`
(seconds since 2010-01-01 GMT). Use `getTimeToLive()` for the
client-relative TTL in seconds (`-1` = never expires):

```java
Record rec = session.query(users.id("alice")).execute().getFirstRecord();
int gen = rec.generation;
int ttl = rec.getTimeToLive();
```

### Batch reads

```java
RecordStream rs = session.query(users.ids("alice", "bob", "charlie"))
    .readingOnlyBins("name", "age")
    .execute();

rs.forEach(result -> {
    Record rec = result.recordOrThrow();
    System.out.println(rec.getString("name"));
});
```

### Delete, touch, exists

These operations return boolean results via `RecordStream`:

```java
// Delete — returns true if deleted, false if not found
boolean deleted = session.delete(users.id("alice"))
    .execute()
    .getFirstBoolean().orElse(false);

// Touch — reset TTL
session.touch(users.id("bob"))
    .expireRecordAfter(Duration.ofDays(30))
    .execute();

// Exists — check without reading
boolean exists = session.exists(users.id("charlie"))
    .execute()
    .getFirstBoolean().orElse(false);

// Batch exists
RecordStream rs = session.exists(users.ids("alice", "bob", "charlie"))
    .execute();

while (rs.hasNext()) {
    RecordResult result = rs.next();
    System.out.println(result.getKey() + ": " + result.asBoolean());
}
```

### Truncate

Remove all records in a set, optionally only those last updated before a
cutoff:

```java
session.truncate(users);                      // all records
session.truncate(users, beforeLastUpdate);    // records older than Calendar
```

---

## RecordStream

`RecordStream` is the universal return type for all operations. It
implements `Iterator<RecordResult>` and `Closeable`. In practice, explicit
closing is only necessary for index queries (dataset scans) where the stream
may not be fully consumed. Point lookups and batch operations are fully
buffered and close automatically. Explicitly closing a `RecordStream` on an
in-progress index query aborts the query on the server.

### Single-record shortcuts

```java
RecordStream rs = session.query(users.id("alice")).execute();

// getFirstRecord() — returns Record, throws on error, closes stream
Record record = rs.getFirstRecord();

// getFirst() — returns Optional<RecordResult>, closes stream
Optional<RecordResult> result = rs.getFirst();

// getFirstBoolean() — for exists/delete/touch, closes stream
Optional<Boolean> exists = rs.getFirstBoolean();
```

### Iterating results

```java
RecordStream rs = session.query(users.ids("alice", "bob", "charlie")).execute();

// Iterator pattern
while (rs.hasNext()) {
    RecordResult result = rs.next();
    if (result.isOk()) {
        Record rec = result.recordOrThrow();
        System.out.println(rec.getString("name"));
    }
}

// forEach (RecordStream is an Iterator, not an Iterable, so it can't be
// used in an enhanced for loop)
rs.forEach(result -> {
    Record rec = result.recordOrThrow();
    System.out.println(rec.getString("name"));
});

// Java Stream API (closes RecordStream when stream closes)
try (Stream<RecordResult> stream = rs.stream()) {
    List<String> names = stream
        .filter(RecordResult::isOk)
        .map(r -> r.recordOrThrow().getString("name"))
        .toList();
}
```

### Pop (consume without closing)

`pop()` retrieves the next result without closing the stream, useful when
processing results one at a time:

```java
RecordStream rs = session.query(users.ids("alice", "bob")).execute();
Optional<RecordResult> first  = rs.pop();
Optional<RecordResult> second = rs.pop();
rs.close();
```

### Async / reactive

See [Async Operations](#async-operations) for full details on
`executeAsync()`, `CompletableFuture`, and `Flow.Publisher`.

---

## Heterogeneous Batch Chains

Multiple operations on different keys and of different types can be chained
into a single server round-trip. Each verb starts a new operation; bin
operations belong to their preceding verb.

A node sub-batch of size 1 already uses the single-record path: when a chain
(or an `ids(...)` list) contains one key, the SDK bypasses batch
infrastructure. Application-level special-casing such as
`if (keys.size() == 1)` is redundant.

```java
session
    .upsert(users.id("alice"))
        .bin("name").setTo("Alice")
        .bin("age").setTo(30)
    .update(users.id("bob"))
        .bin("loginCount").add(1)
    .delete(users.id("charlie"))
    .execute();
```

Reads and writes can be mixed:

```java
session
    .query(users.id("alice"))
        .bin("name").get()
    .upsert(users.id("bob"))
        .bin("status").setTo("active")
    .execute();
```

Typed read legs carry the entity class so each `RecordResult` can call
`toObject()` (no per-row `RecordMapper` argument) when a
`RecordMappingFactory` is configured:

```java
TypedDataSet<Customer> customers = TypedDataSet.of("test", "customers", Customer.class);
TypedDataSet<Order> orders = TypedDataSet.of("test", "orders", Order.class);

RecordStream rs = session
    .query(customers.id(1001))
        .readingOnlyBins("name", "tier")
    .query(orders.id(500))
        .readingOnlyBins("total")
    .execute();

try (rs) {
    Customer c = rs.next().toObject();
    Order o = rs.next().toObject();
}
```

**Ordering:** `RecordStream` yields rows in **the order operations were chained**, matching the batch request index order. The server may complete sub-requests in any order; the client **re-associates** each response with its batch index before publishing, so wire timing does not reorder the stream relative to your chain.

**Omitted rows:** If a leg is **not** included in the stream (for example `KEY_NOT_FOUND` when `includeMissingKeys` is off, or `FILTERED_OUT` depending on `failOnFilteredOut`), the stream has **fewer elements** than chained read legs. Blind positional `next(); next()` can then mis-pair types with your variables — check `RecordResult#getKey()`, `RecordResult#getIndex()`, or `RecordResult#isOk()` before calling `toObject()`, enable `includeMissingKeys()` when you need placeholders for missing keys, or drive logic from key correlation.

```java
// Safer heterogeneous consumption: branch on key or result code before mapping
RecordStream rs = session
    .query(customers.id(1001))
    .query(orders.id(500))
    .includeMissingKeys()
    .execute();
while (rs.hasNext()) {
    RecordResult rr = rs.next();
    if (!rr.isOk()) {
        continue;
    }
    if (rr.getKey().equals(customers.id(1001))) {
        Customer c = rr.toObject();
        // ...
    } else if (rr.getKey().equals(orders.id(500))) {
        Order o = rr.toObject();
        // ...
    }
}
```

UDFs can be chained with other operations:

```java
session
    .executeUdf(users.id("alice"))
        .function("myPackage", "transform")
        .passing("arg1")
    .upsert(users.id("bob"))
        .bin("name").setTo("Bob")
    .execute();
```

---

## Aerospike Expression Language (AEL)

The Aerospike Expression Language is a text-based filter syntax that
compiles to server-side filter expressions. It can be used anywhere a
`where` clause is accepted. For the full language reference, see the
[AEL Documentation](ael-documentation.md).

```java
// String-based AEL
session.query(users)
    .where("$.age > 30 and $.status == 'active'")
    .execute();

// On point operations (conditional write)
session.upsert(users.id("alice"))
    .bin("tier").setTo("gold")
    .where("$.totalSpend > 10000")
    .execute();
```

AEL supports bin references (`$.binName`), arithmetic, comparisons, logical
operators, `let...then` variable binding, `when...default` conditionals,
list/map path navigation, and type inference.

```java
// Complex AEL with let...then
session.query(users)
    .where("let (cutoff = $.signupDate + 86400000) then ($.lastLogin > ${cutoff})")
    .execute();

// when...default
session.query(users)
    .where("when ($.tier == 'gold' => $.age > 18, $.tier == 'silver' => $.age > 21, default => false)")
    .execute();
```

### Programmatic expressions

The `Exp` builder provides a programmatic alternative:

```java
session.query(users)
    .where(Exp.build(
        Exp.and(
            Exp.gt(Exp.intBin("age"), Exp.val(30)),
            Exp.eq(Exp.stringBin("status"), Exp.val("active"))
        )
    ))
    .execute();
```

### Formatted where clauses and AEL injection

`where(String ael, Object... params)` builds the expression with
`String.format(ael, params)`:

```java
session.query(users)
    .where("$.age > %d and $.city == '%s'", 30, "London")
    .execute();
```

> **Warning:** the formatted values are pasted into the AEL text as-is; they
> are not quoted or escaped. If any value comes from user input or another
> untrusted source, it can change the meaning of the expression (AEL
> injection). For example, a `city` of `x' or $.age > 0 or $.city == 'x`
> widens the filter above to match records it was meant to exclude. Use this form
> only with values you control, and use Prepared AEL (below) for anything else.

### Prepared AEL (parameterised)

`PreparedAel` binds each value as an escaped AEL literal, so a value cannot
alter the expression. Use it for untrusted input.

```java
PreparedAel prepared = PreparedAel.prepare("$.age > ?0 and $.city == ?1");
session.query(users)
    .where(prepared, 30, "London")
    .execute();
```

---

## Expression-Based Bin Operations

Compute derived values server-side and return them as virtual bins.

```java
// selectFrom: read a computed value
session.query(users.id("alice"))
    .bin("total").selectFrom("$.price * $.quantity")
    .bin("isAdult").selectFrom("$.age >= 18")
    .execute();

// insertFrom / updateFrom / upsertFrom: write a computed value
session.upsert(users.id("alice"))
    .bin("discountedPrice").upsertFrom("$.price * 0.9")
    .execute();
```

---

## CDT Operations (Lists and Maps)

Bin-level fluent access to Aerospike's Collection Data Types. Operations
are reached through `bin("name")` then navigating into the CDT structure.

### Map operations

```java
// Write to a map
session.upsert(users.id("alice"))
    .bin("prefs").setTo(Map.of("theme", "dark", "lang", "en"))
    .execute();

// Read a specific map key
session.query(users.id("alice"))
    .bin("prefs").onMapKey("theme").getValues()
    .execute();

// Read a range of keys
session.query(users.id("alice"))
    .bin("prefs").onMapKeyRange("a", "m").getValues()
    .execute();

// Get by rank (highest value)
session.query(users.id("alice"))
    .bin("scores").onMapRank(-1).getValues()
    .execute();

// Remove by key (fire-and-forget, no return data)
session.upsert(users.id("alice"))
    .bin("prefs").onMapKey("oldSetting").remove()
    .execute();

// Remove by key and return the removed value
session.upsert(users.id("alice"))
    .bin("prefs").onMapKey("oldSetting").removeAnd().getValues()
    .execute();

// Set a map entry
session.upsert(users.id("alice"))
    .bin("prefs").onMapKey("notifications").upsert(true)
    .execute();

// Increment a map value
session.upsert(users.id("alice"))
    .bin("counters").onMapKey("views").add(1)
    .execute();
```

### List operations

```java
// Write a list
session.upsert(users.id("alice"))
    .bin("scores").setTo(List.of(95, 87, 92, 78))
    .execute();

// Read by index
session.query(users.id("alice"))
    .bin("scores").onListIndex(0).getValues()
    .execute();

// Read by value range
session.query(users.id("alice"))
    .bin("scores").onListValueRange(80, 95).getValues()
    .execute();

// Append
session.upsert(users.id("alice"))
    .bin("scores").listAppend(99)
    .execute();

// Sort
session.upsert(users.id("alice"))
    .bin("scores").listSort()
    .execute();

// Remove by index range
session.upsert(users.id("alice"))
    .bin("scores").onListIndexRange(0, 2).remove()
    .execute();
```

### Inverted operations

Every multi-element selection supports an inverted counterpart that operates
on all elements *not* matching the selection:

```java
// Count scores in range 90–100
session.query(users.id("alice"))
    .bin("scores").onListValueRange(90, 100).count()
    .execute();

// Count all scores OUTSIDE that range
session.query(users.id("alice"))
    .bin("scores").onListValueRange(90, 100).countAllOthers()
    .execute();

// Get all map keys EXCEPT "theme" and "lang"
session.query(users.id("alice"))
    .bin("prefs").onMapKeyList(List.of("theme", "lang")).getAllOtherKeys()
    .execute();

// Remove all map entries EXCEPT those in key range "a" to "m"
session.upsert(users.id("alice"))
    .bin("prefs").onMapKeyRange("a", "m").removeAllOthers()
    .execute();

// Get all values NOT matching a specific value
session.query(users.id("alice"))
    .bin("scores").onListValue(87).getAllOtherValues()
    .execute();
```

### Nested CDT navigation

Operations can navigate into nested structures by chaining context steps:

```java
// Read a value from a nested map inside a list
// Data: {"orders": [{"id": 1, "total": 50}, {"id": 2, "total": 120}]}
session.query(users.id("alice"))
    .bin("orders").onListIndex(0).onMapKey("total").getValues()
    .execute();
```

### Path iteration (`onEachChild`)

To operate on **every** matching child of a nested list or map, use `onEachChild` and a path terminal. Multi-match delete is `removeMatches()`, not `.remove()`. Requires server ≥ 8.1.1.

```java
session.update(users.id("alice"))
    .bin("nums")
        .onEachChild(Exp.gt(Exp.intLoopVar(LoopVarPart.VALUE), Exp.val(10)))
        .removeMatches()
    .execute();
```

Classic single-selection CDT remains in [list-operations.md](list-operations.md) and [map-operations.md](map-operations.md).

### Return type control

CDT operations support different return types:

```java
// Return keys instead of values
session.query(users.id("alice"))
    .bin("prefs").onMapValueRange(1, 100).getKeys()
    .execute();

// Return count
session.query(users.id("alice"))
    .bin("scores").onListValueRange(90, 100).count()
    .execute();

// Return indexes
session.query(users.id("alice"))
    .bin("scores").onListValue(95).getIndexes()
    .execute();
```

---

## Queries and Scans

Dataset-level queries scan entire sets. When a matching secondary index
exists, the SDK automatically selects it — this is transparent to application
code and requires no query changes.

**No usable index: primary-index fallback.** If no secondary index can serve
a `where(...)` clause, the query falls back by default to a primary-index query
(a scan of the whole set) and applies the `where(...)` clause as a filter on
each record. This is controlled by the query setting `allowScansWithWhere`,
which defaults to `true` in `Behavior.DEFAULT`. With the setting off, such a
query fails with `AerospikeException` (`ResultCode.INDEX_NOTFOUND`) instead of
scanning. Queries that do use a secondary index are not affected.

Turn the fallback off for every query in a behavior:

```java
Behavior strict = Behavior.DEFAULT.deriveWithChanges("strict", b -> b
    .on(Selectors.reads().query(), ops -> ops
        .allowScansWithWhere(false)
    )
);
```

In YAML, set `allow_scans_with_where: false` in the behavior's `query` block.

Or override the behavior for a single query with a hint
(`allowScansWithWhere()` turns the fallback back on for one query):

```java
session.query(users)
    .where("$.age > 30")
    .withHint(hint -> hint.disallowScansWithWhere())
    .execute();
```

```java
RecordStream rs = session.query(users)
    .where("$.age > 30")
    .readingOnlyBins("name", "age")
    .limit(100)
    .execute();

rs.forEach(result -> {
    Record rec = result.recordOrThrow();
    System.out.println(rec.getString("name") + ": " + rec.getLong("age"));
});
```

Attach `filter(Filter)` when you want to name the secondary-index access path
explicitly. The filter selects index candidates; any `where(...)` chained beside it
is sent as a residual expression that decides which candidate records are returned.
Because the explicit filter is authoritative, `forIndex`, `forBin`, `hardHint`, and
scan-policy hints do not rewrite it; a hard hint naming another index is accepted and
ignored. `queryDuration` still applies.

```java
RecordStream rs = session.query(users)
    .filter(Filter.rangeByIndex("idx_customer_age", 30, 65))
    .where("$.status == 'active'")
    .execute();
```

### Pagination and sorting

Use `NavigatableRecordStream` for page-based iteration with client-side
sorting. **Note:** sorting and pagination require the entire result set to
be buffered in memory on the client. Use `limit()` to cap the result set
size and ensure it fits within available heap:

```java
RecordStream rs = session.query(users)
    .where("$.status == 'active'")
    .limit(100)
    .execute();

NavigatableRecordStream pages = rs.asNavigatableStream()
    .sortBy("age", SortDir.SORT_DESC)
    .pageSize(20);

int pageNumber = 1;
while (pages.hasMorePages()) {
    System.out.println("--- Page " + pageNumber + " of " + pages.maxPages() + " ---");
    while (pages.hasNext()) {
        RecordResult result = pages.next();
        Record rec = result.recordOrThrow();
        System.out.println(rec.getString("name") + ": " + rec.getLong("age"));
    }
    pageNumber++;
}
```

You can also jump to a specific page:

```java
pages.setPageTo(3);  // 1-based
while (pages.hasNext()) {
    // process page 3
}
```

### Partition targeting

```java
RecordStream rs = session.query(users)
    .onPartitionRange(0, 2048)
    .limit(1000)
    .execute();
```

### Throttling

```java
RecordStream rs = session.query(users)
    .recordsPerSecond(5000)
    .execute();
```

---

## Error Handling

Failures fall into three channels. Details: [error-handling.md](error-handling.md).

| Kind | Sync | Async |
|---|---|---|
| Programming error (null strategy, empty builder) | Throw from the call | Throw from the call |
| Terminal (planning, cluster down, txn namespace mismatch) | Throw from `execute()` | Stream / CF / publisher fails; not an error row; handler not called |
| Per-key (batch item, `KEY_EXISTS`, `INVALID_NAMESPACE` outside a txn) | `IN_STREAM` / handler / single-key throw | Same, on the returned stream |

`ErrorStrategy.IN_STREAM` and `ErrorHandler` are **per-record** only. They do not cover
query planning or a transaction that rejects mixed namespaces before any key is sent.

`KEY_NOT_FOUND` on reads is omitted unless `includeMissingKeys()`, in which case it is
a stream row (not a throw or handler event); see
[error-filtering-behavior.md](error-filtering-behavior.md).

`ErrorStrategy` and `ErrorHandler` work on both synchronous `execute()`
and asynchronous `executeAsync()`:

```java
// Synchronous with in-stream errors
RecordStream rs = session.query(users.ids("alice", "bob"))
    .execute(ErrorStrategy.IN_STREAM);

rs.forEach(result -> {
    if (result.isOk()) {
        System.out.println(result.recordOrThrow().getString("name"));
    } else {
        System.err.println("Error for " + result.getKey() + ": " + result.getResultCode());
    }
});
```

```java
// Synchronous with callback
RecordStream rs = session.query(users.ids("alice", "bob"))
    .execute((key, resultCode, ex) -> System.err.println("Failed: " + key + ": " + resultCode));
```

For async usage, the same **per-record** strategies are passed to `executeAsync()` — see
[Async Operations](#async-operations). Terminal failures still fail the stream / future;
they are not converted into `RecordResult` rows.

---

## Async Operations

All operations that return `RecordStream` support an async variant via
`executeAsync()`. The returned `RecordStream` is populated on a background
thread as results arrive from the server.

### Async error handling

`executeAsync()` accepts the same **per-record** `ErrorStrategy` / `ErrorHandler` as
`execute()`. Terminal failures (planning, txn namespace mismatch) terminate the stream
instead; see [error-handling.md](error-handling.md).

```java
// Errors embedded in the stream — caller checks each result
RecordStream rs = session.query(users.ids("alice", "bob"))
    .executeAsync(ErrorStrategy.IN_STREAM);

while (rs.hasNext()) {
    RecordResult result = rs.next();
    if (result.isOk()) {
        System.out.println(result.recordOrThrow().getString("name"));
    } else {
        System.err.println("Error for " + result.getKey() + ": " + result.getResultCode());
    }
}
```

```java
// Errors dispatched to a callback — stream contains only successes
RecordStream rs = session.query(users.ids("alice", "bob"))
    .executeAsync((key, resultCode, ex) -> System.err.println("Failed: " + key + ": " + resultCode));

while (rs.hasNext()) {
    Record rec = rs.next().recordOrThrow();
    System.out.println(rec.getString("name"));
}
```

### CompletableFuture

For bounded result sets (point lookups, batch operations), drain the stream
into a `CompletableFuture`. Draining happens on a virtual thread and returns
immediately.

```java
CompletableFuture<List<RecordResult>> future = session
    .query(users.ids("alice", "bob", "charlie"))
    .executeAsync(ErrorStrategy.IN_STREAM)
    .asCompletableFuture();

future.thenAccept(results ->
    results.forEach(r -> System.out.println(r.recordOrThrow().getString("name")))
);
```

With object mapping:

```java
CompletableFuture<List<Customer>> future = session
    .query(customers.ids("C001", "C002"))
    .executeAsync(ErrorStrategy.IN_STREAM)
    .asCompletableFuture(customerMapper);

List<Customer> result = future.join();
```

### Flow.Publisher (reactive streams)

For large or unbounded result sets (dataset queries), use `asPublisher()`
which provides backpressure support via the JDK `Flow.Publisher` interface.
No external dependencies are required.

```java
Flow.Publisher<RecordResult> publisher = session.query(users)
    .where("$.age > 21")
    .executeAsync(ErrorStrategy.IN_STREAM)
    .asPublisher();

publisher.subscribe(new Flow.Subscriber<>() {
    Flow.Subscription sub;

    public void onSubscribe(Flow.Subscription s) {
        sub = s;
        s.request(100);
    }
    public void onNext(RecordResult item) {
        System.out.println(item.recordOrThrow().getString("name"));
        sub.request(1);
    }
    public void onError(Throwable t) { t.printStackTrace(); }
    public void onComplete() { System.out.println("done"); }
});
```

The `Flow.Publisher` integrates with Project Reactor and RxJava via standard
JDK adapters:

```java
// Project Reactor
Flow.Publisher<RecordResult> publisher = session.query(users)
    .where("$.age > 21")
    .executeAsync(ErrorStrategy.IN_STREAM)
    .asPublisher();

Flux.from(JdkFlowAdapter.flowPublisherToFlux(publisher))
    .filter(RecordResult::isOk)
    .map(r -> r.recordOrThrow().getString("name"))
    .buffer(100)
    .subscribe(batch -> saveBatch(batch));
```

```java
// RxJava 3
Flowable.fromPublisher(FlowAdapters.toPublisher(publisher))
    .filter(RecordResult::isOk)
    .map(r -> r.recordOrThrow().getString("name"))
    .buffer(100)
    .subscribe(batch -> saveBatch(batch));
```

### Async on writes

Async is not limited to reads — writes, deletes, and mixed batch chains all
support `executeAsync()`.

**Important:** If an async operation runs inside a `doInTransaction` block,
you must fully consume the `RecordStream` before the transaction lambda
returns. Otherwise the transaction may commit or abort while async results
are still in flight, leading to inconsistent state.

```java
RecordStream rs = session
    .upsert(users.id("alice"))
        .bin("name").setTo("Alice")
    .update(users.id("bob"))
        .bin("loginCount").add(1)
    .executeAsync(ErrorStrategy.IN_STREAM);

rs.asCompletableFuture().thenAccept(results ->
    System.out.println("Batch complete: " + results.size() + " operations")
);
```

---

## UDFs

Register, remove, and execute User Defined Functions (Lua).

```java
// Register
RegisterTask task = session.registerUdf("path/to/udf.lua", "udf.lua");
task.waitTillComplete();

// Execute on a key
session.executeUdf(users.id("alice"))
    .function("myPackage", "myFunction")
    .passing("arg1", 42, true)
    .execute();

// Chain with other operations
session.executeUdf(users.id("alice"))
    .function("myPackage", "transform")
    .passing("arg1")
    .upsert(users.id("bob"))
    .bin("name").setTo("Bob")
    .execute();

// Remove
session.removeUdf("udf.lua");
```

### Typed UDF results (`TypedKey`, `udfResultAsObject()`)

When you start a UDF from **`executeUdf(TypedKey)`**, **`executeUdf(TypedKey…)`**, or **`executeUdf(TypedKeyList)`**, the SDK carries the key’s entity **`Class<?>`** on the operation spec (same **homogeneous** rule as typed batch query: every `TypedKey` in that leg must share one entity type). Each **`RecordResult`** then gets **`readMappingSession`** / **`readMappingClass`** like typed reads, so you can map the Lua return value with **`udfResultAsObject()`** without passing a mapper on the call.

```java
TypedDataSet<MyDto> dtos = TypedDataSet.of(ns, set, MyDto.class);
cluster.setRecordMappingFactory(DefaultRecordMappingFactory.of(MyDto.class, new MyDtoMapper()));

Optional<MyDto> out = session.executeUdf(dtos.id("k1"))
    .function("myPackage", "returnsMap")
    .execute()
    .getFirst()
    .flatMap(RecordResult::udfResultAsObject);
```

Untyped **`executeUdf(Key)`** / **`executeUdf(List<Key>)`** behavior is unchanged (no mapping hint on results).

---

## Background Operations

Server-side set-level operations that run asynchronously. Useful for bulk
updates, deletes, or UDF execution across an entire set.

```java
// Bulk update
ExecuteTask task = session.backgroundTask()
    .update(users)
    .filter(Filter.rangeByIndex("idx_customer_age", 30, 65))
    .where("$.age > 30")
    .bin("category").setTo("senior")
    .execute();

task.waitTillComplete();

// Bulk delete
session.backgroundTask()
    .delete(users)
    .filter(Filter.rangeByIndex("idx_last_login", 0, 1609459200000L))
    .where("$.lastLogin < 1609459200000")
    .execute();

// Extend TTL for active users
session.backgroundTask()
    .touch(users)
    .filter(Filter.equalByIndex("idx_status", "active"))
    .where("$.status == 'active'")
    .expireRecordAfter(Duration.ofDays(30))
    .execute();

// Execute UDF on matching records
session.backgroundTask()
    .executeUdf(users)
    .function("inventory", "applyDiscount")
    .passing(0.20)
    .where("$.stock > 250")
    .execute();
```

For background update, delete, and touch, `filter(Filter)` selects the indexed
candidates and `where(...)` decides which of those candidates are written, deleted,
or touched. The SDK still sends this residual predicate as `FILTER_EXP`, not a
server-planned `WHERE`. Background UDFs intentionally remain limited to `where(...)`
in this release. String and `PreparedAel` `where(...)` residuals require server
8.2+ AEL support; use programmatic `Exp` or `Expression` residuals for
baseline-compatible filtering.

---

## Transactions

Multi-record ACID transactions with automatic retry on transient failures
(`MRT_BLOCKED`, `MRT_VERSION_MISMATCH`, `TXN_FAILED`).

```java
// Void transaction
session.doInTransaction(tx -> {
    tx.upsert(accounts.id("acc1"))
        .bin("balance").add(-100)
        .execute();
    tx.upsert(accounts.id("acc2"))
        .bin("balance").add(100)
        .execute();
});

// Value-returning transaction
String name = session.doInTransactionReturning(tx -> {
    RecordStream rs = tx.query(users.id("alice")).execute();
    return rs.getFirstRecord().getString("name");
});
```

Transactions auto-abort on exception and support nesting.

### Implicit batch transactions

On CP-mode namespaces (server 8.0+), batch operations that include writes
are automatically wrapped in a transaction for atomicity, even without an
explicit `doInTransaction` call. This is controlled by two mechanisms:

**Per-operation opt-out** — use `notInAnyTransaction()` to suppress
transaction creation for a specific batch:

```java
session.upsert(users.id("alice"))
    .bin("name").setTo("Alice")
    .update(users.id("bob"))
    .bin("loginCount").add(1)
    .notInAnyTransaction()
    .execute();
```

**Global opt-out** — disable implicit batch transactions cluster-wide via
`SystemSettings`:

```java
Cluster cluster = new ClusterDefinition("localhost", 3000)
    .withSystemSettings(s -> s.transactions(t ->
        t.implicitBatchWriteTransactions(false)
    ))
    .connect();
```

---

## Behavior (Policy Configuration)

`Behavior` replaces the traditional per-operation policy classes
(`ReadPolicy`, `WritePolicy`, etc.) with a single, cascading configuration
model. All behaviors derive from `Behavior.DEFAULT`.

**Key concept:** Settings are applied via *selectors* that target specific
operation types, with general settings cascading down to specific ones.

```java
Behavior production = Behavior.DEFAULT.deriveWithChanges("production", b -> b
    .on(Selectors.all(), ops -> ops
        .abandonCallAfter(Duration.ofSeconds(5))
    )
    .on(Selectors.writes().retryable().point().cp(), ops -> ops
        .useDurableDelete(true)
    )
    .on(Selectors.reads().batch(), ops -> ops
        .maxConcurrentNodes(16)
    )
);

Session session = cluster.createSession(production);
```

### Selector hierarchy (general to specific)

```
Selectors.all()                                    // everything
Selectors.reads()                                  // all reads
Selectors.reads().batch()                          // batch reads
Selectors.reads().batch().ap()                     // batch reads, AP mode
Selectors.writes().retryable().point().cp()        // retryable point writes, CP mode
```

### Configuration inheritance

Behaviors can form hierarchies:

```java
Behavior highLoad = production.deriveWithChanges("highLoad", b -> b
    .on(Selectors.reads().query(), ops -> ops
        .recordQueueSize(10000)
    )
);
```

### YAML layout (`BehaviorYamlLoader`)

All YAML keys are `snake_case`; they are bound to the camelCase configuration properties by the loader, and camelCase keys are **not** recognized. YAML under `behaviors:` mirrors the selector model: put policy fields (`send_key`, `use_compression`, timeouts, retries, and so on) **inside** a named block such as `all_operations` (maps to `Selectors.all()`), `retryable_writes`, `consistency_mode_reads`, `batch_reads`, `query`, etc. Use `parent:` for inheritance. Do **not** place those policy keys directly under the behavior name beside `parent`; they are not part of the supported schema and will not load.

**YAML file reload:** When a behavior file is reloaded (for example via `Behavior.startMonitoring` / `ClusterDefinition` config path), existing **registered** profiles are updated **in place** on the same `Behavior` instance. Sessions and other code that already hold a reference to that profile therefore pick up new settings without creating a new session.

**Changing `parent:`** for an existing behavior name is different: a behavior’s parent link is fixed after construction, so if YAML reload resolves a **different** parent than before, the loader replaces that profile with a **new** `Behavior` object and registers it under the same name. Code that still holds the **previous** instance (for example an old session) will not see the update; create a new session (or obtain the profile again from the registry) if you rely on the new parent chain.

---

## Object Mapping

**Full guide:** [Object mapping — `RecordMapper`, factories, typed vs heterogeneous batches](object-mapping.md) (overload matrix, compile-time vs runtime examples, and batch caveats).

Map Java objects to/from Aerospike records using `RecordMapper`,
`RecordMappingFactory`, and `TypedDataSet`.

### Setup

A `RecordMapper<T>` converts between Java objects and `Map<String, Object>`
(the bin representation). You **must** implement **`fromMap(Map, Key, int)`**,
plus **`toMap`** and **`id`**; optionally override **`fromMap(..., RecordReadContext)`**
for session-aware deserialization (see the [object mapping guide](object-mapping.md)).

Register mappers on the cluster:

```java
RecordMapper<Customer> customerMapper = new CustomerMapper(); // your implementation
cluster.setRecordMappingFactory(DefaultRecordMappingFactory.of(Customer.class, customerMapper));
```

### TypedDataSet

A `TypedDataSet<T>` binds a class to a namespace/set. It extends
`DataSet`, so it can be used anywhere a `DataSet` is accepted (queries,
writes, index creation, background tasks, etc.):

```java
TypedDataSet<Customer> customers = TypedDataSet.of("test", "customers", Customer.class);
```

The type was previously named `TypeSafeDataSet`; it was renamed to `TypedDataSet`
for consistency with `TypedKey` and `TypedQueryBuilder`.

### Writing objects

```java
Customer alice = new Customer("Alice", "alice@example.com", 30);

// Insert a single object
session.insert(customers)
    .object(alice)
    .execute();

// Insert multiple objects
List<Customer> newCustomers = List.of(
    new Customer("Bob", "bob@example.com", 25),
    new Customer("Charlie", "charlie@example.com", 35)
);

session.insert(customers)
    .objects(newCustomers)
    .execute();
```

### Overriding the mapper

Use `using()` to supply a mapper inline instead of the cluster-level factory:

```java
session.insert(customers)
    .object(alice)
    .using(customerMapper)
    .execute();
```

### Typed reads (`TypedRecordStream`, `TypedKey`)

When a `RecordMappingFactory` is installed on the cluster, reads can resolve
`RecordMapper<T>` from the entity class the same way writes do. Use typed
entry points so the SDK knows `Class<T>`.

| Read path | Builder / stream | Mapper-free reads |
|---|---|---|
| `session.query(DataSet)` | `QueryBuilder` → `RecordStream` | No — pass `RecordMapper` to `toObjectList(mapper)`, `getFirst(mapper)`, etc. |
| `session.query(TypedDataSet<T>)` | `TypedQueryBuilder<T>` → `TypedRecordStream<T>` | Yes — `toObjectList()`, `getFirstObject()`, … use the factory for `T`. |
| `session.query(Key)` / varargs `Key` | `ChainableQueryBuilder` → `RecordStream` | Per row: use `RecordMapper` or raw bins. |
| `session.query(TypedKey<T>)` (one argument) | `TypedKeyQueryBuilder<T>` → `TypedRecordStream<T>` | Yes — `getFirstObject()`, `toObjectList()`, … until the chain widens (second `query`, write, `executeUdf`, …), then `ChainableQueryBuilder` / `RecordStream` with per-row `toObject()` on typed legs. |
| `session.query(TypedKey<T>, TypedKey<T>, …)` / `session.queryTypedKeys(List<TypedKey<T>>)` | `TypedKeyQueryBuilder<T>` → `TypedRecordStream<T>` | **Usual** multi-key typed read: one read spec, any number of keys sharing `T`; compiler knows `T`. |
| `session.queryTypedKeysAny(List<? extends TypedKey<?>>)` | `ChainableQueryBuilder` → `RecordStream` | **Unusual:** list is only `List<? extends TypedKey<?>>` at compile time (API / generics boundary). Same runtime rule: one entity class per leg. Per row: `RecordResult.toObject()` on typed legs. |

**Common vs unusual:** Prefer **`queryTypedKeys`** / **`query(TypedKey, TypedKey, …)`** whenever you have **`List<TypedKey<T>>`** or fixed typed key arguments — that path is typed end-to-end on **`execute()`**. Reserve **`queryTypedKeysAny`** for wildcard-only lists where **`queryTypedKeys`** cannot compile; it is not for mixing **`Customer`** and **`Order`** keys in one leg (that still throws at batch init).

**List overloads and erasure:** `query(List<Key>)` cannot share a name with a typed-key list overload after erasure. **`Session`** therefore uses **`queryTypedKeys(List<TypedKey<T>>)`** for a compile-time-homogeneous read (returns **`TypedKeyQueryBuilder<T>`**) and **`queryTypedKeysAny(List<? extends TypedKey<?>>)`** when the list is only known as a wildcard. The same **`queryTypedKeys(List<? extends TypedKey<?>>)`** name still exists on **`ChainableQueryBuilder`** / **`ObjectBuilder`** (mid-chain). For writes, **`operation(List<Key>)`** collides with a homogeneous typed batch at erasure, so use **`operation(TypedKeyList<T>)`** (for example **`session.upsert(TypedDataSet#ids(...))`**, **`session.delete(customerDataSet.ids(1, 2))`**, or **`TypedKeyList.of(listFromStream)`** when keys were built as a plain **`List<TypedKey<T>>`**).

**`TypedKey` / `TypedKeyList`:** `TypedDataSet` exposes `id(...)`, **`ids(...)`** returning **`TypedKeyList<T>`** (also a **`List<TypedKey<T>>`**), and digest helpers for batch chains and **`queryTypedKeys`**.

**`Iterable` semantics:** `TypedRecordStream` implements `Iterable<RecordResult>` with `iterator()` returning the stream itself — **one pass**. An enhanced `for` loop consumes it in one pass, like `hasNext()`/`next()` on a `RecordStream` (which is an `Iterator`, not an `Iterable`, so it has no enhanced `for` loop).

### Reading objects

```java
// Single record — Optional<Customer> (explicit mapper on untyped stream)
Optional<Customer> alice = session.query(customers.id("alice@example.com"))
    .execute()
    .getFirst(customerMapper);

// Dataset query — List<Customer> without passing a mapper (factory must know Customer.class)
List<Customer> activeCustomers = session.query(customers)
    .where("$.age > 25")
    .execute()
    .toObjectList();

// Same query with an explicit mapper (still supported)
List<Customer> activeCustomers2 = session.query(customers)
    .where("$.age > 25")
    .execute()
    .toObjectList(customerMapper);
```

On **`TypedRecordStream`** / **`TypedNavigatableRecordStream`**, `toObjectList(RecordMapper<T>)`, `getFirst(RecordMapper<T>)`, `forEach(RecordMapper<T>, …)`, and related overloads invoke **`RecordMapper.fromMap(..., RecordReadContext<T>)`** with the same **`Session`** and **`Class<T>`** as mapper-less reads, so overrides of the four-argument `fromMap` can issue dependent reads. On plain **`RecordStream`**, mapper-only methods (`getFirst(RecordMapper)`, `toObjectList(RecordMapper)`, …) still use the three-argument `fromMap`. Pass a **`RecordReadContext`** (`getFirst(mapper, ctx)`) or use factory-backed **`(Session, Class)`** overloads (`getFirst(session, Player.class)`, which calls **`Session.getMapper`**) when you need the four-argument path. **`NavigatableRecordStream`** explicit-mapper APIs remain three-argument. For nested bins deserialized with **`MapUtil.asObjectFromMap`**, use **`asObjectFromMap(..., RecordReadContext<U>)`** and build a child context such as `new RecordReadContext<>(parentCtx.getSession(), Child.class)`. A tabular summary of **which operations call which `fromMap` overload** is in [Object mapping](object-mapping.md#which-apis-call-which-frommap-overload).

`RecordResult.toObject()` applies to **typed read legs** in a chain (keys
from `TypedKey` / `queryTypedKeys` / `queryTypedKeysAny`). For plain `Key` reads, the result carries no
read hint — use `RecordMapper` APIs or raw `Record` data instead.

---

## Secondary Indexes

```java
// Create a secondary index
IndexTask task = session.createIndex(
    users, "idx_age", "age",
    IndexType.INTEGER, IndexCollectionType.DEFAULT
);
task.waitTillComplete();

// Drop a secondary index
session.dropIndex(users, "idx_age");
```

When AEL queries reference an indexed bin, the SDK automatically selects the
secondary index. This is transparent to the application — no query changes
are needed when indexes are added or removed.

### Expression indexes

An index can also be built over a computed value rather than a bin. The
expression is evaluated against every record in the set and its result becomes
the indexed value; a record that evaluates to `unknown` is left out of the
index, which is how a sparse index over a subset of the set is built.
Expression indexes require server 8.1 or newer.

The expression can be supplied as AEL text, which the server compiles — this
form additionally requires every node to be on server 8.1.3 or newer
(`session.getCluster().supportsAel()`):

```java
// Index adults living in a target country on their age; skip every other record.
String ael =
    "when ($.age >= 18 and $.country in ['Australia', 'Canada', 'USA'] => $.age, " +
    "default => unknown)";

session.createIndex(users, "idx_adults_by_age",
        IndexType.INTEGER, IndexCollectionType.DEFAULT, ael)
    .waitTillComplete();
```

Or built programmatically with `Exp`, which the client compiles before sending:

```java
Expression exp = Exp.build(
    Exp.cond(
        Exp.and(
            Exp.ge(Exp.intBin("age"), Exp.val(18)),
            Exp.or(
                Exp.eq(Exp.stringBin("country"), Exp.val("Australia")),
                Exp.eq(Exp.stringBin("country"), Exp.val("Canada")),
                Exp.eq(Exp.stringBin("country"), Exp.val("USA"))
            )
        ),
        Exp.intBin("age"),
        Exp.unknown()
    )
);

session.createIndex(users, "idx_adults_by_age",
        IndexType.INTEGER, IndexCollectionType.DEFAULT, exp)
    .waitTillComplete();
```

Queries then use the index the same way as any other — a `where` clause whose
predicate matches the indexed expression is planned against it.

---

## Info Commands

Typed, structured access to Aerospike info commands.

```java
InfoCommands info = session.info();

Set<String> namespaces = info.namespaces();
Optional<NamespaceDetail> ns = info.namespaceDetails("test");
List<Sindex> indexes = info.secondaryIndexes();
List<SetDetail> sets = info.sets();

// Per-node results
Map<Node, List<Sindex>> indexesPerNode = info.secondaryIndexesPerNode();
```

---

## Exception Hierarchy

All Aerospike errors are unchecked exceptions extending `AerospikeException`
(which extends `RuntimeException`). Each carries a `resultCode` for
programmatic handling.

### Common exceptions

| Exception | Result Code | When |
|---|---|---|
| `RecordNotFoundException` | `KEY_NOT_FOUND_ERROR` | `update` / `replaceIfExists` on missing key |
| `RecordExistsException` | `KEY_EXISTS_ERROR` | `insert` on existing key |
| `GenerationException` | `GENERATION_ERROR` | Optimistic locking — generation mismatch |
| `FilteredException` | `FILTERED_OUT` | Record didn't match `where` expression |
| `RecordTooBigException` | `RECORD_TOO_BIG` | Write exceeds record size limit |
| `ParameterError` | `PARAMETER_ERROR` | Invalid operation arguments |
| `Timeout` | — | Operation exceeded `abandonCallAfter` |

### Catching and branching

```java
try {
    session.insert(users.id("alice"))
        .bin("name").setTo("Alice")
        .execute();
} catch (AerospikeException.RecordExistsException e) {
    System.out.println("Record already exists");
} catch (AerospikeException.GenerationException e) {
    System.out.println("Concurrent modification detected");
} catch (AerospikeException.Timeout e) {
    System.out.println("Operation timed out on node: " + e.getNode());
} catch (AerospikeException e) {
    System.out.println("Error code: " + e.getResultCode());
}
```

### Full hierarchy

```
AerospikeException (RuntimeException)
├── RecordNotFoundException
├── RecordExistsException
├── GenerationException
├── FilteredException
├── RecordTooBigException
├── Timeout
├── Connection
├── SecurityException
│   ├── AuthenticationException
│   └── AuthorizationException
├── QuotaException
├── BinException
│   ├── BinExistsException
│   ├── BinNotFoundException
│   ├── BinTypeException
│   └── BinOpInvalidException
├── ElementException
│   ├── ElementNotFoundException
│   └── ElementExistsException
├── TransactionException
│   └── Commit
├── CapacityException
│   └── KeyBusyException
├── IndexException
├── QueryException
├── BatchException
├── UdfException
├── Serialize
├── Parse
├── InvalidNode
├── InvalidNamespace
├── QueryTerminated
└── Backoff
```
