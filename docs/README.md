# Aerospike Java SDK documentation

Start with the Quick Start below, then use the [index](#documentation-index) to find the
guide or reference you need. For installation, requirements and build commands, see the
[project README](../README.md).

## Quick Start

```java
import com.aerospike.client.sdk.Cluster;
import com.aerospike.client.sdk.ClusterDefinition;
import com.aerospike.client.sdk.DataSet;
import com.aerospike.client.sdk.Record;
import com.aerospike.client.sdk.Session;
import com.aerospike.client.sdk.policy.Behavior;
import java.util.List;
import java.util.Map;

public class QuickStart {
    public static void main(String[] args) {
        // Connect to the cluster
        try (Cluster cluster = new ClusterDefinition("localhost", 3000)
                .withNativeCredentials("admin", "password")
                .connect()) {

            Session session = cluster.createSession(Behavior.DEFAULT);
            DataSet users = DataSet.of("test", "users");

            // --- Insert some data ---
            session.upsert(users.id("alice"))
                .bin("name").setTo("Alice")
                .bin("age").setTo(30)
                .bin("tags").setTo(List.of("admin", "active"))
                .bin("scores").setTo(List.of(95, 87, 92, 78))
                .bin("prefs").setTo(Map.of("theme", "dark", "lang", "en"))
                .execute();

            // --- Read it back ---
            Record record = session.query(users.id("alice"))
                .execute()
                .getFirstRecord();

            System.out.println(record.getString("name"));  // Alice
            System.out.println(record.getLong("age"));      // 30

            // --- Update a bin ---
            session.update(users.id("alice"))
                .bin("age").setTo(31)
                .execute();

            // --- Append to a list ---
            session.upsert(users.id("alice"))
                .bin("scores").listAppend(99)
                .execute();

            // --- Query a list range ---
            session.query(users.id("alice"))
                .bin("scores").onListValueRange(90, 100).getValues()
                .execute();

            // --- Set a map entry ---
            session.upsert(users.id("alice"))
                .bin("prefs").onMapKey("notifications").upsert(true)
                .execute();

            // --- Read a map key ---
            session.query(users.id("alice"))
                .bin("prefs").onMapKey("theme").getValues()
                .execute();

            // --- Filter with AEL ---
            session.query(users)
                .where("$.age > 25 and 'active' in $.tags")
                .execute();
        }
    }
}
```

### What's happening

1. **Connect** — `ClusterDefinition` configures the connection (hosts, credentials, TLS);
   calling `.connect()` returns a `Cluster` that manages node discovery and connection
   pooling. `Cluster` is `Closeable` — wrap it in try-with-resources.

2. **Session** — A lightweight handle through which all operations flow. Create as many as
   you need with different `Behavior` profiles to vary timeouts, retries, and consistency
   settings without changing application code.

3. **Write verbs** — `upsert`, `insert`, `update`, `replace`, and `replaceIfExists` each
   enforce intent at the method level. No more runtime policy flags.

4. **Reads** — `session.query(key)` returns a `RecordStream` that works as an `Iterator`,
   a Java `Stream`, or a `CompletableFuture`.

5. **CDT operations** — Bins containing Lists and Maps are manipulated through a fluent
   navigation chain: select elements (`.onListValueRange(...)`, `.onMapKey(...)`), then
   choose an action (`.getValues()`, `.remove()`, `.count()`). See the
   [List Operations](list-operations.md) and [Map Operations](map-operations.md)
   references for every available operation.

6. **AEL filtering** — The Aerospike Expression Language lets you write server-side filters
   as concise strings (`"$.age > 25"`). When a matching secondary index exists, the SDK
   selects it automatically. See the [AEL Documentation](ael-documentation.md) for
   the full language reference.

## Documentation index

### Guides

| Document | What it covers |
|---|---|
| [Key Features](key-features.md) | Tour of the whole SDK with examples: connecting, reads, writes, batches, CDTs, queries, async, transactions, `Behavior`, object mapping, UDFs, indexes, info commands |
| [Dynamic Operations](dynamic-operations.md) | Building operations at run time: bins from a `Map`, the bins/id/values shorthand, variable keys and CDT operations |
| [Object Mapping](object-mapping.md) | Reading and writing Java objects with `RecordMapper` and `TypedDataSet` |
| [Error Handling](error-handling.md) | How `execute()` / `executeAsync()` report errors, and `ErrorStrategy.IN_STREAM` |
| [String Operations](string-operations.md) | Server string read/modify operations (Aerospike Database 8.1.3+) |
| [Writing a Seed Provider or Address Translator](discovery-plugin-guide.md) | Custom `SeedCandidateProvider` and `AddressTranslator` plugins |

### Reference

| Document | What it covers |
|---|---|
| [API Builder Reference](api-builder-reference.md) | The methods available at each step of the fluent API and how the builders chain |
| [List Operations](list-operations.md) | Every list CDT operation |
| [Map Operations](map-operations.md) | Every map CDT operation |
| [Exception Hierarchy](exception-hierarchy.md) | The `AerospikeException` subclasses and when each is thrown |
| [RecordStream Error Filtering](error-filtering-behavior.md) | How `KEY_NOT_FOUND_ERROR` and `FILTERED_OUT` results are handled per operation type and flag |
| [Durable Delete Behavior](durable-delete-behavior.md) | When durable delete is sent, explicitly or implicitly for SC namespaces |
| [SDK Logging (Java)](logging-java.md) | How the SDK logs through SLF4J and its logger names; written as a design document |

### Aerospike Expression Language (AEL)

| Document | What it covers |
|---|---|
| [AEL Reference](ael-documentation.md) | The full AEL language reference |

#### AEL feature specifications (`ael/`)

These pages are the per-feature specifications behind the AEL v2 plan
([internal/ael-changes-for-v2.md](internal/ael-changes-for-v2.md)). Some features they
describe have shipped and some are still planned. Treat them as design specifications,
not as a description of the current release.

| Document | What it covers |
|---|---|
| [AEL Path Expressions](ael/path-expressions.md) | AEL path syntax (`$.store.book.*.remove()`) and its `CTX` / `CdtOperation` mapping |
| [Regex Filtering](ael/regex-filtering.md) | The `=~` operator |
| [String Functions](ael/string-functions.md) | AEL string library functions |
| [Bit Operations](ael/bit-operations.md) | Bitwise operations on BLOB bins |
| [HLL and Geo](ael/hll-and-geo.md) | HyperLogLog and GeoJSON support |
| [List / Map Functions](ael/list-map-functions.md) | `ListExp` / `MapExp` coverage compared with the AEL grammar |
| [mapKeys and mapValues](ael/map-keys-values.md) | Support for `mapKeys` and `mapValues` |
| [Sub-expressions](ael/sub-expressions.md) | Sub-expressions as path parameters |
| [Type Inference](ael/type-inference.md) | How AEL derives the types of bins, keys, values and variables |

### Internal working documents (`internal/`)

Plans, PRDs, test specifications and implementation notes for SDK maintainers. They may
describe behavior that was never built or has since changed. Do not use them as a
reference for the SDK API.

| Document | What it covers |
|---|---|
| [AEL v2 Changes](internal/ael-changes-for-v2.md) | Features and changes planned for AEL v2 |
| [AEL Test Specifications](internal/ael-test-specifications.md) | Test cases run by the `AelTestSpecRunner` example |
| [Java SDK Logging PRD](internal/logging-java-prd.md) | Requirements for the move to SLF4J logging; describes the old logging API it replaced |
| [Mapping Engine and Session Extensions](internal/mapping-engine-and-session-extensions.md) | Specification for the cluster-scoped mapping engine and pluggable session extensions |
| [Read-Only Query Operations](internal/read-only-query-operations.md) | Implementation notes for CDT and expression reads in query builders |
| [CDT Path Expressions: Legacy `CTX` Mapping](internal/cdt-path-expressions-api.md) | Mapping of path operations onto `CdtOperation.selectByPath` / `modifyByPath`, for legacy-client ports |
