# Aerospike Java SDK

A ground-up redesign of the Aerospike Java client — fluent, type-safe, and built for modern Java (21+).

## AI coding agent entry point

Maven central artifact `com.aerospike:aerospike-client-sdk`.

**Three Aerospike Java client packages exist and they are not interchangeable:**

| Package | What it is |
|---|---|
| `aerospike-client-sdk` | this SDK - fluent, type-safe, and built for modern Java (21+) with virtual thread support. |
| `aerospike-client-jdk8` | the legacy client for JDK8+ - a different API entirely |
| `aerospike-client-jdk21` | the legacy client for JDK21+ - a different API entirely with virtual thread support. |

Authoritative version: `<version>` in the root `pom.xml`. A developer preview whose signatures
may change between releases. Requires Java 21+ (24+ recommended for virtual thread
performance) and Maven 3.9.5+.

**This is not the legacy client.** `com.aerospike:aerospike-client-sdk` and
`com.aerospike:aerospike-client-jdk21` are different APIs. Do not mix their idioms —
see Known traps.

New here? Start with the [Quick Start](docs/README.md), then use the table below.

### What to read, by task

For comprehensive documentation with code examples for every feature, see the
[Key Features Guide](docs/key-features.md).

| Feature | Description | Authoritative for |
|---|---|---|
| **Fluent write verbs** | `insert`, `update`, `upsert`, `replace`, `replaceIfExists` — intent is explicit at the method level | [Write Operations](docs/key-features.md#write-operations) |
| **Reads & RecordStream** | Universal `RecordStream` return type with Iterator, Stream, and CompletableFuture support | [Read Operations](docs/key-features.md#read-operations), [RecordStream](docs/key-features.md#recordstream) |
| **Heterogeneous batching** | Mix reads, writes, deletes, and UDFs across different keys in a single server round-trip | [Batch Chains](docs/key-features.md#heterogeneous-batch-chains) |
| **AEL (Expression Language)** | Text-based server-side filters with automatic secondary index selection | [AEL Reference](docs/ael-documentation.md) |
| **Expression bin ops** | Compute derived values server-side (`selectFrom`, `upsertFrom`) | [Expression Ops](docs/key-features.md#expression-based-bin-operations) |
| **List & Map CDT operations** | Fluent navigation and manipulation of nested collection data types | [List Ops](docs/list-operations.md), [Map Ops](docs/map-operations.md) |
| **CDT path expressions** | Iterate, filter, collect, modify, or remove matching nested elements (`onEachChild`, `removeMatches`) | [Path iteration](docs/key-features.md#path-iteration-oneachchild) |
| **Async & reactive** | `executeAsync()` with `CompletableFuture` and `Flow.Publisher` (backpressure) | [Async Operations](docs/key-features.md#async-operations) |
| **Transactions** | Multi-record ACID transactions with automatic retry on transient failures | [Transactions](docs/key-features.md#transactions) |
| **Behavior (policy config)** | Cascading, selector-based configuration — separate dev concerns from ops concerns | [Behavior](docs/key-features.md#behavior-policy-configuration) |
| **Object mapping** | `RecordMapper` and `TypedDataSet` for mapping Java objects to/from records | [Object Mapping](docs/key-features.md#object-mapping) |
| **Queries & scans** | Dataset-level queries with pagination, sorting, partition targeting, and throttling | [Queries](docs/key-features.md#queries-and-scans) |
| **VECTOR & Top-K** | Native VECTOR bins, vector-distance expressions, and globally merged one/two-key Top-K queries | `VectorTopKQueryExample` |
| **Background operations** | Server-side bulk updates, deletes, and UDF execution across entire sets | [Background Ops](docs/key-features.md#background-operations) |
| **UDFs** | Register, execute, and chain Lua User Defined Functions | [UDFs](docs/key-features.md#udfs) |
| **Secondary indexes** | Create and drop indexes; AEL queries use them automatically | [Indexes](docs/key-features.md#secondary-indexes) |
| **Info commands** | Typed, structured access to cluster metadata (namespaces, sets, indexes) | [Info Commands](docs/key-features.md#info-commands) |
| **Exception hierarchy** | Fine-grained unchecked exceptions with result codes for programmatic handling | [Exceptions](docs/key-features.md#exception-hierarchy) |


### Repository map

```text
aerospike-client-java-sdk/
├── README.md            entry point (this file)
├── AGENTS.md            pointer to the AI coding agent entry point section above
├── AI_PIPELINE.md       build, test, conventions and gotchas for AI agents
├── AI_VALIDATIONS.yaml  checks a change must pass (build, tests, examples, API stability)
├── pom.xml              parent POM — authoritative <version>; modules client, examples, benchmarks
├── docs/                narrative reference — 30 documents
│   ├── README.md        Quick Start + docs index — start here
│   ├── key-features.md  feature-by-feature reference with examples
│   ├── ael-documentation.md, ael/   Aerospike Expression Language
│   ├── list-operations.md, map-operations.md, string-operations.md
│   ├── api-builder-reference.md, object-mapping.md, exception-hierarchy.md
│   ├── internal/        plans, PRDs and specs for maintainers — not an API reference
│   └── ...
├── client/
│   ├── src/main/java/com/aerospike/client/sdk/   410 source files
│   │   ├── ael/         expression language
│   │   ├── cdt/         list and map operations
│   │   ├── exp/         expressions
│   │   ├── policy/      Behavior and policy configuration
│   │   ├── query/       queries, scans, RecordStream
│   │   ├── vector/      VECTOR value type and distance metrics
│   │   ├── discovery/   seed providers and address translators
│   │   └── operation/, info/, task/, metrics/, command/, tend/, util/
│   └── src/test/java/com/aerospike/client/sdk/   260 test files
│       └── command/, discovery/, exp/, mapper/, metrics/, policy/, query/, tend/, util/, vector/, ...
├── examples/            23 runnable examples that double as documentation source
│   ├── README.md        how to build and run them
│   └── run_examples     ./run_examples <ExampleName>
└── benchmarks/          load generator (run_benchmarks), not an API reference
```

Javadoc: `mvn javadoc:javadoc`.

### Precedence when sources disagree

1. Javadoc and `client/src/main` for signatures — the API is still changing
2. `client/src/test` for actual behavior, including edge cases
3. `examples/` for idiomatic usage — they are exercised by the runner
4. `docs/` for concepts and the feature map
5. aerospike.com/docs for server-side semantics and version gates

A narrative doc that contradicts the source is stale, not authoritative. Report it.

### Known traps

* **Do not mix legacy client idioms into SDK code.** No `AerospikeClient`,
  no `WritePolicy`/`RecordExistsAction` flags, no `Exp.build(...)` trees. The SDK
  expresses intent through the verb (`insert` vs `upsert`), configuration through
  `Behavior`, and filters through AEL strings.
* **Do not hand-roll batch fan-out.** Use the heterogeneous batch chain, and pass
  `dataSet.ids(...)` rather than looping over `dataSet.id(...)`.
* **`Cluster` is `Closeable`** — wrap it in try-with-resources; do not create one
  per request.
* **Do not special-case a batch of one key.** A node sub-batch of size 1 already uses the single-record path. Application-level `if (n == 1)` branching is redundant; generated code has been observed reimplementing this optimization. See [Heterogeneous Batch Chains](docs/key-features.md#heterogeneous-batch-chains).
* **Do not loop single-key calls to emulate a batch.** Pass `users.ids(...)` (or a `List<Key>`) to `session.query`, `session.exists`, or a write verb. The SDK uses the same verb for one key and many; looping `session.query(users.id(x))` issues sequential point calls.
* **Path-expression removal is `onEachChild(…).removeMatches()`, not a missing API.** Do not build `CdtOperation.modifyByPath` with `Exp.removeResult()`, and do not use `.remove()` after `onEachChild` — `.remove()` is the single-selection terminal. Server 8.1.1+. See [Path iteration](docs/key-features.md#path-iteration-oneachchild).

### Verifying generated code

    mvn compile
    mvn test
    ./examples/run_examples <ExampleName> -h localhost -p 3000 -n test

### Aerospike agent skills

[aerospike/agent-skills](https://github.com/aerospike/agent-skills) carries
core-database and data-modeling guidance - key design, record sizing, collection
choice, indexing. Complementary to this repo, which is authoritative for the SDK API.

### Building

```bash
mvn compile        # Compile
mvn test           # Run tests
mvn javadoc:javadoc  # Generate Javadoc
```

### Installation

Include this library in your application via a maven dependency. Replace $version with the expected library version.

<dependency>
    <groupId>com.aerospike</groupId>
    <artifactId>aerospike-client-sdk</artifactId>
    <version>$version</version>
</dependency>

### Requirements

- Java 21+ (Java 24+ recommended for improved virtual thread performance)
- Maven 3.9.5+

### Resources

- **Maven Central:** https://mvnrepository.com/artifact/com.aerospike/aerospike-client-sdk
- **Documentation:** https://aerospike.com/docs/develop/client/sdk/
- **API Reference:** https://javadoc.io/doc/com.aerospike/aerospike-client-sdk/latest/com/aerospike/client/sdk/package-summary.html
- **Source:** https://github.com/aerospike/aerospike-client-java-sdk
