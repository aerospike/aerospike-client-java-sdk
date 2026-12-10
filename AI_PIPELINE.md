# AI_PIPELINE.md — aerospike-client-java-sdk

## Overview

Aerospike Java Client SDK (`com.aerospike:aerospike-client-sdk`): a fluent, type-safe redesign of the
Aerospike Java client, currently a developer preview. Pure Java 21, multi-module Maven build.

## Build

From the repo root:

```bash
mvn -B -ntp verify -DskipTests
```

Compiles all modules (`client`, `examples`, `benchmarks`) including test sources, and packages jars
(plain jar plus `jar-with-dependencies`). Requires JDK 21+ and Maven 3.9.5+ (README).

## Test

Tests are JUnit 6 (Jupiter) + AssertJ, all in `client/src/test/java`. **`client/pom.xml` sets
`<skipTests>true</skipTests>`, so plain `mvn test` runs nothing.** Always pass `-DskipTests=false`.

Full suite (the CI invocation from `.github/workflows/pr-open.yaml`):

```bash
mvn --batch-mode --no-transfer-progress --fail-at-end --errors verify -DskipTests=false
```

Required service: most test classes extend `ClusterTest`, which connects to a live Aerospike server in
`@BeforeAll`. Defaults (from `client/src/test/java/com/aerospike/client/sdk/Args.java`): host
`127.0.0.1`, port `3000`, namespace `test`, set `test`. CI uses an Enterprise server (versions in
`.github/test_servers_pr.json`, currently 8.1.x) with a `test` namespace, in-memory storage,
`replication-factor 1`, `allow-ttl-without-nsup true`. Override connection settings with
`-Dargs='...'`, e.g.:

```bash
mvn -B -ntp -pl client test -DskipTests=false -Dargs='-h 10.0.0.5 -p 3000 -n test -U admin -P secret'
```

Options include `-h/-p/-n/-s/-c`, `-U/-P`, `-auth`, `-tls`, `-caFile`, `-clientCertFile`,
`-clientKeyFile`, `-a` (services alternate), `-container-prefix`.

Subset of tests:

```bash
mvn -B -ntp -pl client test -DskipTests=false -Dtest='CtxSerdeTest,AerospikeComparatorTest' -Dsurefire.failIfNoSpecifiedTests=false
```

Some classes are pure unit tests that need no server (e.g. `CtxSerdeTest`, `AerospikeComparatorTest`,
`*WireTest`, `metrics/HistogramTest`, `tend/SeedRefresherTest`), but there is no tag or profile that
separates them; anything extending `ClusterTest` needs the server.

Known defects pinned by tests are tagged `known-defect` (`KnownDefect.java`):
`mvn -pl client test -DskipTests=false -Dgroups=known-defect`.

CI also runs the examples against the server after the test step:

```bash
mvn -B -ntp -pl examples -am package -DskipTests
cd examples && java -jar target/*-jar-with-dependencies.jar all -h 127.0.0.1 -p 3000 -n test
```

Coverage: JaCoCo runs on the `client` module when tests are enabled (report at
`client/target/site/jacoco/`), with `com/aerospike/client/sdk/ael/**` excluded. There is no coverage
threshold.

## Lint / Format / Type-check

None configured (no checkstyle, spotless, PMD, or errorprone in any pom). Javadoc uses
`<doclint>none</doclint>`.

## Architecture & key directories

- `pom.xml` — parent POM (`aerospike-parent`); all dependency and plugin versions live in its
  `<properties>` / `<dependencyManagement>`.
- `client/` — the SDK library (artifact `aerospike-client-sdk`).
  - `src/main/java/com/aerospike/client/sdk/` — public API at the package root (`Cluster`,
    `ClusterDefinition`, `Session`, `DataSet`, `Key`, `Record`, `RecordStream`, builders, `AerospikeException`,
    `ResultCode`, ...). Subpackages: `ael` (Aerospike Expression Language parser/materializer), `cdt`,
    `command` (wire protocol, batch, txn), `discovery`, `exp`, `info`, `metrics`, `operation`,
    `policy` (`Behavior`, settings), `query`, `task`, `tend` (cluster tending), `util`, `vector`.
  - `src/main/resources/` — filtered resources (Maven property substitution is on).
  - `src/test/java/com/aerospike/client/sdk/` — tests mirroring the main packages;
    `ClusterTest` (shared live-cluster base), `Args` (connection args), `junit/` (`@RequiresServerFeature`
    extension), `suite/` (JUnit Platform suites, not picked up by surefire's default includes).
  - `src/test/resources/META-INF/services/java.net.spi.InetAddressResolverProvider` — registers a test
    `GuardedResolverProvider` for DNS during tests.
- `examples/` — runnable example programs (`aerospike-examples-sdk`), YAML configs in
  `src/main/resources`.
- `benchmarks/` — benchmark tool (`aerospike-benchmarks-sdk`).
- `docs/` — feature and design docs (AEL, CDT ops, error handling, exception hierarchy, logging).
- `.github/workflows/` — `pr-open.yaml` (PR CI: build, tests, examples against server matrix),
  `nightly.yaml`, `build-release.yaml`, `push-to-stage.yaml`, `publish-artifact.yaml`.

## Conventions

- Java 21 (`<java.version>21</java.version>`, compiled with `--release 21`). CI derives the JDK
  version from this property.
- Every source file starts with the Apache 2.0 Aerospike copyright header (`Copyright 2012-2026
  Aerospike, Inc.`); copy it from an existing file.
- Dependency versions are declared only in the parent POM properties and `dependencyManagement`;
  modules reference dependencies without versions. Runtime deps of the client are deliberately few
  (jbcrypt, snakeyaml, bcprov, slf4j-api; lombok is `provided`). Do not add new runtime dependencies
  without a strong reason.
- Lombok is used and must stay registered in `annotationProcessorPaths` (needed for JDK 23+).
- Errors surface as unchecked `AerospikeException` (and its subclasses) carrying a `ResultCode`; see
  `docs/exception-hierarchy.md` and `docs/error-handling.md`.
- API style is fluent builders off `Session` (`session.upsert(key).bin("x").setTo(1).execute()`);
  write intent is expressed by verb (`insert`/`update`/`upsert`/`replace`/`replaceIfExists`), not policy
  flags. Configuration is via `Behavior`.
- Public API = types in the packages listed in `client/pom.xml` javadoc `sourceFileIncludes`. Treat
  changes to them as API changes.
- Tests that need a newer server use `@RequiresServerFeature` or `Assumptions.assumeTrue(...)` on
  `args.serverVersion`, so they skip rather than fail on older servers. Pinned bugs use `KnownDefect`
  plus `@Tag(KnownDefect.TAG)`, not bare `@Disabled`.
- Avoid the traps listed in README "Known traps" (no batch-of-one special-casing, no looping
  single-key calls to emulate batch, path removal via `onEachChild(...).removeMatches()`).

## Gotchas

- `mvn test` without `-DskipTests=false` silently runs zero tests and reports success.
- No server means nearly the whole suite errors out in `ClusterTest.initCluster()`; use the `-Dtest`
  subset of unit-only classes when no server is available.
- `NodeChurnPartitionBehaviorTest` (run via `SuiteClusterChaos`) needs an Aerolab multi-node cluster;
  it self-skips on a single node.
- Some `tend/` tests bind extra local addresses (`127.0.0.2`, `::1`) and skip if they cannot.
- The flatten plugin writes `client/.flattened-pom.xml` (gitignored); don't commit it.
- Examples must be run from inside `examples/` because some load YAML via relative paths.
- `.cursor/plans/` holds planning notes, not code.
