# Writing a seed candidate provider or address translator

This guide is for writing a custom `SeedCandidateProvider` or `AddressTranslator`, both in
`com.aerospike.client.sdk.discovery`.

A provider returns the seed hosts the client tries when it initializes the cluster and when it
re-seeds because no node is active. A translator rewrites each address a server advertises into
the address the client connects to.

Discovery is configured with system settings, in code through `ClusterDefinition.withSystemSettings()`
or in the `system` section of the YAML configuration file. Settings named below as
`discovery.<name>` are set in code with
`withSystemSettings(builder -> builder.discovery(ops -> ops.<name>(...)))`, and in YAML under
`system: <DEFAULT or cluster name>: discovery:` with the snake_case key (`provider`, `options`,
`execution_mode`, `merge_policy`, `refresh_interval`, `refresh_timeout`, `tend_refresh_deadline`,
and the `dns:` and `aws:` sections). Enum values are accepted in either case, for example
`execution_mode: tend` or `TEND`, `merge_policy: discovery_only` and `dns: record_type: a` or `A`.
A provider factory is registered in code only; the YAML file can then select it by name and pass it
`options`:

```yaml
system:
  DEFAULT:
    discovery:
      provider: host-list
      execution_mode: tend
      merge_policy: merge
      options:
        hosts:
          - 192.0.2.1:3000
```

A provider that needs periodic refresh runs in one of two execution modes,
`discovery.executionMode`:

| Mode | Where refreshes run | Bound on a refresh |
| --- | --- | --- |
| `THREAD` (default) | The client starts one daemon thread per cluster, named `discovery`, that makes every refresh, the first one included, and publishes the seed list. The tend thread only reads the published list and never calls the provider. | `discovery.refreshTimeout` (default 10 s), measured, not enforced. |
| `TEND` | No thread is started. The first refresh runs on the thread that calls `ClusterDefinition.connect()`, later ones on the cluster tend thread. | `discovery.tendRefreshDeadline` (default 100 ms), measured, not enforced. The provider must return true from `supportsDeadline()`. |

A provider that does not need periodic refresh is called once, on the thread that calls
`connect()`, and no thread is started in either mode. A provider or translator must not start a
thread of its own.

`aws-tags` runs in `THREAD` mode only: a cold EC2 call takes several hundred milliseconds, more than
a tend can give. `dns` runs in either mode; `static` is called once. A custom provider whose I/O does
not fit a tend deadline must run in `THREAD` mode.

## Thread context

`SeedCandidateProvider`:

| Method | Thread | When | What it may do |
| --- | --- | --- | --- |
| `refreshSeedCandidates(ctx)` | `THREAD` mode with periodic refresh: the `discovery` thread | At construction, with `ctx.tendIteration` 0, before the cluster is seeded; `connect()` waits for it at most `discovery.refreshTimeout`. Then every `discovery.refreshInterval`, and on an urgent refresh when no node is active | Return the seed hosts within `discovery.refreshTimeout`. The call may block, for example on a cloud API. |
| `refreshSeedCandidates(ctx)` | Otherwise: the application thread that calls `connect()` | Once, at construction, with `ctx.tendIteration` 0, before the cluster is seeded | Return the seed hosts. No deadline is measured here, but `connect()` waits for the call, so bound any I/O. |
| `refreshSeedCandidates(ctx)` | `TEND` mode with periodic refresh: the tend thread | Every `discovery.refreshInterval / tendInterval` tend iterations (integer division), until the provider is disabled | Return the seed hosts within `discovery.tendRefreshDeadline`: in-memory work, or I/O bounded by that deadline. |
| `needsPeriodicRefresh()` | The application thread that calls `connect()` | Once | Return a constant. |
| `supportsDeadline()` | The application thread that calls `connect()` | At most once, only when `needsPeriodicRefresh()` returned true. Optional: the default returns false | Return a constant. |
| `close()` | The `discovery` thread as it exits, when one runs; otherwise the tend thread as it exits, or the thread that calls `Cluster.close()` when no tend thread runs (`forceSingleNode`) | Once per cluster, after `Cluster.close()` and after the last refresh has returned. When a `discovery` thread runs, `Cluster.close()` waits at most `discovery.refreshTimeout` for it to exit; otherwise it does not wait for `close()` | Release resources. An exception is logged at warning level and not thrown. A provider shared by several clusters is closed by each of them. |

`AddressTranslator`:

| Method | Thread | When | What it may do |
| --- | --- | --- | --- |
| `translate(advertised)` | The application thread that calls `connect()`, while it seeds the cluster; the tend thread afterwards | For each advertised address the client reads: when it validates a seed, and when it reads a node's peers list after the list changed | In-memory lookup only. No I/O of any kind, including DNS resolution. Must not throw or return null, see [Writing a translator](#writing-a-translator). |
| `onClusterViewChanged(viewChange)` | The tend thread | When a peers refresh adds or removes a node or changes the address a node advertises; never for the view established at construction. Called only when the translator overrides it | In-memory only, for example dropping cached state. An exception is logged at warning level and does not stop the tend. |
| `close()` | The tend thread as it exits; the thread that calls `Cluster.close()` when no tend thread runs (`forceSingleNode`); the thread that calls `connect()` when construction fails | Once per cluster, after the tend has stopped and every other call to the translator has returned. Optional: the default does nothing. `Cluster.close()` does not wait for it | Release resources. An exception is logged at warning level and not thrown, and the rest of the shutdown continues. A translator shared by several clusters is closed by each of them. |

A provider factory registered with `discovery.addProviderFactory(name, factory)` receives the
`discovery.options` map (YAML `options:`, passed as written: strings, numbers, booleans, lists and
maps) and is called on the thread that calls `connect()`, and again on the thread that applies a system settings update that
changes the discovery settings. A translator is an instance passed to
`ClusterDefinition.addressTranslator()`: build its lookup tables before passing it, so that
`translate()` only reads them.

`SeedCandidateContext` carries `clusterName` (`ClusterDefinition.clusterName()`, may be null),
`configuredSeeds` (the hosts passed to the `ClusterDefinition`, unmodifiable) and `tendIteration`
(0 at construction, then the tend count; informational only).

### Periodic refresh in thread mode

A provider whose seeds can change returns true from `needsPeriodicRefresh()`. In `THREAD` mode,
the default, the `discovery` thread refreshes it every `discovery.refreshInterval` (default 30 s).
`connect()` fails when:

| Case | Error |
| --- | --- |
| `discovery.refreshInterval` is less than the tend interval | `Discovery refresh interval ... must be greater or equal to the tend interval ...` |
| `discovery.refreshTimeout` is 0 or less | `Invalid discovery refresh timeout: ...` |
| The `dns` or `aws-tags` provider timeout exceeds `discovery.refreshTimeout` | `DNS seed provider timeout 12000 must be less or equal to the discovery refresh timeout 10000` |

The refresh timeout is measured, not enforced: the client never interrupts a call. A call that
returns later than `discovery.refreshTimeout` logs the warning
`Seed candidate refresh took 10400ms, exceeding refresh timeout 10000ms. Overruns: 1` and its
result is still applied when the call succeeds. There is no limit on the number of overruns. A
call that throws is logged as `Seed candidate refresh failed: <message>` and the previous seed
list is kept.

`connect()` waits for the first refresh at most `discovery.refreshTimeout`. When it has not
returned by then, the cluster continues with the seeds the merge policy leaves, or `connect()` fails
with `SEED_DISCOVERY_FAILED` (-27) when none are left; a first refresh that returns later is
applied for later re-seeds.

When a tend finds no active node, it re-seeds from the seed list it already has and asks the
`discovery` thread for an urgent refresh, without waiting for it. The request wakes the thread when
it is waiting for the next interval. It is honored at most once per `discovery.refreshInterval`, and
does nothing when a refresh is already running. A refresh that the request starts is used by later
re-seeds, never by the tend that asked for it.

### Periodic refresh in tend mode

In `TEND` mode, a provider that needs periodic refresh must also return true from
`supportsDeadline()` and bound all of its I/O to `discovery.tendRefreshDeadline` (default 100 ms),
because every refresh after construction runs on the tend thread. `connect()` fails when:

| Case | Error |
| --- | --- |
| `needsPeriodicRefresh()` is true and `supportsDeadline()` is false | `A seed candidate provider that needs periodic refresh must support a deadline in discovery execution mode tend` |
| `discovery.refreshInterval` is less than the tend interval | `Discovery refresh interval ... must be greater or equal to the tend interval ...` |
| `discovery.tendRefreshDeadline` is 0 or less, or greater than half the tend interval | `Invalid discovery tend refresh deadline: ...` |

These checks apply only to a provider that needs periodic refresh. A provider that returns false
from `needsPeriodicRefresh()` is called once, at construction, and never on the tend thread. In
`TEND` mode no urgent refresh is made when no node is active.

The deadline is measured, not preempted: the client times the call after it returns and never
interrupts it, so an overrunning call blocks the tend for its full duration.

| Case | Behaviour |
| --- | --- |
| The call returns within the deadline | Its result is merged into the seed list, see [Merge policy](#merge-policy). The overrun count is reset to 0. |
| The call takes longer than the deadline (an overrun) | A call that returns successfully is still merged into the seed list. The warning `Seed candidate refresh took 140ms, exceeding tend deadline 100ms. Consecutive overruns: 1` is logged and the overrun is counted. |
| Three consecutive overruns | The provider is disabled for that cluster instance: it is not called from the tend again. The seed list is not changed: the list published by the last applied refresh, the late third one included, is kept for the life of the cluster, and `Seed candidate provider exceeded tend deadline 3 consecutive times. Provider disabled for this client and the last published seed list kept` is logged at error level. A new cluster instance starts with no overruns. |

### Failures and invalid hosts

A refresh that throws:

| When | Behaviour |
| --- | --- |
| At construction | The warning `Seed candidate provider <name> failed: <message>` is logged, the call counts as an empty result and the cluster continues with the seeds the merge policy leaves. When none are left, `connect()` fails with `SEED_DISCOVERY_FAILED` (-27). `<name>` is `static`, `dns`, `aws-tags` or the provider's class name. |
| After construction | The warning `Seed candidate refresh failed: <message>` is logged and the previous seed list is kept. In `TEND` mode, a call that throws after the deadline also counts as an overrun; one that throws within it resets the count. |

A first refresh that returns no hosts without throwing is not a discovery failure: the cluster
continues with the seeds the merge policy leaves, which may be none.

Returned hosts are used as seeds, so they must carry the TLS name when TLS is enabled. A null TLS
name is set to the TLS name configured with `ClusterDefinition.withTlsConfig(tls -> tls.tlsName(...))`,
as for the seeds passed to the `ClusterDefinition`.

A returned host that is null, has a null or empty name or has a port outside 1 to 65535 fails the
whole refresh, the same way as a refresh that throws: nothing from that call is used, and at
construction it counts as an empty result. The message names the provider, the zero-based index of
the host in the returned list and the host, for example
`Seed candidate provider <name> returned invalid host at index 2: host 10.0.0.1 0 has port 0 outside 1-65535`.
A host whose name and port are identical to a seed passed to the `ClusterDefinition` is accepted
without these checks. This applies to the built-in providers too.

## Built-in providers

| Provider | Periodic refresh | Deadline |
| --- | --- | --- |
| `static` (`StaticSeedCandidateProvider`) | No. `needsPeriodicRefresh()` returns false and the provider does no I/O; it is called once, at construction. | None applies. |
| `dns` (`DnsSeedCandidateProvider`) | Yes, in either mode. `needsPeriodicRefresh()` and `supportsDeadline()` return true, and all I/O of one refresh is bounded by its `timeout` (`discovery.dns.timeout`, default 2000 ms in `THREAD` mode and 80 ms in `TEND` mode; 0 or unset selects the default of the mode). | `timeout` must not exceed `discovery.refreshTimeout` in `THREAD` mode or `discovery.tendRefreshDeadline` in `TEND` mode. This is checked by `connect()`, which fails otherwise: `DNS seed provider timeout 150 must be less or equal to the discovery tend refresh deadline 100`. |
| `aws-tags` (`AwsEc2TagSeedCandidateProvider`) | Yes, in `THREAD` mode only. `needsPeriodicRefresh()` returns true and `supportsDeadline()` returns false, so `connect()` fails in `TEND` mode. All I/O of one refresh, the first at `connect()` included, is bounded by its `timeout` (`discovery.aws.timeout`, default 5 s). | `timeout` must not exceed `discovery.refreshTimeout`. This is checked by `connect()`, which fails otherwise: `AWS EC2 seed provider timeout 12000 must be less or equal to the discovery refresh timeout 10000`. |

The built-in providers are selected in code with `discovery.provider(StaticDiscoveryConfig.DNS)` or
`discovery.provider(StaticDiscoveryConfig.AWS_TAGS)`, or in YAML with `provider: dns` or
`provider: aws-tags`, and configured with `discovery.dns(...)` or `discovery.aws(...)` (YAML `dns:`
or `aws:`). When no provider is configured (the default, an empty provider name) or the provider is
`static`, the client uses `StaticSeedCandidateProvider` over the hosts passed to the
`ClusterDefinition`. Any other name must be registered with `discovery.addProviderFactory()`;
otherwise `connect()` fails with
`Invalid discovery provider 'consul': valid values: static, dns, aws-tags`, followed by the
registered names.

## Writing a translator

`translate(Endpoint advertised)` returns the host to connect to for an advertised endpoint:

- Return `Optional.of(host)` for a hit, even when the host equals the advertised one.
- Return `Optional.empty()` for a miss and let the client apply the on-miss mode,
  `translation.onMiss` (set with `withSystemSettings(builder -> builder.translation(ops -> ops.onMiss(...)))`,
  YAML `translation: on_miss:`): `PASS_THROUGH` (default) connects to the advertised endpoint
  unchanged; `STRICT` does not connect, fails the endpoint with `AerospikeException.TranslationMiss`
  (`TRANSLATION_MISS`, -25) and, for a peer, logs a warning and retries it on the next tend. Do not
  implement either behaviour in the translator.
- Never return null or throw. A null result fails with
  `Address translator <name> returned null for <endpoint>`, and an exception propagates. Either one
  fails the whole refresh of the node being read: the failure is logged at warning level as
  `Node <node> refresh failed: <cause>`, the node's tend connection is closed, and the refresh is
  retried on the next tend. While a seed is validated, the error fails that seed.
- Return a port from 1 to 65535. A returned host with a port outside that range is a miss, and the
  on-miss mode applies.

`translate()` and `onClusterViewChanged()` run on the tend thread (`translate()` also on the
thread that calls `connect()` while the cluster is seeded) and must work in memory only, with no
I/O of any kind, including DNS resolution. A translator may return a host name: the client resolves
it when it connects. Aim for a p99 under 1 ms per `translate()` call.

`Endpoint` fields:

| Field | Meaning |
| --- | --- |
| `nodeName` | Name of the node that advertised the address. |
| `tlsName` | TLS name of the node. May be null. |
| `host`, `port` | The advertised host name or IP address, and port. |
| `sourceList` | `ALTERNATE` when `ClusterDefinition.usingServicesAlternate()` is set: the address comes from the alternate lists (`peers-clear-alt`, `peers-tls-alt`, `service-clear-alt`, `service-tls-alt`), set by the server's `alternate-access-address` and `alternate-access-port`. `STANDARD` otherwise: the standard lists (`peers-clear-std`, `peers-tls-std`, `service-clear-std`, `service-tls-std`). |

Key the translator's table on the list in use: a table written against the standard list misses
on every address when the client reads the alternate list.

The client rejects two peers translated to the same `host:port`, within one peers reply or
against a live node with a different name, with `AerospikeException.TranslationCollision`
(`TRANSLATION_COLLISION`, -26): the collision is logged at warning level, no node is created for
the colliding peers and an existing live node is kept. A translator does not check for
collisions.

The built-in translators are `StaticMapAddressTranslator` (host to host, used by default over
`ClusterDefinition.ipMap()`), `PortMapAddressTranslator` (`host:port` or node name to `host:port`)
and `PassThroughAddressTranslator.INSTANCE` (every advertised address unchanged).

A built-in translator can also be selected in the translation settings, in code with
`withSystemSettings(builder -> builder.translation(ops -> ops.provider(...)))` or in YAML under
`system: <DEFAULT or cluster name>: translation:`, for example for servers that advertise a
client-reachable alternate address per node:

```yaml
system:
  DEFAULT:
    translation:
      provider: pass-through
      use_services_alternate: true
```

| Key | Effect |
| --- | --- |
| `provider` | `static-map` (with `static_map`), `port-map` (with `port_map`) or `pass-through`. Any other name fails `connect()` with `Invalid translation provider 'nat': valid values: static-map, port-map, pass-through`. A map that does not belong to the provider is ignored and logged at warning level. |
| `static_map` | Without a provider, replaces `ClusterDefinition.ipMap()`; when a translator was set with `addressTranslator()`, selects `static-map` instead. |
| `port_map` | Without a provider, selects `port-map`. Setting both maps without a provider fails `connect()`. |
| `use_services_alternate` | When set, overrides `ClusterDefinition.usingServicesAlternate()`, so it can turn the alternate services on or off. |
| `on_miss` | See [Writing a translator](#writing-a-translator). |

A translator selected in the translation settings replaces the one set with
`ClusterDefinition.addressTranslator()`, as system settings take priority over code. The
translator and `use_services_alternate` are chosen when the cluster is created; a later system
settings update does not change them.

## TLS

`translate()` never changes the TLS name. The client always uses the advertised endpoint's TLS
name, whatever TLS name the returned host carries; on a `PASS_THROUGH` miss it uses the advertised
endpoint unchanged. The certificate the server presents through the translated address is
therefore matched against the node's advertised TLS name, not against the host the translator
returned.

The certificate is matched against the TLS name as follows:

- A TLS name that is an IPv4 or IPv6 literal matches only an `iPAddress` subject alternative name
  holding the same address.
- Any other TLS name matches only a `dNSName` subject alternative name, compared
  case-insensitively (ASCII).
- The only wildcard is one left-most label of exactly `*`, matching one non-empty label:
  `*.example.com` matches `a.example.com`, but not `example.com` or `a.b.example.com`.
- The subject CN is not an identifier.

Deprecated fallback: when those rules find no match, the certificate is still accepted if the TLS
name exactly equals (case-sensitive) a subject CN or a `dNSName`, for example a CN-only
certificate or an IP address present only as a `dNSName`. A warning is logged once per TLS name:

```
TLS name 'node1' matched the server certificate only by the legacy rule (subject CN or IP address as dNSName). This is not RFC 9525 conformant and will be rejected in the next major release.
```

## Merge policy

`discovery.mergePolicy` (YAML `merge_policy`) combines the static seeds (the hosts passed to the
`ClusterDefinition`) and the discovered seeds (the hosts the provider returns) into the seed list.
Duplicate hosts (same name and port) are removed, keeping the first occurrence. The policy orders
seed attempts only; it does not change node identity.

| Policy | At initialization | On a periodic refresh | On re-seed with zero active nodes | Use when |
| --- | --- | --- | --- | --- |
| `MERGE` (`merge`, default) | Static seeds, then discovered seeds. | The list becomes the static seeds, then the discovered seeds. An empty result leaves only the static seeds. | Tries the static seeds, then the discovered seeds of the last refresh that was applied, or of initialization before the first one. | Moving an existing deployment to discovery: the static seeds stay a known-good endpoint while discovery catches up. |
| `REPLACE` (`replace`) | Static seeds, then discovered seeds, as `MERGE`. An empty result leaves only the static seeds. | The discovered seeds replace the list, and the static seeds are no longer tried. An empty result empties the list. | Tries the discovered seeds of the last refresh that was applied, none when it returned none; before the first one, the list from initialization. | A new cloud deployment where the static seeds only bootstrap the client, for example a seed name that is retired once discovery works. |
| `DISCOVERY_ONLY` (`discovery_only`) | Discovered seeds only; the static seeds when discovery returns none. | The list becomes the discovered seeds; the static seeds when the result is empty. | Tries the seeds of the last refresh that was applied: discovered seeds, or the static seeds when that refresh returned none. | The static seeds are an emergency fallback only, for example a fixed address of a standby site that should be tried only when discovery comes back empty. |

For every policy:

- The seed list is rebuilt only when the provider is called. A re-seed does not call the provider:
  it tries the current seed list in order.
- A refresh that throws or returns an invalid host keeps the previous list. A refresh that returns
  after the tend deadline in `TEND` mode is still applied. A refresh that returns an empty list is
  applied like any other result, so the list can become empty: under `REPLACE`, or under `MERGE`
  and `DISCOVERY_ONLY` when no static seeds were passed to the `ClusterDefinition`.
- A provider that throws at initialization counts as an empty result. When the merged list is
  then empty, `connect()` fails with `SEED_DISCOVERY_FAILED` (-27).
- After construction, the client appends the addresses of the nodes it found to the seed list.
  They are tried on re-seed until a refresh is applied, which replaces the whole list.
- When the provider is disabled after three consecutive overruns, the seed list published by the
  last applied refresh is kept for the life of the cluster; no earlier list is restored.
- Without a configured provider, every policy yields the static seeds.

## DNS lookups

The client resolves seed, peer and node hostnames with the platform resolver
(`InetAddress.getAllByName`), so `/etc/hosts` and the `resolv.conf` search list apply. The client
does not bound a lookup: it starts no thread for one and has no timeout of its own, so a slow
resolver holds up the tend, or `connect()` while it seeds, for as long as the platform waits.

Bound lookups in the resolver configuration:

- On a host, set `options timeout:` (seconds per attempt) and `attempts:` in `/etc/resolv.conf`,
  for example `options timeout:1 attempts:2`.
- On Kubernetes, set the same options in the pod's `dnsConfig.options`:

```
dnsConfig:
  options:
    - name: timeout
      value: "1"
    - name: attempts
      value: "2"
```

The JVM caches successful lookups for `networkaddress.cache.ttl` seconds (a security property), so
a cached hostname is not looked up again until the entry expires, and a change of address is seen
only after that.

## Deployment limits

The following applies to AWS only and comes from the load balancer, not from the client: neither
translator limits the number of nodes.

A Network Load Balancer has at most 50 listeners, a quota AWS does not raise, and each listener
serves a single port. A layout that gives every node its own port on one endpoint therefore
reaches at most 50 nodes per endpoint, whether clients reach the load balancer directly or through
an AWS PrivateLink endpoint service. This applies to:

- `PassThroughAddressTranslator` with `alternate-access-port`, where every node advertises the
  endpoint's name and its own port;
- `PortMapAddressTranslator`, where every node maps to the endpoint's name and its own port.

Above 50 nodes, spread the nodes over several endpoint services, each with its own load balancer
and endpoint name, or use VPC Lattice resource endpoints.

An AWS Network Load Balancer also drops a connection after 350 seconds idle. The reserve
connections kept by `minimumConnectionsPerNode` are never trimmed for being idle, so set
`connections.maximumSocketIdleTimeOnCheckout` a few seconds under that timeout, for example 340 s,
so that a command never uses a connection the load balancer already dropped.

## Examples

A minimal provider and translator.

The provider returns a host list that the application updates through `setHosts()`, for example
from a service registry callback it already runs. `refreshSeedCandidates()` only reads a field, so
the provider returns true from both `needsPeriodicRefresh()` and `supportsDeadline()`, runs in
either execution mode, does no I/O and starts no thread. Its factory receives the options map set
with `discovery.options(...)`:

```java
static final class HostListSeedProvider implements SeedCandidateProvider {
	private volatile List<Host> hosts;

	HostListSeedProvider(Map<String,Object> options) {
		List<Host> list = new ArrayList<>();

		for (Object host : (List<?>)options.get("hosts")) {
			list.addAll(Host.parseServiceHosts((String)host));
		}
		this.hosts = List.copyOf(list);
	}

	void setHosts(List<Host> hosts) {
		this.hosts = List.copyOf(hosts);
	}

	@Override
	public List<Host> refreshSeedCandidates(SeedCandidateContext ctx) {
		return hosts;
	}

	@Override
	public boolean needsPeriodicRefresh() {
		return true;
	}

	@Override
	public boolean supportsDeadline() {
		return true;
	}
}
```

The translator maps an advertised `host:port` to the `host:port` to connect to. The table is
built once by the constructor, and `translate()` is a map lookup. `Optional.ofNullable` returns
`Optional.empty()` for an endpoint that is not in the table, so the on-miss mode applies:

```java
static final class NatTableTranslator implements AddressTranslator {
	private final Map<String,Host> table = new HashMap<>();

	NatTableTranslator(Map<String,String> map) {
		for (Map.Entry<String,String> entry : map.entrySet()) {
			table.put(entry.getKey(), Host.parseServiceHosts(entry.getValue()).get(0));
		}
	}

	@Override
	public Optional<Host> translate(Endpoint advertised) {
		return Optional.ofNullable(table.get(advertised.host + ':' + advertised.port));
	}
}
```

Register the provider factory by name and select it, pass the translator, and connect:

```java
Cluster cluster = new ClusterDefinition()
	.addressTranslator(new NatTableTranslator(Map.of(
		"192.0.2.1:3000", "lb.example.com:30001",
		"192.0.2.2:3000", "lb.example.com:30002")))
	.withSystemSettings(builder -> builder
		.discovery(ops -> ops
			.provider("host-list")
			.addProviderFactory("host-list", HostListSeedProvider::new)
			.options(Map.of("hosts", List.of("192.0.2.1:3000", "192.0.2.2:3000")))
			.mergePolicy(SeedMergePolicy.MERGE))
		.translation(ops -> ops.onMiss(TranslationMissMode.STRICT)))
	.connect();
```

With `TranslationMissMode.STRICT`, a node whose advertised address is not in the table is not
connected.
