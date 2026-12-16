<!--
Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# ADR 0023: Run drivers in any language behind a driver process protocol and language SDKs

- **Status:** Accepted
- **Date:** 2026-12-02
- **Issue:** [#622](https://github.com/mihkels/open-messaging-benchmark/issues/622), clarified in
  [#651](https://github.com/mihkels/open-messaging-benchmark/issues/651), part of the epic
  [#621](https://github.com/mihkels/open-messaging-benchmark/issues/621)
- **Scope:** `driver-api`, `benchmark-framework` (`worker` and `plugin` packages, `ResultMetadata`),
  every `driver-*` module, external plugins, `worker-rs`, new `worker-protocol`, `sdk/java`,
  `sdk/rust`, `sdk/go` and `conformance`
- **Supersedes:** [ADR 0021](0021-rust-worker-behind-worker-api.md) once the Rust SDK passes the
  conformance kit ([#635](https://github.com/mihkels/open-messaging-benchmark/issues/635)), and the
  bundle format and version gate of [ADR 0004](0004-driver-plugin-bundles.md) once
  [#630](https://github.com/mihkels/open-messaging-benchmark/issues/630) is implemented. Both stay
  in force until then.

## Context

A driver is a Java class in a plugin bundle ([ADR 0004](0004-driver-plugin-bundles.md)). A broker
whose best client is not a Java one can only be measured through its Java client, and a user cannot
measure the client stack they run in production.

[ADR 0021](0021-rust-worker-behind-worker-api.md) added `worker-rs`, a Rust worker that implements
the whole worker HTTP API with its security defaults, with drivers compiled in behind cargo features
and external plugins staying Java-only. It passed its overhead gate and ships a loopback and a Kafka
driver. Its motive was harness overhead. The motive here is client coverage, and repeating that
design per language does not reach it: every language would reimplement auth, the Origin and Host
checks, TLS and HTTP/2, and a driver could only ship by being compiled into that language's worker.
`worker-rs` already shows the cost, with TLS and delivery checks still open in
[#607](https://github.com/mihkels/open-messaging-benchmark/issues/607).

The seam for any language already exists one level lower. Every run goes through a child process:
the coordinator only creates `ProcessWorker` or `DistributedWorkersEnsemble`, and `LocalWorker`
exists only inside the child that `DriverProcess` starts. The supervisor talks to that child over
loopback HTTP with a port file, a token file and a stdin pipe that ends the child on EOF. Three
things tie this seam to the JVM:

- the launch command is `java @java.args` with a classpath composed from the host runtime and the
  bundle (`RuntimeClasspath`, `HostRuntime`), which also ties an external driver to the framework's
  whole runtime dependency list, not just to `driver-api`;
- the driver YAML selects a bundle by `driverClass`;
- compatibility is an exact `DriverApiVersion` match on the Java interface.

## Decision

A driver is an executable that speaks the **driver process protocol**. It is built from a language
SDK plus driver code.

```
coordinator ──worker API──> worker supervisor (Java, this repository)
                               │ runs `command` from the driver bundle
                               ▼ loopback HTTP, driver process protocol
                    driver executable = language SDK + driver code
```

### Supervisor

The worker supervisor stays Java and stays the only network-facing part of a worker. It keeps the
[security defaults](0012-worker-api-secure-by-default.md), TLS, the watchdog and bundle discovery.
There is no worker without a supervisor.

### Driver process protocol

- The protocol is the set of endpoints the child serves today, specified as OpenAPI in
  `docs/reference` with golden JSON fixtures, plus a normative document for what the endpoints
  measure ([#624](https://github.com/mihkels/open-messaging-benchmark/issues/624),
  [#625](https://github.com/mihkels/open-messaging-benchmark/issues/625)). The Java code stops being
  the specification.
- Transport is HTTP/1.1 on loopback with the bearer token from the token file. HTTP/2 and TLS stay
  on the coordinator-to-supervisor leg.
- The launch contract is unchanged in shape: an owner-only work directory with `port` and `token`
  files, the child deletes the token after reading it, binds `127.0.0.1` on a free port, writes the
  port atomically and exits when stdin reaches EOF. The supervisor validates `command[0]` as a
  relative path inside the bundle without path or symlink traversal, spawns it with the working
  directory set to the bundle directory, appends `--port-file <path> --token-file <path>` followed by
  zero or more `--tag key=value` arguments whenever run or driver tags (`run_id`, `workload`,
  `driver`) are present, and passes language-neutral environment variables (`OMB_LOG_DIR`,
  `OMB_LOG_FORMAT`, `OMB_JAVA_HOME`, and `OMB_DRIVER_JVM_OPTS` when set) so Java bundle launchers
  honor JVM options and read-only container logging without host classpath composition. Every
  protocol v1 driver executable must accept repeated `--tag key=value` arguments without failing,
  while acting on them (for example, attaching them to metrics) is optional in v1 (drivers that
  omit metrics simply ignore them).
- The driver configuration is sent as YAML in the request body. A driver that needs a file writes
  it into its work directory. Relative paths inside a configuration resolve against the driver
  process working directory (the bundle directory).
- Errors are JSON `{"kind": ..., "message": ...}` with `kind` one of `invalid_request`,
  `unsupported` (both status 400) and `internal` (status 500). No class names.
- `GET /info` returns `protocolVersion`, `sdk` (language and version), `runtime`, `client` (the
  client library with its version), and `capabilities` (`headers`, `partitionTelemetry`,
  `sharedSubscriptions`). The supervisor queries `GET /info` right after startup (before
  `POST /initialize-driver`) to check `protocolVersion`, and queries it again after
  `POST /initialize-driver` so driver-specific `client` and `capabilities` reflect the initialized
  driver and configuration. The supervisor also exposes `GET /info` additively on the public worker
  API so remote coordinators (`DistributedWorkersEnsemble`) can read capabilities and stack metadata
  before creating topics or consumers.
- `GET /metrics` (Prometheus text exposition) and acting on `--tag` are optional in protocol v1:
  the supervisor attempts `GET /metrics` and tolerates `404` by serving supervisor metrics alone;
  Rust and Go Prometheus metrics are a follow-up.
- Histograms stay HdrHistogram V2 compressed, base64 encoded. `load.gc` becomes optional (nullable)
  so runtimes without GC omit it and `generatorSaturation` checks GC only when present.

### Versioning

`protocolVersion` is one integer, starting at 1. The supervisor accepts a range
`MIN_SUPPORTED..CURRENT` and refuses anything else before the run starts. An additive change (a new
optional field, a new endpoint a driver may not serve) keeps the version. A change an existing
driver cannot ignore bumps it. This replaces `DriverApiVersion` and the exact match that
[#220](https://github.com/mihkels/open-messaging-benchmark/issues/220) set out to soften. Each SDK
has its own semantic version for its programming interface.

### Bundles

`plugin.yaml` gets `descriptorVersion: 2` with `id`, `version`, `protocolVersion`, `command` and
`description`. `command` is an argument list with paths relative to the bundle. `classpath`,
`optionalClasspath`, `javaVersion`, `driverApiVersion`, `drivers`, and `classReferenceProperties` are
dropped; a bundle carries everything it needs to run, and the supervisor composes nothing into it.
`driver-jms` loads admin delegate jars (`delegateForAdminOperationsClassName`) from `driver-jms/ext/`
so every bundle stays self-contained. Native (Rust and Go) driver bundles ship per-OS/architecture
binaries. Discovery does not change; `--driver-location` accepts a descriptor v2 bundle directory
only (bare `.jar` and unpackaged module directory overrides are dropped). The driver YAML selects a
bundle with a required `driver: <bundle id>`.

### SDKs

- An SDK owns everything that shapes a number: the rate limiter and intended send time
  ([ADR 0009](0009-schedule-corrected-latency.md)), the four latency histograms, payload sampling,
  keys, headers, delivery stamps and verification, partition telemetry and counters. Driver code
  only initializes a client, creates topics, sends, receives and closes.
- A driver that does not use an SDK must still pass the conformance kit.
- The Java SDK is today's `driver-api` plus the child side of the worker, moved to `sdk/java`. The
  `BenchmarkDriver` interface stays its programming interface and `driverClass` becomes a field only
  the Java SDK reads.
- Rust and Go SDKs are built together as the first non-Java SDKs, so the specification is checked by
  two independent implementations.
- The Rust SDK is made from `worker-rs`: its send loop, statistics, key distribution and drivers
  move to `sdk/rust` and serve the driver process protocol. Its loopback and Kafka drivers become
  bundles. The standalone worker mode, with its own auth and Host checks, is removed when the Rust
  SDK passes the conformance kit; until then `worker-rs` keeps working as ADR 0021 describes.
- A non-Java driver is added only when its client is official or actively maintained.

### Results

Every result from a supervisor that serves `GET /info` records the runtime, the client library
with its version, and the SDK for both local (`ProcessWorker`) and distributed
(`DistributedWorkersEnsemble`) runs. A result from an older Java supervisor, which answers
`GET /info` with `404` and falls back to `/health`, records only `workerRuntime` (no `workerClient`
or `workerSdk`). ADR 0021 added `workerRuntime` and `workerClient` to `ResultMetadata` for this,
fed from `/health`; they stay, are fed from `/info`, and Java drivers start reporting their client
too. The SDK and its version are added beside them as `workerSdk`, an additive field
([ADR 0011](0011-versioned-result-format.md)).
Reports (`HtmlReport`, `ResultsToCsv`, and the `tool` comparison/diff commands) and run checks treat
results from different client stacks as separate series, never as a regression or an improvement.
Both rules are kept from ADR 0021.

### Conformance

A `conformance` kit takes a bundle directory and checks the protocol (shapes, status codes, launch
and shutdown), the semantics (achieved rate, schedule-corrected latency under an injected stall,
delivery counters with injected duplicates and reordering) and, across SDKs, that each SDK's
loopback driver stays within a set tolerance of the Java SDK's. The cross-SDK layer grows out of
`CrossWorkerContractTest` in `performance-harness`, which compared the Java worker and `worker-rs`.

For cross-SDK loopback comparisons (`ConformanceMain --compare`,
[#634](https://github.com/mihkels/open-messaging-benchmark/issues/634)):

- **Workload matrix:** six loopback scenarios run alternating baseline (Java) and candidate SDK
  repetitions: `steady-loopback`, `injected-stall` (external `SIGSTOP`/`SIGCONT` on the driver
  child process tree), `adjust-publish-rate` (mid-run `POST /adjust-publish-rate`),
  `verify-delivery` (`verifyDelivery: true`), `keys-and-headers` (`KEY_ROUND_ROBIN`, `ZIPFIAN`, and
  message headers), and `multi-topic-partition` (3 topics, 4 partitions per topic).
- **Noise rule:** each scenario runs `repetitions = 3` times (configurable via `--repetitions`) and
  takes the **median** across repetitions per metric so single-run OS scheduling spikes do not flake
  shared runners.
- **Locked tolerances (verified against `sdk/rust` and `sdk/go`):**
  - **Send errors:** `0` for both baseline and candidate.
  - **Per-SDK delivery completeness:** `messagesReceived` within `1%` of `messagesSent *
    subscriptionsPerTopic`, and for `verify-delivery`, exact `verifiedSent == messagesSent - probes`,
    `delivered == verifiedSent * subscriptionsPerTopic`, `duplicated == 0`, and `outOfOrder == 0`.
  - **Achieved publish rate:** within `2%` (`0.02`) of the Java baseline median.
  - **Cross-SDK window counters (`messagesSent`, `messagesReceived`, `verifiedSent`, `delivered`):**
    within `max(15, 0.03 * baselineMedian)` (absorbs ~10–20 ms HTTP drain boundary variance on 1 s
    windows).
  - **Latency percentiles (`p50`, `p99`, `p99.9` of `publishLatency`, `publishScheduleLatency`,
    `endToEndLatency`):** within `max(floorMicros, 0.35 * baselineMedian)` where `floorMicros` is
    `2,000 µs` (`p50`), `8,000 µs` (`p99`), and `12,000 µs` (`p99.9`). The floors absorb sub-ms
    loopback differences and OS sleep timer slack (`~4–6 ms` at `p99` on Tokio/Go timers), while the
    `35%` relative term preserves stall parity (`~250–275 ms` `publishScheduleLatency` under a
    `250 ms` `SIGSTOP`) and rejects artificial delays such as `delayMillis: 20`.

Both `sdk/rust/loopback` and `sdk/go/loopback` pass all 6 scenarios under these tolerances in strict
mode (median of 3 repetitions: achieved rates within `0.3%` of Java, `publishLatency p50 <= 3 µs`,
and `injected-stall` `publishScheduleLatency p99` within `2%` of Java), so `.github/workflows/cross-sdk.yml`
enforces strict mode for both SDKs. New future SDKs may run with `--report-only` until their first
loopback calibration completes.

## Compatibility

- **External Java plugins** break once: they rebuild against `sdk/java`, switch to descriptor
  version 2 and ship a self-contained `lib/`. Afterwards they depend on `protocolVersion` only, which
  is a looser coupling than the host runtime list.
- **Driver YAML files** need `driver:` added. `driverClass` keeps working for Java drivers.
- **Results:** the format changes only by addition. Java numbers must not move, because the hot loop
  is the same code in the same child JVM.
- **Coordinator and supervisor** of different releases keep working as today; `GET /info` is added
  to the public worker API additively, with a graceful `404` fallback when a coordinator talks to an
  older supervisor that does not serve it.
- **`worker-rs` users** switch from pointing `--workers` at a Rust worker to installing a Rust
  driver bundle on a Java-supervised worker. Their Kafka numbers must not move, because the send
  loop and librdkafka stay the same. The planned `worker-rs` image and Helm option
  ([#606](https://github.com/mihkels/open-messaging-benchmark/issues/606)) are replaced by driver
  images, and more Rust drivers
  ([#605](https://github.com/mihkels/open-messaging-benchmark/issues/605)) are written against the
  SDK.

## Alternatives considered

- **A worker per language that implements the whole worker API** (ADR 0021, `worker-rs`). Every
  language would reimplement auth, TLS, the Origin and Host checks and HTTP/2, and the security
  defaults would have to be kept identical in each.
- **Keep `worker-rs` standalone and add the driver process protocol beside it.** Rust workers keep
  running without a JVM, at the price of two ways to attach a driver and two network-facing
  implementations to keep in step.
- **Keep the Java plugin model and add other languages beside it.** No break for Java plugins, but
  two packaging models, two compatibility gates and the host classpath coupling stay.
- **A Java worker that calls a driver sidecar per message.** It puts an IPC hop on every send and
  receive, so the result measures the hop.
- **In-process native drivers through the foreign function interface.** Fast, but limited to
  languages with a C ABI, and a native crash takes the worker with it.
- **Wrap each client's own performance tool and parse its output.** No shared rate control,
  schedule-corrected latency or delivery verification.
- **gRPC for the protocol.** A schema for free, but a second transport next to the worker API and a
  larger dependency in every SDK for a handful of calls per run.

## Consequences

- A broker can be measured with the client of any language, and the same broker can have a number
  per client stack.
- Three hot loops must stay equivalent. The conformance kit is the only guard.
- A JVM stays on every worker for the supervisor, also for Rust and Go drivers. It is off the hot
  path, so the per-worker ceiling that decided ADR 0021's gate is kept, but its smaller image and
  JVM-free worker are given up.
- The Rust gates of `worker-rs` (rustfmt, clippy, cargo-deny, cargo-audit) carry over to `sdk/rust`,
  and Go gets equivalent ones in the spirit of [ADR 0007](0007-static-analysis-gates.md). The Java
  build needs neither toolchain.
- A full rewrite of the coordinator or supervisor in another language is not part of this decision.
- **Enforced by:** descriptor validation in `PluginDescriptor`, the `protocolVersion` check at
  startup, the fixtures test for the protocol records, the conformance kit in CI and the
  `ResultMetadata` tests. None exist yet; the epic
  [#621](https://github.com/mihkels/open-messaging-benchmark/issues/621) lists the issues that add
  them.

