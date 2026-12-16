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

# Rust worker

`worker-rs` is an optional benchmark worker written in Rust
([ADR 0021](../development/adr/0021-rust-worker-behind-worker-api.md)). It speaks the same worker
HTTP API as the Java `benchmark-worker`, so the Java coordinator drives it with `--workers` and no
other change. Java workers, Java drivers and external plugins are unaffected.

This version is a preview. It has the loopback driver, for measuring the load generator itself, and a
Kafka driver behind the `kafka` cargo feature. More broker drivers
([#605](https://github.com/mihkels/open-messaging-benchmark/issues/605)) and a Docker image with a Helm
option ([#606](https://github.com/mihkels/open-messaging-benchmark/issues/606)) come later.

## Results name their client stack

A Rust worker runs a different load generator, and its broker drivers use different client libraries
than the Java drivers. Every result records the worker implementations in `metadata.workerRuntime`
(`java`, `rust`, or `java,rust` for a mixed run), the SDK in `metadata.workerSdk` (such as
`java 0.6.0`), and the client libraries that the workers report in `metadata.workerClient`, such as
`librdkafka 2.16.0`; see the [results schema](../reference/results-schema.md). Workers report the
stack on `/info`. The coordinator falls back to `/health` for workers without `/info`, which report
no SDK: this includes the current Rust worker, so its results omit `workerSdk`.

Compare results only within one runtime and one client. The Kafka driver of worker-rs uses
librdkafka, a different client from the Java Kafka client of `driver-kafka`, with its own batching,
threading and defaults. A Rust Kafka number and a Java Kafka number for the same broker describe two
client stacks: the difference is not a regression or an improvement of either.

## Build and run

`worker-rs` needs the Rust toolchain that `worker-rs/rust-toolchain.toml` pins; `rustup` installs it on
first use. The Java build does not need Rust.

Build from inside `worker-rs`, because `rustup` picks the toolchain from the current directory. The
subshell keeps your shell at the repository root:

```bash
(cd worker-rs && cargo build --release)
```

Broker drivers are compiled in with cargo features; there is no dynamic plugin loading, and external
plugins stay Java only. Build with the Kafka driver:

```bash
(cd worker-rs && cargo build --release --features kafka)
```

The `kafka` feature builds librdkafka from source and links it statically, so the binary needs no
librdkafka on the host and `/health` reports the exact client version it was built with. The build
needs a C compiler, `make` and `perl`, which most development machines and the GitHub runners have;
`cmake` is not needed. librdkafka is BSD-2-Clause licensed.

The worker takes the options of the Java worker, with the same secure defaults
([ADR 0012](../development/adr/0012-worker-api-secure-by-default.md)): every request except
`/health` needs the bearer token from `--token-file` or `OMB_WORKER_TOKEN`, and without a token it
refuses to listen on a non-loopback address unless `--insecure-no-auth` is set.

```bash
OMB_WORKER_TOKEN=change-me worker-rs/target/release/worker-rs --bind 0.0.0.0 --port 8080
```

`--port 0` picks a free port; the worker prints `worker-rs listening on <address>` once it accepts
connections. It serves HTTP/1.1 and h2c on one port, as the coordinator expects.

## Loopback driver

The built-in driver is the equivalent of the Java SDK's `LoopbackBenchmarkDriver`.
`driverClass: io.github.mihkels.omb.loopback.LoopbackBenchmarkDriver`, the former
`io.github.mihkels.omb.performance.SyntheticDriver`, or `driverClass: synthetic` selects it, so one
driver file runs against both workers:

```yaml
name: synthetic
driverClass: io.github.mihkels.omb.loopback.LoopbackBenchmarkDriver
mode: sync
# For consumer-only workers of a distributed run: an independent receive stream at this rate
receiveRate: 0
```

`mode` is `sync` (deliver on the sending thread) or `send-only`; `async` is not supported. A send
reaches every subscription of its topic once, round-robin across the subscription's consumers.
The loopback driver ignores message keys, so it neither checks nor generates them.

Each producer sends on its own thread at the worker's rate divided by the number of producers, with
the same schedule-corrected publish delay as the Java worker
([ADR 0009](../development/adr/0009-schedule-corrected-latency.md)).

## Kafka driver

With the `kafka` feature, either `driverClass: io.github.mihkels.omb.driver.kafka.KafkaBenchmarkDriver`
or `driverClass: kafka` selects the Kafka driver, so the driver files of `driver-kafka` run against
both workers. It reads the same keys as the Java driver:

|         Key         |                                        Use                                        |
|---------------------|-----------------------------------------------------------------------------------|
| `commonConfig`      | Properties for every client, such as `bootstrap.servers`                          |
| `producerConfig`    | Producer properties, added to `commonConfig`                                      |
| `consumerConfig`    | Consumer properties, added to `commonConfig`; `group.id` is the subscription name |
| `topicConfig`       | Topic properties for topic creation, such as `min.insync.replicas`                |
| `replicationFactor` | Replication factor of created topics; 0 or less takes the broker default          |

The properties go to librdkafka as they are. Most Java client properties have the same name in
librdkafka (`acks`, `linger.ms`, `batch.size`, `compression.type`, `enable.idempotence`,
`max.partition.fetch.bytes`, `auto.offset.reset`). As with Java `Properties`, a later section wins:
`producerConfig` and `consumerConfig` override `commonConfig`, also when one of them uses a librdkafka
alias of the same property, such as `linger.ms` for `queue.buffering.max.ms`. A trailing backslash
continues a line.

The worker answers `initialize-driver` with HTTP 400 naming a property that librdkafka does not know,
such as the Java-only `default.api.timeout.ms` of `drivers/java/kafka/configuration/kafka-throughput.yaml` (remove it from a
copy of the file for worker-rs), or whose value librdkafka refuses. The error never contains the
value. A combination librdkafka only rejects when it creates a client, such as `enable.idempotence=true`
with `retries=0`, is refused the same way. `transactional.id` is refused too, because the driver does not run transactions;
`enable.idempotence` works without it.

The driver creates one librdkafka producer per benchmark producer and one consumer, on its own
thread, per benchmark consumer, as the Java driver does. It honours `keyDistributor` (`NO_KEY`,
`KEY_ROUND_ROBIN`, `RANDOM_NANO` and `ZIPFIAN`). Publish latency runs from the send to librdkafka's
delivery report; end-to-end latency uses the message timestamp. When librdkafka's queue is full, the
send waits and the wait counts towards the publish latency, as a blocking Java send does. A payload
larger than the whole queue (`queue.buffering.max.kbytes`) is refused when the load starts. On stop,
producers get up to 5 seconds to deliver what they queued.

A new consumer group that starts at the end (`auto.offset.reset=latest`, librdkafka's default) has its
start positions fixed before `create-consumers` returns, so the readiness probes reach it. If they
cannot be fixed, the consumer retries and `create-consumers` fails after 60 seconds instead of
returning early; a failed call stops the consumers it started. A pause
pauses the assigned partitions and keeps polling, so consumers stay in their group. With
`enable.auto.commit=false` the consumer commits every 100 ms, and with `enable.auto.offset.store=false`
it stores each counted message's offset itself.

The librdkafka build has no TLS: `security.protocol=ssl` and `sasl_ssl` are refused. SASL over
`sasl_plaintext` with the PLAIN mechanism is accepted and sends the credentials unencrypted, so use it
only on a trusted network. TLS support is tracked in
[#607](https://github.com/mihkels/open-messaging-benchmark/issues/607).

## Not supported yet

The coordinator gets an HTTP 400 that names the option for workloads that use `verifyDelivery`,
`headers` or `partitionTelemetry`, with either driver. The worker has no `/metrics` endpoint and no TLS
(`--tls-cert`), and it does not report CPU load, so the `generatorSaturation` check does not fire
for Rust workers. [#607](https://github.com/mihkels/open-messaging-benchmark/issues/607) tracks these gaps.

## Cross-worker contract test

`CrossWorkerContractTest` in `performance-harness` runs the same loopback workload (50,000 msg/s,
2 producers, 2 subscriptions of 2 consumers, 1 KB payloads) against an in-process Java worker and
`worker-rs`, through the coordinator's own worker client. It passes when, for each worker:

- the achieved rate is within 2% of the target, and within 2% of the target of the other worker's;
- every sent message is received once per subscription, within 1%;
- the latency histograms count every measured send and receive, within 1%;
- the publish delay and publish latency medians are below 1 ms.

It runs only when `omb.workerRs` names the binary, in the `Rust worker` CI workflow:

```bash
package/build-dist.sh --sdk-only
mvn -f framework -Pperformance -pl performance-harness -am install \
  -Dtest=CrossWorkerContractTest \
  -Dsurefire.failIfNoSpecifiedTests=false -Domb.workerRs="$PWD/worker-rs/target/release/worker-rs"
```

## Compose case

The `kafka-rs` stack of the [Compose suite](https://github.com/mihkels/open-messaging-benchmark/tree/main/e2e-tests/compose)
runs the Java coordinator against two worker-rs workers built with `--features kafka` and a Kafka
broker. It builds a local image from the checkout, which it never pushes:

```bash
e2e-tests/compose/run-e2e.sh --stacks kafka-rs
```

## Checks

The `Rust worker` workflow runs `cargo fmt --check`, `cargo clippy -D warnings` and the unit tests,
each with and without `--features kafka`, `cargo-deny` (advisories, licenses, bans and sources for
all features, configured in `worker-rs/deny.toml`) and `cargo-audit`, then the contract test. The
Kafka unit tests run against librdkafka's built-in mock cluster, so they need no broker. It runs only when `worker-rs`, the Java worker package or
`performance-harness` change.
