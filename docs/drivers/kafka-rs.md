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

# Apache Kafka (Rust, `librdkafka`)

The `kafka-rs` driver benchmarks Apache Kafka, or a broker speaking the Kafka protocol, using the
Rust `rdkafka` crate (`0.40`, statically linking `librdkafka`, `zlib`, and `zstd`) on top of the
Rust driver SDK (`omb-sdk`). It uses the same YAML schema and `test-topic-*` naming as the Java
[Apache Kafka](kafka.md) driver, while running as a native child process under the standard worker
supervisor.

> **Different client stack:** `librdkafka` is an independent C/C++ implementation, not the Java
> `kafka-clients` library used by the [`kafka`](kafka.md) driver. Benchmark results describe the
> Rust + `librdkafka` stack (`metadata.workerRuntime: "rust"`, `metadata.workerSdk: "rust <version>"`,
> `metadata.workerClient: "librdkafka <version>"`) and must not be treated as measurements of the Java
> client. Keep runs labelled by stack when comparing results.

|       Item        |                                             Value                                              |
|-------------------|------------------------------------------------------------------------------------------------|
| Plugin ID         | `kafka-rs`                                                                                     |
| Source directory  | `drivers/rust/kafka` (`omb-driver-kafka`)                                                      |
| Client library    | `librdkafka` (via `rdkafka` `0.40`, `libz-static` and `zstd`)                                  |
| Capabilities      | Message headers: yes; Partition telemetry: yes; Shared subscriptions: yes                      |
| Example configs   | `drivers/rust/kafka/configuration/kafka-rs.yaml`, `kafka-rs-lz4.yaml`                          |
| Tested broker     | `apache/kafka:4.4.0`, single KRaft node (Compose stack `kafka-rs`)                             |
| Regression cases  | `kafka-rs-contract`, `kafka-rs-partitioned-lz4`                                                |
| Docker image      | `docker.io/mihkels/open-messaging-benchmark:<version>-kafka-rs` (`linux/amd64`, `linux/arm64`) |
| Release bundles   | `openmessaging-benchmark-driver-kafka-rs-<version>-<os>-<arch>.tar.gz`                         |
| Known limitations | No transactions (`transactional.id` is refused); topics are not deleted after a run            |

## Local Docker Compose

With the [shared local prerequisites](index.md#shared-prerequisites), run from the repository root:

```bash
e2e-tests/compose/run-e2e.sh --stacks kafka-rs --cases kafka-rs-contract
e2e-tests/compose/run-e2e.sh --stacks kafka-rs
```

Compose builds `omb-e2e-kafka-rs:local` natively for the host architecture, starts the KRaft broker
and two benchmark workers running `omb-driver-kafka`, and validates that `result.json` records
`workerRuntime: "rust"`, `workerSdk`, and `workerClient`. Open
`e2e-tests/target/e2e-reports/latest/index.html`; case artifacts are under
`cases/kafka-rs-contract/`.

## Broker conformance kit

To verify protocol and semantics conformance against a live Kafka broker on `localhost:9092`:

```bash
package/build-dist.sh --sdk-only
mvn -f framework -pl conformance -am -DskipTests compile
package/build-native-bundle.sh --driver kafka-rs --out-dir package/target/native-bundles
sed 's/kafka:9092/localhost:9092/' e2e-tests/compose/drivers/kafka-rs.yaml > /tmp/kafka-rs-local.yaml
conformance_cp="framework/conformance/target/classes:$(cat framework/conformance/target/classpath.txt)"
java -cp "$conformance_cp" io.github.mihkels.omb.conformance.ConformanceMain \
  --bundle package/target/native-bundles/driver-kafka-rs \
  --driver-config /tmp/kafka-rs-local.yaml
```

## Docker image and release bundles

Multi-architecture single-driver images are published on release tags (replacing the retired
standalone `worker-rs` image):

```bash
docker run --rm docker.io/mihkels/open-messaging-benchmark:<version>-kafka-rs \
  benchmark --drivers drivers/rust/kafka/configuration/kafka-rs.yaml ...
```

Per-OS/architecture native driver bundle tarballs are attached to the latest GitHub release
(`linux-amd64`, `linux-arm64`, and `darwin-arm64`) with `SHA256SUMS` and GitHub build provenance
attestations ([Releasing](../development/releasing.md#verifying-images-and-charts)). Match the
bundle OS and architecture to your worker hosts, extract it under `$OMB_HOME/drivers/` (or point
`OMB_PLUGIN_PATH` at it), and install the bundle on every worker host:

```bash
tar -xzf openmessaging-benchmark-driver-kafka-rs-<version>-linux-amd64.tar.gz -C "$OMB_HOME/drivers"
```

When running from a source checkout without a prebuilt `bin/omb-driver-kafka`, `bin/run.sh` builds
and runs the release binary via Cargo (`--locked --release`, requiring Rust `1.100`, a C/C++
toolchain, `perl`, and `bash`).

## Configuration and semantics

`kafka-rs` reads the same YAML keys as the [Java Kafka driver](kafka.md#configuration-reference)
(`name`, `driver: kafka-rs`, `replicationFactor`, `topicConfig`, `commonConfig`, `producerConfig`,
and `consumerConfig`). Note:

- `driver: kafka-rs` selects the Rust bundle; any `driverClass` key is ignored.
- All client properties in `commonConfig`, `producerConfig`, and `consumerConfig` are validated
  directly by `librdkafka`; unknown Java-only keys or `transactional.id` fail initialization with
  `400 invalid_request`. Common aliases such as `bootstrap.servers`, `linger.ms`, `acks`,
  `retries`, `compression.type`, and `max.partition.fetch.bytes` are accepted.
- Shipped files in `drivers/rust/kafka/configuration/` use `replicationFactor: 3` and
  `min.insync.replicas=2` for three-broker clusters. Use `replicationFactor: 1` and
  `min.insync.replicas=1` for a single test broker.
- Each producer uses a `ThreadedProducer` and records send partition metadata; each consumer runs
  on a dedicated poll thread and reports record headers and consumer group rebalance telemetry.
- Unlike `kafka-clients`, `librdkafka` accepts `batch.size` only through its own `batch.size` /
  `batch.num.messages` properties (check `rdkafka` configuration rules if tuning batch sizes).

Source and configuration files:

- Driver source: [`drivers/rust/kafka`](https://github.com/mihkels/open-messaging-benchmark/tree/main/drivers/rust/kafka)
- Shipped configurations: [`drivers/rust/kafka/configuration/`](https://github.com/mihkels/open-messaging-benchmark/tree/main/drivers/rust/kafka/configuration)
- Compose driver configs: [`kafka-rs.yaml`](https://github.com/mihkels/open-messaging-benchmark/blob/main/e2e-tests/compose/drivers/kafka-rs.yaml), [`kafka-rs-lz4.yaml`](https://github.com/mihkels/open-messaging-benchmark/blob/main/e2e-tests/compose/drivers/kafka-rs-lz4.yaml)
- Compose stack: [`e2e-tests/compose/stacks/kafka-rs.yaml`](https://github.com/mihkels/open-messaging-benchmark/blob/main/e2e-tests/compose/stacks/kafka-rs.yaml)

