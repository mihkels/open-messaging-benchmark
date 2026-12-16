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

# NATS JetStream (Go, `nats.go`)

The `nats-go` driver benchmarks [NATS JetStream](https://docs.nats.io/nats-concepts/jetstream) using
the official Go client (`github.com/nats-io/nats.go` `v1.56.0`) on top of the Go driver SDK
(`github.com/mihkels/open-messaging-benchmark/sdk/go`).

> **Different client stack:** `nats.go` is an independent Go implementation, not the Java `jnats`
> client used by the [`nats`](nats.md) driver, and it uses JetStream **pull** consumers
> (`jetstream.Consumer.Consume`) rather than durable push subscriptions. Benchmark results describe
> the Go + `nats.go` stack (`metadata.workerRuntime: "go"`, `metadata.workerSdk: "go <version>"`,
> `metadata.workerClient: "nats.go v<version>"`) and must not be treated as measurements of the Java
> client. Keep runs labelled by stack when comparing results.

|       Item        |                                             Value                                             |
|-------------------|-----------------------------------------------------------------------------------------------|
| Plugin ID         | `nats-go`                                                                                     |
| Source directory  | `drivers/go/nats` (`omb-driver-nats-go`)                                                      |
| Client library    | `github.com/nats-io/nats.go` (`v1.56.0`)                                                      |
| Capabilities      | Message headers: yes; Partition telemetry: no; Shared subscriptions: yes                      |
| Example config    | `drivers/go/nats/configuration/nats-go.yaml`                                                  |
| Tested broker     | `nats:2.11-alpine` with `-js` (Compose stack `nats-go`)                                       |
| Regression case   | `nats-go-contract`                                                                            |
| Docker image      | `docker.io/mihkels/open-messaging-benchmark:<version>-nats-go` (`linux/amd64`, `linux/arm64`) |
| Release bundles   | `openmessaging-benchmark-driver-nats-go-<version>-<os>-<arch>.tar.gz`                         |
| Known limitations | Partitions and keys are ignored; streams and consumers are not deleted after a run            |

## Local Docker Compose

With the [shared local prerequisites](index.md#shared-prerequisites), run from the repository root:

```bash
e2e-tests/compose/run-e2e.sh --stacks nats-go --cases nats-go-contract
```

Compose builds `omb-e2e-nats-go:local` natively for the host architecture, starts NATS with
JetStream enabled and two benchmark workers running `omb-driver-nats-go`, and validates that
`result.json` records `workerRuntime: "go"`, `workerSdk`, and `workerClient`. Open
`e2e-tests/target/e2e-reports/latest/index.html`; case artifacts are under
`cases/nats-go-contract/`.

## Broker conformance kit

To verify protocol and semantics conformance against a live JetStream server on `localhost:4222`:

```bash
package/build-dist.sh --sdk-only
mvn -f framework -pl conformance -am -DskipTests compile
package/build-native-bundle.sh --driver nats-go --out-dir package/target/native-bundles
conformance_cp="framework/conformance/target/classes:$(cat framework/conformance/target/classpath.txt)"
java -cp "$conformance_cp" io.github.mihkels.omb.conformance.ConformanceMain \
  --bundle package/target/native-bundles/driver-nats-go \
  --driver-config drivers/go/nats/configuration/nats-go.yaml
```

## Docker image and release bundles

Multi-architecture single-driver images are published on release tags:

```bash
docker run --rm docker.io/mihkels/open-messaging-benchmark:<version>-nats-go \
  benchmark --drivers drivers/go/nats/configuration/nats-go.yaml ...
```

Per-OS/architecture native driver bundle tarballs are attached to the latest GitHub release
(`linux-amd64`, `linux-arm64`, and `darwin-arm64`) with `SHA256SUMS` and GitHub build provenance
attestations ([Releasing](../development/releasing.md#verifying-images-and-charts)). Match the
bundle OS and architecture to your worker hosts, extract it under `$OMB_HOME/drivers/` (or point
`OMB_PLUGIN_PATH` at it), and install the bundle on every worker host:

```bash
tar -xzf openmessaging-benchmark-driver-nats-go-<version>-linux-amd64.tar.gz -C "$OMB_HOME/drivers"
```

When running from a source checkout without a prebuilt `bin/omb-driver-nats-go`, `bin/run.sh`
compiles and caches the binary in `$XDG_CACHE_HOME/omb-go-nats` (or `$HOME/.cache/omb-go-nats`)
using Go `1.27.5`.

## Configuration reference

`drivers/go/nats/configuration/nats-go.yaml` targets a single local JetStream node:

```yaml
name: NATS (Go)
driver: nats-go

natsHostUrl: localhost:4222
storageType: file
replicationFactor: 1
```

|         Key         |  Type  |     Default      |                                Description                                 |
|---------------------|--------|------------------|----------------------------------------------------------------------------|
| `name`              | string | required         | Driver display name recorded in results.                                   |
| `driver`            | string | required         | Must be `nats-go` to select this plugin bundle (`driverClass` is ignored). |
| `natsHostUrl`       | string | `localhost:4222` | NATS server URL or comma-separated host URLs.                              |
| `storageType`       | string | `file`           | JetStream stream storage: `file` or `memory` (case-insensitive).           |
| `replicationFactor` | int    | `1`              | Stream replica count (`>= 1`).                                             |
| `maxBytes`          | int64  | `-1`             | Stream `MaxBytes` limit in bytes (`-1` for unlimited).                     |
| `ackWait`           | string | server default   | Positive Go duration string (for example `30s`) for consumer `AckWait`.    |
| `maxAckPending`     | int    | server default   | Consumer `MaxAckPending` (`> 0`, or `-1` for unlimited).                   |
| `publishAckTimeout` | string | `30s`            | Positive Go duration string before an unacknowledged `PubAck` errors.      |
| `publishMaxPending` | int    | `4000`           | Maximum outstanding async publishes (`>= 1`).                              |

## Semantics

- **Topics and partitions:** Each topic creates a JetStream stream named `Nats-benchmark-...` with
  that single subject. `partitionsPerTopic` and message keys are ignored.
- **Producers:** `SendAsync` sets the `omb-ts` header to the publish wall-clock millisecond timestamp
  and calls `js.PublishMsgAsync`. The send completes when the `PubAck` future settles.
- **Consumers:** Each `(topic, subscription)` creates or updates a durable pull consumer
  (`durable-<subscription>`) filtered on the topic subject and consumes via
  `jsConsumer.Consume`, explicitly acknowledging each message after invoking the benchmark callback.
  Multiple consumers on the same subscription share the durable consumer.

Source and configuration files:

- Driver source: [`drivers/go/nats`](https://github.com/mihkels/open-messaging-benchmark/tree/main/drivers/go/nats)
- Shipped configuration: [`drivers/go/nats/configuration/nats-go.yaml`](https://github.com/mihkels/open-messaging-benchmark/blob/main/drivers/go/nats/configuration/nats-go.yaml)
- Compose driver config: [`nats-go.yaml`](https://github.com/mihkels/open-messaging-benchmark/blob/main/e2e-tests/compose/drivers/nats-go.yaml)
- Compose stack: [`e2e-tests/compose/stacks/nats-go.yaml`](https://github.com/mihkels/open-messaging-benchmark/blob/main/e2e-tests/compose/stacks/nats-go.yaml)

