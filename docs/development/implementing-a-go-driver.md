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

# Implementing a Go driver

This guide covers writing, packaging, and testing a benchmark driver using the Go SDK
(`github.com/mihkels/open-messaging-benchmark/sdk/go` in
[`sdk/go`](https://github.com/mihkels/open-messaging-benchmark/tree/main/sdk/go)). For the
language-neutral protocol and measurement contract, read
[Implementing a driver](implementing-a-driver.md) first.

The reference implementation in this repository is
[`sdk/go/loopback/driver.go`](https://github.com/mihkels/open-messaging-benchmark/blob/main/sdk/go/loopback/driver.go)
with its binary entry point
[`sdk/go/cmd/loopback/main.go`](https://github.com/mihkels/open-messaging-benchmark/blob/main/sdk/go/cmd/loopback/main.go)
and bundle descriptor under
[`sdk/go/loopback/`](https://github.com/mihkels/open-messaging-benchmark/tree/main/sdk/go/loopback).

## Project setup

The Go SDK targets **Go 1.27.5** (pinned in `mise.toml` and
[`sdk/go/go.mod`](https://github.com/mihkels/open-messaging-benchmark/blob/main/sdk/go/go.mod)).
Import module `github.com/mihkels/open-messaging-benchmark/sdk/go` (package `omb`). When developing
against a local repository checkout, add a `replace` directive in your driver's `go.mod`:

```go
module example.com/omb-driver-mybroker

go 1.27.5

require github.com/mihkels/open-messaging-benchmark/sdk/go v0.0.0

replace github.com/mihkels/open-messaging-benchmark/sdk/go => ../../sdk/go
```

## Implementing the Go Driver SPI

The public SPI in
[`sdk/go/driver.go`](https://github.com/mihkels/open-messaging-benchmark/blob/main/sdk/go/driver.go)
defines the interfaces and error helpers in package `omb`:

|                      Symbol                      |               Kind               |                                         Purpose                                          |
|--------------------------------------------------|----------------------------------|------------------------------------------------------------------------------------------|
| `Driver`                                         | interface                        | Entry point: initialization, metadata, capabilities, topics, producers, consumers, close |
| `Producer`                                       | interface                        | `SendAsync` and `Close`                                                                  |
| `Consumer`                                       | interface                        | Handle representing an active subscription (`Close`)                                     |
| `ConsumerCallback`                               | interface                        | Implemented by `omb`; invoke on received messages and rebalances                         |
| `Capabilities`                                   | struct                           | `{ Headers bool, PartitionTelemetry bool, SharedSubscriptions bool }`                    |
| `SendResult`                                     | struct                           | `{ Partition int }`                                                                      |
| `RebalanceEvent`, `RebalanceKind`                | struct, string enum              | `RebalanceAssigned`, `RebalanceRevoked`, `RebalanceLost`                                 |
| `NoPublishTimestamp`                             | `int64` (`math.MaxInt64 / 1000`) | Sentinel when a received message carries no publish timestamp                            |
| `UnknownPartition`                               | `int` (`-1`)                     | Sentinel when partition metadata is unknown                                              |
| `InvalidRequestError` / `NewInvalidRequestError` | functions                        | Wraps an error as HTTP `400 invalid_request`                                             |
| `UnsupportedError` / `NewUnsupportedError`       | functions                        | Wraps an error as HTTP `400 unsupported`                                                 |

### `Driver` interface

```go
type Driver interface {
    Initialize(ctx context.Context, configYAML []byte) error
    TopicNamePrefix() string
    ClientLibrary() string
    Capabilities() Capabilities
    CreateTopic(ctx context.Context, topic string, partitions int) error
    CreateProducer(ctx context.Context, topic string) (Producer, error)
    CreateConsumer(ctx context.Context, topic, subscription string, callback ConsumerCallback) (Consumer, error)
    Close() error
}
```

Key requirements:

- **`Initialize(ctx, configYAML)`:** Parse the raw YAML bytes from `POST /initialize-driver`,
  ignoring unknown framework keys such as `name`, `driver`, and `driverClass`. Resolve any relative
  paths against the current working directory (which the supervisor sets to the bundle directory).
  Return `omb.InvalidRequestError(err)` or `omb.NewInvalidRequestError(msg)` for invalid settings
  (HTTP `400 invalid_request`), or a normal error for broker connection failures (HTTP `500
  internal`).
- **`ClientLibrary()` and `Capabilities()`:** Return `""` from `ClientLibrary()` if omitted, or
  `"<library> <version>"` (e.g. `"franz-go v1.18.0"`). Ensure `Capabilities()` matches what your
  producers and consumers actually implement; `omb` enforces `Headers`, `PartitionTelemetry`, and
  `SharedSubscriptions` and returns `400 unsupported` if a workload asks for an unsupported
  capability.
- **`CreateTopic`, `CreateProducer`, `CreateConsumer`:** Respect `ctx` cancellation. A consumer must
  be subscribed and ready to receive messages published immediately after `CreateConsumer` returns.

### `Producer` interface

```go
type Producer interface {
    SendAsync(
        ctx context.Context,
        key *string,
        payload []byte,
        headers map[string][]byte,
        ack func(SendResult, error),
    ) error
    Close() error
}
```

Follow these rules in `SendAsync`:

- **Do not block the send loop:** Start or enqueue the asynchronous send and return `nil` promptly so
  the SDK's rate limiter controls the schedule.
- **Invoke `ack` exactly once:** Call `ack(omb.SendResult{Partition: p}, nil)` (or
  `omb.UnknownPartition` when partition telemetry is not used) on broker acknowledgement, or
  `ack(omb.SendResult{}, err)` on an asynchronous delivery failure (which increments
  `messageSendErrors` and updates `sendErrorReasons`).
- **Synchronous errors are fatal:** Returning a non-nil `error` directly from `SendAsync` fails the
  producer task (`SEM-STAT-06`) rather than counting as a send error.
- **`key` and `headers`:** `key` is `nil` when the workload uses `NO_KEY`. `headers` is `nil` when
  the workload configures no headers.
- **Caller-owned slices:** `payload` and the `headers` map/values are caller-owned and read-only. Do
  not mutate them, and copy into driver-owned slices if your client library retains references after
  `ack` or after cancellation.
- **`Close()`:** Flush or abandon outstanding sends, invoke `ack` for any unsettled sends, and free
  per-producer resources.

### `Consumer` and `ConsumerCallback`

```go
type ConsumerCallback interface {
    MessageReceived(payload []byte, publishTimestampMillis int64)
    MessageReceivedWithPartition(payload []byte, publishTimestampMillis int64, partition int)
    PartitionsChanged(event RebalanceEvent)
}

type Consumer interface {
    Close() error
}
```

- Pass `publishTimestampMillis` in **epoch milliseconds** (or `omb.NoPublishTimestamp` when
  unavailable; see [End-to-end publish timestamp](implementing-a-driver.md#end-to-end-publish-timestamp)).
- Call `MessageReceived` (or `MessageReceivedWithPartition` when `PartitionTelemetry` is `true`,
  passing `omb.UnknownPartition` if unknown) once per received message.
- `omb` blocks inside `ConsumerCallback` when consumers are paused (`POST /pause-consumers`). Do not
  hold locks across callback invocations that `Consumer.Close()` or `Driver.Close()` also needs.
- On `Consumer.Close()`, stop delivering messages to `callback` before returning.

### Entry point (`main.go`)

Pass your `Driver` to `omb.Run(...)` (or `omb.RunFactory(...)` to construct a fresh `Driver` instance
on each `POST /initialize-driver`):

```go
package main

import (
    omb "github.com/mihkels/open-messaging-benchmark/sdk/go"
)

func main() {
    omb.Run(NewMyDriver())
}
```

`omb.Run` parses `--port-file`, `--token-file`, and `--tag key=value`, reads and deletes the token
file, starts an HTTP/1.1 server on `127.0.0.1:0`, writes the port atomically, and shuts down cleanly
with exit status `0` when `stdin` reaches `EOF`.

## Packaging a bundle

Compile your Go driver binary into `bin/` inside a `descriptorVersion: 2` bundle directory:

```bash
go build -o target/omb-plugin/bin/omb-driver-mybroker ./cmd/mybroker
```

Bundle layout:

```text
<bundle>/
  plugin.yaml
  bin/omb-driver-mybroker     compiled binary (0755)
```

Example `plugin.yaml` (matching `sdk/go/loopback/plugin.yaml`):

```yaml
descriptorVersion: 2
id: mybroker
version: 0.1.0
protocolVersion: 1
command:
  - bin/omb-driver-mybroker
description: MyBroker Go driver
```

For source-tree convenience, `sdk/go/loopback/bin/run.sh` builds `./cmd/loopback` on demand if no
prebuilt binary is present in `bin/`. For distributed runs across worker hosts, ship compiled
binaries matching each worker's OS and architecture.

Create a driver YAML configuration selecting the bundle `id`:

```yaml
name: MyBroker
driver: mybroker
# driver-specific configuration keys follow
```

The Go SDK ignores `driverClass` if present. See [Packaging a plugin](packaging-a-plugin.md) for
discovery paths (`$OMB_HOME/drivers/*`, `OMB_PLUGIN_PATH`, `--driver-location`).

## Running tests and conformance

Run the Go SDK tests and static checks inside `sdk/go` (see
[Rust and Go SDK checks](https://github.com/mihkels/open-messaging-benchmark/blob/main/CONTRIBUTING.md#rust-and-go-sdk-checks)):

```bash
test -z "$(gofmt -l .)"
go vet ./...
go test ./...
mise exec "staticcheck@2026.2.2" -- staticcheck ./...
go run "golang.org/x/vuln/cmd/govulncheck@v1.11.0" ./...
```

`go test ./...` includes unit tests, the shared protocol test vectors, `semantics_test.go`,
`server_test.go`, `cli_test.go`, `clause_coverage_test.go`, and `loopback/driver_test.go`.

To run your Go driver end-to-end with the benchmark CLI from the repository root:

```bash
mkdir -p sdk/go/loopback/bin
go build -C sdk/go -o loopback/bin/loopback ./cmd/loopback
OMB_PLUGIN_PATH="$PWD/sdk/go/loopback" \
  bin/benchmark -d <driver.yaml> -o result.json e2e-tests/compose/workloads/contract.yaml
```

To verify your bundle against the language-neutral conformance runner (`framework/conformance` /
`io.github.mihkels.omb.conformance.ConformanceMain`, introduced by
[#633](https://github.com/mihkels/open-messaging-benchmark/issues/633)):

- Loopback mode (fault injection, capture verification, rate/latency checks):
  `--bundle <bundleDir>`
- Broker mode (against a real broker):
  `--bundle <bundleDir> --driver-config <driver.yaml>`

