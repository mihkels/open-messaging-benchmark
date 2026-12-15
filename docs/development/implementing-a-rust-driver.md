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

# Implementing a Rust driver

This guide covers writing, packaging, and testing a benchmark driver using the Rust SDK (`omb-sdk` in
[`sdk/rust`](https://github.com/mihkels/open-messaging-benchmark/tree/main/sdk/rust)). For the
language-neutral protocol and measurement contract, read
[Implementing a driver](implementing-a-driver.md) first.

The reference implementation in this repository is
[`sdk/rust/src/loopback.rs`](https://github.com/mihkels/open-messaging-benchmark/blob/main/sdk/rust/src/loopback.rs)
with its binary entry point
[`sdk/rust/src/bin/omb-driver-loopback.rs`](https://github.com/mihkels/open-messaging-benchmark/blob/main/sdk/rust/src/bin/omb-driver-loopback.rs)
and bundle descriptor under
[`sdk/rust/loopback/`](https://github.com/mihkels/open-messaging-benchmark/tree/main/sdk/rust/loopback).

## Project setup

The Rust SDK targets **Rust 1.97** (`edition = "2024"`, pinned in `mise.toml` and
`sdk/rust/rust-toolchain.toml`). `omb-sdk` is currently marked `publish = false` in
[`sdk/rust/Cargo.toml`](https://github.com/mihkels/open-messaging-benchmark/blob/main/sdk/rust/Cargo.toml),
so reference it by path (or workspace/git dependency):

```toml
[package]
name = "omb-driver-mybroker"
version = "0.1.0"
edition = "2024"
rust-version = "1.97"

[dependencies]
omb-sdk = { path = "../../sdk/rust" }
serde = { version = "1", features = ["derive"] }
serde-saphyr = "2.2"
```

## Implementing the Rust Driver SPI

The public SPI in
[`sdk/rust/src/driver.rs`](https://github.com/mihkels/open-messaging-benchmark/blob/main/sdk/rust/src/driver.rs)
is re-exported at the crate root (`omb_sdk::*`):

|               Type                |              Kind               |                                         Purpose                                          |
|-----------------------------------|---------------------------------|------------------------------------------------------------------------------------------|
| `Driver`                          | trait (`Send + Sync + 'static`) | Entry point: initialization, metadata, capabilities, topics, producers, consumers, close |
| `Producer`                        | trait (`Send + Sync`)           | `send_async` and `close`                                                                 |
| `Consumer`                        | trait (`Send + Sync`)           | Handle representing an active subscription (`close`)                                     |
| `ConsumerCallback`                | trait (`Send + Sync`)           | Implemented by `omb-sdk`; invoke on received messages and rebalances                     |
| `SendCompletion`                  | struct                          | One-shot completion handle passed to `Producer::send_async`                              |
| `SendResult`                      | struct                          | `{ partition: i32 }` (`SendResult::UNKNOWN`, `SendResult::with_partition(p)`)            |
| `Capabilities`                    | struct (`DriverCapabilities`)   | `{ headers: bool, partition_telemetry: bool, shared_subscriptions: bool }`               |
| `ConsumerSpec`                    | struct                          | `{ topic: String, subscription: String, callback: Arc<dyn ConsumerCallback> }`           |
| `RebalanceEvent`, `RebalanceKind` | struct, enum                    | Partition assignment change (`Assigned`, `Revoked`, `Lost`)                              |
| `DriverError`                     | enum                            | `InvalidConfig(String)`, `Unsupported(String)`, `Internal(String)`                       |
| `UNKNOWN_PARTITION`               | `i32` (`-1`)                    | Sentinel for unknown partition                                                           |

### `Driver` trait

```rust
pub trait Driver: Send + Sync + 'static {
    fn initialize(&self, config_yaml: &[u8], cwd: &Path) -> Result<(), DriverError>;
    fn topic_name_prefix(&self) -> &str;

    fn client_library(&self) -> Option<String> {
        None
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities::default() // headers: false, partition_telemetry: false, shared_subscriptions: true
    }

    fn create_topic(&self, topic: &str, partitions: i32) -> Result<(), DriverError>;

    fn create_topics(&self, topics: &[(String, i32)]) -> Result<(), DriverError> { ... }

    fn create_producer(&self, topic: &str) -> Result<Box<dyn Producer>, DriverError>;

    fn create_producers(&self, topics: &[String]) -> Result<Vec<Box<dyn Producer>>, DriverError> { ... }

    fn create_consumer(
        &self,
        topic: &str,
        subscription: &str,
        callback: Arc<dyn ConsumerCallback>,
    ) -> Result<Box<dyn Consumer>, DriverError>;

    fn create_consumers(&self, specs: &[ConsumerSpec]) -> Result<Vec<Box<dyn Consumer>>, DriverError> { ... }

    fn close(&self) -> Result<(), DriverError>;
}
```

Key requirements:

- **`initialize(&self, config_yaml: &[u8], cwd: &Path)`:** Parse the raw YAML bytes received from
  `POST /initialize-driver`, ignoring unknown framework keys such as `name`, `driver`, and
  `driverClass`. Resolve any relative configuration paths against `cwd` (the bundle working
  directory). Return `Err(DriverError::InvalidConfig(...))` for invalid configuration (mapped to
  HTTP `400 invalid_request`), or `Err(DriverError::Internal(...))` for broker connection failures
  (mapped to HTTP `500 internal`).
- **`client_library()` and `capabilities()`:** Called after `initialize` to populate `GET /info`.
  Keep `capabilities()` consistent with what your `Producer` and `Consumer` actually handle; `omb-sdk`
  enforces these flags and returns `400 unsupported` if a workload requests a capability you mark
  `false`.
- **Batch overrides (`create_topics`, `create_producers`, `create_consumers`):** The default
  implementations loop and close any already-created handles if an entry fails. Override them if
  your broker benefits from batch creation, preserving the same cleanup-on-failure rule.

### `Producer` and `SendCompletion`

```rust
pub trait Producer: Send + Sync {
    fn send_async(
        &self,
        key: Option<&str>,
        payload: &[u8],
        headers: Option<&[(String, Vec<u8>)]>,
        completion: SendCompletion,
    ) -> Result<(), DriverError>;

    fn close(&self) -> Result<(), DriverError> {
        Ok(())
    }
}
```

`SendCompletion` separates asynchronous broker delivery results from unrecoverable task failures:

- **Start without blocking:** Enqueue or submit the send to your client and return `Ok(())` promptly
  so the SDK's rate-limited producer loop stays on schedule.
- **Settle via `completion.complete(...)`:** Call `completion.complete(Ok(SendResult::UNKNOWN))`
  (or `SendResult::with_partition(p)` when `partition_telemetry` is `true`) when the broker
  acknowledges the send, or `completion.complete(Err(reason))` for normal asynchronous delivery
  errors (counted in `messageSendErrors` and reported in `sendErrorReasons`).
- **Synchronous `Err(...)` is fatal:** Returning `Err(DriverError::...)` directly from
  `send_async` latches a producer task failure (`SEM-STAT-06`) and fails the run on the next stats
  poll.
- **Drop-safe tracking:** Dropping an uncompleted `SendCompletion` automatically aborts its
  in-flight counter so `/stop-all` never deadlocks, though drivers should settle outstanding sends
  explicitly on `Producer::close()`.
- **Borrowed slices:** `key`, `payload`, and `headers` are only borrowed for the synchronous call to
  `send_async`. Copy any bytes you need (`payload.to_vec()`, etc.) before returning if your async
  client uses them after `send_async` returns.
- **Unit testing:** Use `SendCompletion::from_fn(|res| ...)` to test `Producer::send_async` in
  isolation.

### `Consumer` and `ConsumerCallback`

```rust
pub trait ConsumerCallback: Send + Sync {
    fn message_received(&self, payload: &[u8], publish_timestamp_millis: i64);
    fn message_received_with_partition(&self, payload: &[u8], publish_timestamp_millis: i64, partition: i32);
    fn partitions_changed(&self, event: RebalanceEvent);
}

pub trait Consumer: Send + Sync {
    fn close(&self) -> Result<(), DriverError> {
        Ok(())
    }
}
```

- Pass `publish_timestamp_millis` in **epoch milliseconds** (or `i64::MAX / 1000` if no publish
  timestamp is available; see [End-to-end publish timestamp](implementing-a-driver.md#end-to-end-publish-timestamp)).
- Invoke `message_received` (or `message_received_with_partition` when `partition_telemetry` is `true`,
  passing `UNKNOWN_PARTITION` = `-1` if unknown) once per message.
- `omb-sdk` blocks inside `ConsumerCallback` while consumers are paused (`POST /pause-consumers`).
  Avoid holding locks across callback invocations that `Consumer::close()` or `Driver::close()` also
  needs to acquire.
- On `Consumer::close()`, stop calling `callback` and wait or detach cleanly before returning.

### Entry point (`main.rs`)

Pass an instance of your `Driver` to `omb_sdk::run(...)`:

```rust
use std::process::ExitCode;

use omb_sdk::run;

fn main() -> ExitCode {
    run(MyDriver::new())
}
```

`omb_sdk::run` parses `--port-file`, `--token-file`, and `--tag key=value` flags, reads and deletes
the token file, binds `127.0.0.1:0`, writes the port atomically, serves the protocol v1 HTTP/1.1
endpoints over Tokio/Axum, and monitors `stdin` EOF and signals for clean shutdown (`stop_all`). For
in-process integration tests, use `omb_sdk::run_with_args(driver, args)`.

## Packaging a bundle

A Rust driver ships as a self-contained `descriptorVersion: 2` bundle containing `plugin.yaml` and
your compiled binary (or a launcher script):

```text
<bundle>/
  plugin.yaml
  bin/omb-driver-mybroker     compiled binary (0755)
```

Example `plugin.yaml` (matching `sdk/rust/loopback/plugin.yaml`):

```yaml
descriptorVersion: 2
id: mybroker
version: 0.1.0
protocolVersion: 1
command:
  - bin/omb-driver-mybroker
description: MyBroker Rust driver
```

You can also use a `bin/run.sh` wrapper (mode `0755`) as `command: ["bin/run.sh"]` when running
directly from a Cargo checkout (`sdk/rust/loopback/bin/run.sh` falls back from a prebuilt binary in
`bin/` or `target/{release,debug}/` to `cargo run`). For distributed bundles across heterogeneous
hosts, compile release binaries for the target OS and architecture (`cargo build --release --locked`).

Create a driver YAML configuration selecting the bundle `id`:

```yaml
name: MyBroker
driver: mybroker
# driver-specific configuration keys follow
```

If you share driver YAMLs with Java drivers, the Rust SDK ignores `driverClass`. See
[Packaging a plugin](packaging-a-plugin.md) for discovery paths (`$OMB_HOME/drivers/*`,
`OMB_PLUGIN_PATH`, `--driver-location`).

## Running tests and conformance

Run the Rust SDK test suite and static checks inside `sdk/rust` (see
[Rust and Go SDK checks](https://github.com/mihkels/open-messaging-benchmark/blob/main/CONTRIBUTING.md#rust-and-go-sdk-checks)):

```bash
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
mise exec "cargo-deny@0.22.1" -- cargo-deny --locked --all-features check
cargo audit --deny warnings
```

`cargo test --locked` runs unit tests, the 8 shared protocol test vectors (`tests/shared_vectors.rs`),
golden JSON fixture checks (`tests/golden_fixtures.rs`), full protocol semantics tests
(`tests/protocol_semantics.rs`), and clause coverage checks (`tests/clause_coverage.rs`).

To run your Rust driver end-to-end with the benchmark CLI from the repository root:

```bash
cargo build --manifest-path sdk/rust/Cargo.toml --release --locked --bin omb-driver-loopback
OMB_PLUGIN_PATH="$PWD/sdk/rust/loopback" \
  bin/benchmark -d <driver.yaml> -o result.json e2e-tests/compose/workloads/contract.yaml
```

To verify your bundle against the language-neutral conformance runner (`framework/conformance` /
`io.github.mihkels.omb.conformance.ConformanceMain`, introduced by
[#633](https://github.com/mihkels/open-messaging-benchmark/issues/633)):

- Loopback mode (fault injection, capture verification, rate/latency checks):
  `--bundle <bundleDir>`
- Broker mode (against a real broker):
  `--bundle <bundleDir> --driver-config <driver.yaml>`

