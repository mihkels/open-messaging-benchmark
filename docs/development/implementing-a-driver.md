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

# Implementing a driver

A driver adapts one messaging system to OpenMessaging Benchmark. Rather than running inside the
benchmark coordinator or worker JVM, every driver runs as an isolated child process speaking the
language-neutral **driver process protocol**
([ADR 0023](adr/0023-language-neutral-driver-protocol.md)). You can implement a driver in **Java**,
**Rust**, or **Go** using an official SDK, or in any other language that implements the protocol.

The benchmark generates load, controls the send rate, records latencies, verifies delivery, and
reports results. The driver only initializes its messaging client, creates topics, producers, and
consumers, moves bytes, and cleans up.

To package and install a built driver, see [Packaging a plugin](packaging-a-plugin.md).

## Architecture

Every benchmark run separates orchestration from the messaging client stack:

```text
coordinator (Java: bin/benchmark)
  |
  | worker HTTP/2 API (local ProcessWorker or distributed HttpWorkerClient)
  v
worker supervisor (Java: bin/benchmark-worker or local ProcessWorker)
  |
  | spawns bundle `command` with `--port-file`, `--token-file`, `--tag`
  | HTTP/1.1 on 127.0.0.1 + bearer token + stdin EOF monitor
  v
driver executable = language SDK + your driver implementation
  |
  v
messaging broker / client library
```

The supervisor stays Java in both local and distributed runs and remains the only network-facing
process on a worker. It launches the driver bundle's `command`, verifies `protocolVersion`, and
forwards lifecycle and stats calls over loopback HTTP/1.1. See [Architecture](architecture.md) and
[Driver process protocol](../reference/driver-protocol.md) for the wire contract.

## What the SDK owns vs. what you implement

Every official SDK (`sdk-java`, `omb-sdk` in Rust, and `github.com/mihkels/open-messaging-benchmark/sdk/go`
in Go) implements the measurement and protocol hot loop identically according to the normative
[Driver protocol semantics](../reference/driver-protocol-semantics.md):

|                         Responsibility                          |   Owned by    |                                                    Details                                                     |
|-----------------------------------------------------------------|---------------|----------------------------------------------------------------------------------------------------------------|
| CLI launch, token file delete, atomic port file, stdin EOF exit | Language SDK  | Handles `--port-file`, `--token-file`, `--tag`, bearer auth, and clean shutdown                                |
| HTTP/1.1 loopback server and structured errors                  | Language SDK  | Maps invalid requests, unsupported capabilities, and internal errors                                           |
| Rate limiter and intended send times                            | Language SDK  | Shared monotonic schedule preventing coordinated omission ([ADR 0009](adr/0009-schedule-corrected-latency.md)) |
| Latency histograms (`publish`, `delay`, `schedule`, `endToEnd`) | Language SDK  | 4-significant-digit HdrHistogram V2 compressed base64 snapshots                                                |
| Keys, headers, weighted payloads, and `OMBV` stamps             | Language SDK  | Key distributions (`NO_KEY`, round-robin, random, Zipfian), header pools, 20-byte delivery stamps              |
| Sliding-window delivery verification                            | Language SDK  | Tracks `verifiedSent`, `delivered`, `duplicated`, and `outOfOrder`                                             |
| Readiness probing, consumer pause gate, stats, CPU/GC load      | Language SDK  | Enforces 10-byte probe barriers, blocks callbacks on pause, tracks counters                                    |
| Client initialization and configuration parsing                 | Driver author | `initialize` parses driver YAML and connects to the broker                                                     |
| Topic creation                                                  | Driver author | `topicNamePrefix` and `createTopic` (plus optional batch `createTopics`)                                       |
| Producer lifecycle and asynchronous sends                       | Driver author | `createProducer`, `sendAsync`, `close`, and send completion/failure reporting                                  |
| Consumer lifecycle and message delivery                         | Driver author | `createConsumer`, invoking `ConsumerCallback`, and `close`                                                     |
| Client metadata and capability flags                            | Driver author | `clientLibrary`, `headers`, `partitionTelemetry`, and `sharedSubscriptions`                                    |

Because the SDK owns everything that shapes a number, results across Java, Rust, and Go drivers are
comparable under the rules in [Fair comparisons](../methodology/fair-comparisons.md) and tagged by
`workerSdk`, `workerRuntime`, and `workerClient` in result metadata.

## Driver contract at a glance

Across all three SDKs, a driver implements the same lifecycle and behavioral rules:

1. **Initialize (`initialize`):** Parse the driver YAML delivered in `POST /initialize-driver`,
   validate driver-specific settings (returning an invalid-request error for bad configuration), and
   open broker connections or admin clients. Resolve any relative file paths in the configuration
   against the driver process working directory (the bundle directory), never against a config file
   path.
2. **Topic prefix and creation (`topicNamePrefix`, `createTopic`):** Return a short prefix valid for
   the broker's naming rules. The SDK generates topic names as
   `<prefix>-<7-digit index>-<7-char suffix>`. In distributed runs only the first worker creates topics,
   so other workers must not rely on state cached during `createTopic`.
3. **Create consumers before producers (`createConsumer`, `createProducer`):** A consumer must be
   subscribed and ready to receive messages published immediately after creation completes. Every
   distinct subscription name must act as an independent subscription receiving every message on the
   topic; consumers sharing a subscription name split messages between them unless the driver declares
   `sharedSubscriptions: false`.
4. **Asynchronous send semantics (`sendAsync`):** Start the send without blocking the caller thread
   and settle the completion future/callback at the broker client's acknowledgement point (and
   document what that point means for durability).
   - Report operational send failures through the async completion (counted as `messageSendErrors`),
     never by throwing/returning a synchronous task error unless the producer itself is broken.
   - Treat the caller-supplied payload and headers as read-only and stop referencing them once the
     send completes or is cancelled; copy into driver-owned memory before retaining or mutating bytes.
5. **Readiness probes:** After creating consumers and producers, the SDK sends one 10-byte zero-filled
   probe with key `"key"` per producer and waits up to 60 seconds for consumers to receive at least
   `topics × subscriptionsPerTopic` messages. Consumers must deliver probes like normal messages.
6. **Pausing consumers:** For backlog workloads and mid-run pauses, the SDK blocks inside
   `ConsumerCallback` after counting the arriving message. Drivers must tolerate long-blocked callbacks
   without timing out sessions and should apply back-pressure rather than buffering unboundedly.
7. **Capabilities and client metadata:** Declare `clientLibrary` (for example `"kafka-clients 4.4.0"`
   or `"librdkafka 2.16.0"`) and accurate capability flags:
   - `headers` (default `false`): whether producers forward workload headers.
   - `partitionTelemetry` (default `false`): whether producers report `SendResult` partitions and
     consumers report per-message partitions and `RebalanceEvent` changes.
   - `sharedSubscriptions` (default `true`): whether multiple consumers with the same subscription
     name share messages.
   - The SDK rejects workloads requesting unsupported capabilities with HTTP `400` (`unsupported`).
8. **Cleanup (`close`):** Closing a producer settles or abandons outstanding sends and frees
   per-producer state. Closing a consumer stops callback invocation. Closing the driver releases shared
   clients and thread pools within the 45-second close budget.

## End-to-end publish timestamp

Every SDK computes end-to-end latency inside the consumer callback as:

```text
endToEndLatency (µs) = (receiveWallClockMillis - publishTimestampMillis) * 1_000
```

Follow these rules in every language:

- Pass **epoch milliseconds** (`System.currentTimeMillis()` in Java, UNIX epoch millis in Rust/Go).
  Passing nanoseconds or microseconds produces meaningless latencies.
- Travel the timestamp with the message from producer to consumer (using a broker-assigned publish
  time or a message header/property). Producers and consumers may run in different driver processes on
  different hosts, so in-memory producer maps do not work.
- If a message carries no publish timestamp, pass the SDK's sentinel (`ConsumerCallback.NO_PUBLISH_TIMESTAMP`
  in Java, `i64::MAX / 1000` in Rust, `omb.NoPublishTimestamp` in Go) so the message is counted
  without polluting the latency histogram.
- Zero-millisecond samples are valid and recorded. Negative deltas (from cross-host clock skew or the
  sentinel) count toward `messagesReceived` and `bytesReceived` but skip the latency histogram;
  values above 12 hours are clamped.
- Invoke the consumer callback **once per received message**.

See [Latency and backlog](../methodology/latency-and-backlog.md) for cross-host clock skew
considerations.

## Choosing an SDK

Pick the language whose messaging client you want to benchmark:

| Language |                         SDK                          |                            Guide                            |                               Best suited for                               |
|----------|------------------------------------------------------|-------------------------------------------------------------|-----------------------------------------------------------------------------|
| **Java** | `io.github.mihkels.omb:sdk-java`                     | [Implementing a Java driver](implementing-a-java-driver.md) | JVM messaging clients, JMS providers, and existing OMB Java drivers         |
| **Rust** | `omb-sdk` (`sdk/rust`)                               | [Implementing a Rust driver](implementing-a-rust-driver.md) | Native Rust clients, C/C++ FFI bindings (`rdkafka`, etc.), low-GC workloads |
| **Go**   | `github.com/mihkels/open-messaging-benchmark/sdk/go` | [Implementing a Go driver](implementing-a-go-driver.md)     | Native Go messaging clients (`franz-go`, `sarama`, `nats.go`, etc.)         |

If you want to implement a driver in another language without an official SDK, your executable must
implement the full [Driver process protocol](../reference/driver-protocol.md) and
[Driver protocol semantics](../reference/driver-protocol-semantics.md) directly and pass the
conformance kit.

## Next steps

- [Implementing a Java driver](implementing-a-java-driver.md)
- [Implementing a Rust driver](implementing-a-rust-driver.md)
- [Implementing a Go driver](implementing-a-go-driver.md)
- [Packaging a plugin](packaging-a-plugin.md): build a `descriptorVersion: 2` bundle and install it on workers
- [Testing a driver](testing-a-driver.md): unit tests, Testcontainers contracts, Compose suite, and conformance

