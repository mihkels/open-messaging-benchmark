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

# Loopback driver

**Status:** the Java SDK ships this driver as `LoopbackBenchmarkDriver` in `sdk/java/loopback`
(artifact `io.github.mihkels.omb:loopback`), packaged as the descriptor v2 bundle `loopback`. It
supports every option and fault switch described here. The Rust and Go SDKs ship their own `loopback`
bundles in `sdk/rust/loopback` and `sdk/go/loopback`.

The loopback driver is an in-process, broker-less driver fixture shared across every language SDK
(Java, Rust, Go). It replaces the former Java `SyntheticDriver` in `performance-harness` and matches
the former Rust `synthetic` driver in the retired `worker-rs`. That driver supported only `mode: sync` and
`mode: send-only`: it rejects `mode: async`, `captureFile`, and any nonzero fault option
(`delayMillis`, `duplicateEvery`, `reorderWindow`, `dropStampEvery`, `stallAfterMessages`,
`stallDurationMillis`). The loopback driver adds deterministic fault injection and payload capture so the
conformance kit can verify [driver protocol](driver-protocol.md) and
[driver protocol semantics](driver-protocol-semantics.md) behavior without an external broker.

It is a harness fixture, not a broker: messages are delivered within a single driver process and do
not cross worker processes or model durable broker storage.

## Bundle identity and capabilities

Every SDK ships a loopback driver bundle conforming to the descriptor v2 layout
([ADR 0023](../development/adr/0023-language-neutral-driver-protocol.md)):

```yaml
descriptorVersion: 2
id: loopback
version: <sdk-or-bundle-version>
protocolVersion: 1
command:
  - <relative-executable-path>
description: In-process loopback driver for conformance and harness benchmarks
```

After `POST /initialize-driver`, `GET /info` (`PROTO-HTTP-03`) reports:

|               Field                |                               Value                               |
|------------------------------------|-------------------------------------------------------------------|
| `protocolVersion`                  | `1`                                                               |
| `sdk`                              | `{ "language": "<java|rust|go>", "version": "<sdk-version>" }`    |
| `runtime`                          | Runtime family string (for example `"java"`, `"rust"`, or `"go"`) |
| `client`                           | `"loopback"` (or `null` before initialization)                    |
| `capabilities.headers`             | `true`                                                            |
| `capabilities.partitionTelemetry`  | `false`                                                           |
| `capabilities.sharedSubscriptions` | `true`                                                            |

Per `SEM-ERR-06`, the capabilities reported by `GET /info` must match the checks enforced on
`POST /create-consumers` and `POST /start-load`. In particular, because `partitionTelemetry` is
`false`, requesting `partitionTelemetry: true` must fail with HTTP `400` (`kind: unsupported`,
`SEM-ERR-02`).

## Configuration

The driver YAML sent to `POST /initialize-driver` accepts the following keys (unknown framework keys
such as `name` or `driver` are ignored by the driver unless noted):

|          Key          |  Type   |   Default    |                             Validation & behavior                             |
|-----------------------|---------|--------------|-------------------------------------------------------------------------------|
| `name`                | string  | optional     | Human-readable driver label; ignored by the loopback driver                   |
| `driver`              | string  | `"loopback"` | Bundle identifier read by the supervisor when selecting the bundle            |
| `driverClass`         | string  | optional     | Java driver class name; ignored by non-Java SDKs so one YAML works everywhere |
| `mode`                | string  | `"sync"`     | `"sync"`, `"async"`, or `"send-only"`                                         |
| `queueCapacity`       | integer | `1024`       | Must be `> 0`; bounded send queue capacity in `"async"` mode                  |
| `threads`             | integer | `1`          | Must be `> 0`; worker thread count in `"async"` mode                          |
| `receiveRate`         | number  | `0`          | Finite `>= 0`; independent receive generator rate (`ops/s`)                   |
| `receivePayloadSize`  | integer | `1024`       | Must be `> 0`; payload size in bytes for `receiveRate` receives               |
| `closeTimeoutMillis`  | integer | `5000`       | Must be `> 0`; drain deadline in milliseconds on `close()` / `stop-all`       |
| `captureFile`         | string  | optional     | Absolute path of an NDJSON message capture file; a relative path is invalid   |
| `delayMillis`         | integer | `0`          | Must be `>= 0`; fixed delay in milliseconds added before ack/delivery         |
| `duplicateEvery`      | integer | `0`          | Must be `>= 0`; when `> 0`, delivers every `N`-th message twice               |
| `reorderWindow`       | integer | `0`          | `0` to `65536`; when `> 0`, reorders deliveries across a window of `N`        |
| `dropStampEvery`      | integer | `0`          | Must be `>= 0`; when `> 0`, clears the `OMBV` stamp on every `N`-th message   |
| `stallAfterMessages`  | integer | `0`          | Must be `>= 0`; number of sends before injecting a stall                      |
| `stallDurationMillis` | integer | `0`          | Must be `>= 0`; stall duration in milliseconds once triggered                 |

Invalid configuration values must fail `POST /initialize-driver` with HTTP `400`
(`kind: invalid_request`, `SEM-ERR-01`).

### Modes

- **`sync`:** delivers to matching subscriptions inline on the sending thread before completing the
  send future. `reorderWindow > 0` overrides this: a message held in the window is acknowledged first
  and delivered with its window.
- **`async`:** enqueues each send onto a bounded queue of size `queueCapacity` serviced by `threads`
  workers. When the queue is full, the send future completes exceptionally so `messageSendErrors`
  increments (`SEM-STAT-03`). Implementations that do not support `"async"` must reject it with
  HTTP `400` (`invalid_request`) rather than silently falling back to `"sync"`.
- **`send-only`:** acknowledges sends immediately without invoking consumer callbacks.

### Independent receive stream

When `receiveRate > 0`, the driver spawns a background receive loop scheduling deliveries every
`max(1, round(1_000_000_000 / receiveRate))` nanoseconds. Each tick delivers a zero-filled payload
of `receivePayloadSize` bytes round-robin across all registered consumers (across all topics and
subscriptions), allowing consumer-only worker runs to be benchmarked without active producers.

## NDJSON capture (`captureFile`)

When `captureFile` is set, the driver records one newline-delimited JSON (NDJSON) object per
`sendAsync` call so conformance tests can inspect produced keys, headers, payload sizes, and
delivery stamps (`SEM-MSG-*`, `SEM-VER-*`). The path must be absolute, because relative paths would
resolve against the bundle directory (`PROTO-HTTP-04`), which may be read-only. The conformance kit
points it into the work directory it creates for the driver.

Each line is a JSON object with:

|      Field      |       Type       |                                   Description                                   |
|-----------------|------------------|---------------------------------------------------------------------------------|
| `topic`         | string           | Destination topic name                                                          |
| `key`           | string or `null` | Message key (`null` when `NO_KEY`)                                              |
| `headers`       | object           | Map of header key to UTF-8/ASCII string value (`{}` when no headers were sent)  |
| `payloadLength` | integer          | Exact byte length of the payload                                                |
| `stampHex`      | string           | Lowercase hex of the first `20` payload bytes (or full payload if `< 20` bytes) |

Example line for a 64-byte stamped payload with `NO_KEY` and `headers: { count: 1, valueSize: 4 }`:

```json
{"topic":"synthetic-0000000-AbCdEfG","key":null,"headers":{"omb_h0":"aB3d"},"payloadLength":64,"stampHex":"4f4d4256000000000000002a0000000000000000"}
```

The capture writer must flush buffered lines on `close()` / `POST /stop-all` before returning HTTP
`200`. Readiness probes (`key == "key"` and 10 zero bytes, `SEM-MSG-07`) may either be omitted from
`captureFile` or recorded identically as `sendAsync` calls; conformance tests filter probe records
when inspecting load payloads.

## Fault injection

### In-driver fault switches

All fault counters use 1-based send sequence numbers per driver instance (`n = 1, 2, 3, ...`) and
are disabled when set to `0`.

Readiness probes (key `"key"` and a 10-byte zero payload, `SEM-MSG-07`) are exempt: they do not
advance `n`, no fault applies to them, and they are delivered at once, bypassing the reorder window.
Otherwise `reorderWindow` would hold them back and the run would time out waiting for them, and `n`
would depend on how many producers were probed.

- **`delayMillis`:** holds send acknowledgement and delivery for `delayMillis` milliseconds.
- **`duplicateEvery`:** when `n % duplicateEvery == 0` (and not skipped), delivers the message
  twice to each selected subscription consumer, exercising `SEM-VER-07` and `SEM-VER-08`
  `duplicated` counters.
- **`reorderWindow`:** buffers up to `reorderWindow` consecutive messages and delivers each full
  window in reverse order. Only delivery is held back; sends are acknowledged without waiting for the
  window. In the Java SDK the send that fills a window delivers it before acknowledging, so a slow or
  paused consumer slows senders instead of queuing windows; the Rust and Go SDKs acknowledge that send
  first. A partial window is delivered, also in reverse order, once no message has joined it for
  `100` ms and on drain/close, so the last messages of a load arrive during `DELIVERY_DRAIN`.
  The sequence numbers of one producer in a window must span at most `65_536` (highest minus lowest
  plus one), because the verifier counts older ones as duplicates (`SEM-VER-07`). Sends rejected by a
  full queue leave gaps, so a window that the next message would stretch beyond this span is
  delivered first, as a partial window, and the message starts a new one. Without gaps, the
  `reorderWindow` limit of `65536` ensures this. Messages thus arrive out of sequence while remaining
  inside the verifier's sliding window, exercising `NEW_OUT_OF_ORDER` (`outOfOrder`).
- **`dropStampEvery`:** when `n % dropStampEvery == 0`, zeroes the leading 20 bytes of the delivered
  copy before invoking consumer callbacks. Consumers still count `messagesReceived` and
  `bytesReceived`, while delivery verification skips the message per `SEM-VER-05`.
- **`stallAfterMessages` and `stallDurationMillis`:** when both are `> 0`, once `n == stallAfterMessages`,
  pauses sending/acknowledging for `stallDurationMillis` milliseconds once per lifecycle, causing
  subsequent rate-limiter slots to become late (`SEM-RATE-04`) and exercising `publishDelayLatency`
  and `publishScheduleLatency` (`SEM-LAT-03`, `SEM-LAT-04`).

### External process stall injection (`SIGSTOP` / `SIGCONT`)

To verify coordinated-omission resistance (`SEM-RATE-03`, `SEM-RATE-04`, `SEM-LAT-04`) without
relying on driver-side sleeps, the conformance kit may suspend the driver child process with POSIX
`SIGSTOP` for a fixed interval and resume it with `SIGCONT`. Because the rate-limiter schedule
anchors to monotonic time and never skips or re-anchors late slots, post-`SIGCONT` polls must report
increased `publishDelayLatency` and `publishScheduleLatency` while preserving `intendedSendTime`.

## Delivery and lifecycle semantics

- **Topic prefix (`SEM-MSG-06`):** `getTopicNamePrefix` returns `"synthetic"`, so
  `POST /create-topics` generates names matching `synthetic-<000000i>-<7chars>`.
- **Fanout per subscription:** each delivered message goes to every distinct subscription on the
  target topic.
- **Round-robin within a subscription:** each producer maintains an independent cursor initialized
  with a distinct starting offset (`0, 1, 2, ...` in producer creation order) so multiple producers
  spread evenly across shared consumers. Closed consumers are removed from subscription snapshots and
  skipped.
- **Readiness probes (`SEM-MSG-07`):** `POST /probe-producers` sends key `"key"` with a 10-byte
  zero payload per producer. In `"send-only"` mode probes still acknowledge cleanly; in `"sync"` and
  `"async"` modes probes complete without perturbing `verifiedSent`, interval `messagesSent`,
  `bytesSent`, or latency histograms.
- **Pause and resume (`SEM-MSG-08`):** `POST /pause-consumers` blocks consumer callbacks after the
  SDK records the already-arrived message, applying backpressure to inline/async loopback deliveries
  until `POST /resume-consumers` or `POST /stop-all` unblocks them.
- **Clean drain on `close()` (`SEM-STAT-05`):** closing the driver stops the `receiveRate` timer,
  stops accepting new sends, flushes `captureFile`, and waits up to `closeTimeoutMillis` for all
  in-flight sends and active consumer callbacks to finish. If any work remains after
  `closeTimeoutMillis`, pending queued sends are failed/cancelled and `close()` returns an error so
  `POST /stop-all` reports HTTP `500` (`internal`) and preserves diagnostic stats.

