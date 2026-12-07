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

# Driver protocol semantics

This document is the normative semantics companion to [Driver protocol](driver-protocol.md) and the
[OpenAPI 3.1 specification](driver-protocol.yaml). Matching the JSON wire shapes is not sufficient
on its own: two SDKs can pass schema validation and still measure different latencies, rates, or
delivery outcomes. Every language SDK (Java, Rust, Go) must implement these rules identically,
matching the reference behavior in `LocalWorker`, `MessageProducer`, `WorkerStats`,
`UniformRateLimiter`, `DeliveryStamp`, `DeliveryVerifier`, `PartitionMetrics`, and `WorkerHandler`.

!!! note "Implementation status"
While [ADR 0023](../development/adr/0023-language-neutral-driver-protocol.md) is rolled out,
`SEM-ERR-05` describes the target structured JSON error body (`{"kind": "...", "message": "..."}`).
The current Java `WorkerHandler` still returns plain-text exception descriptions until `#627`
lands.

## Clause identifiers

Every normative rule has a stable, unique clause ID of the form `SEM-<SECTION>-NN` with one rule per
clause so conformance tests and SDK code can cite it directly. Clause IDs are **never reused or
renumbered**; retired rules remain marked deprecated rather than having their numbers reassigned.

| Section prefix |                     Scope                     |
|----------------|-----------------------------------------------|
| `SEM-RATE`     | Rate limiter schedule and phase stop          |
| `SEM-LAT`      | Latency metrics, histograms, load, partitions |
| `SEM-VER`      | Delivery stamp format and verifier window     |
| `SEM-MSG`      | Keys, headers, payloads, probes, pause/resume |
| `SEM-STAT`     | Counters, `reset-stats`, `stop-all`, faults   |
| `SEM-ERR`      | HTTP error mapping and capability refusal     |

## Rate limiter

- **SEM-RATE-01:** All producer tasks within one driver process share a single rate-limiter schedule
  governing the aggregate `publishRate` (`opsPerSec`), which must be a finite floating-point number
  strictly greater than `0`.
- **SEM-RATE-02:** Slot spacing is computed in nanoseconds as `intervalNs = round(1_000_000_000.0 /
  opsPerSec)` using half-up rounding to the nearest `int64` (`Math.round`).
- **SEM-RATE-03:** Each schedule anchors its monotonic start timestamp `startNs` lazily: the first
  thread to initialize an unstarted schedule through compare-and-set establishes `startNs`,
  regardless of the slot index it acquired. Slot `k` (`k = 0, 1, 2, ...`) has
  `intendedSendTime = startNs + k * intervalNs`.
- **SEM-RATE-04:** Late slots (`intendedSendTime <= nowNs`) must never be skipped or re-anchored to
  `nowNs`; the producer proceeds immediately and preserves the original `intendedSendTime` for
  latency calculations to avoid coordinated omission ([ADR 0009](../development/adr/0009-schedule-corrected-latency.md)).
- **SEM-RATE-05:** Early slots (`intendedSendTime > nowNs`) must sleep interruptibly until the
  monotonic clock reaches `intendedSendTime`.
- **SEM-RATE-06:** `POST /adjust-publish-rate` clamps the requested `publishRate` to
  `max(publishRate, 1.0)` (whereas `POST /start-load` accepts any finite `publishRate > 0` without
  clamping to `1.0`) and atomically replaces the active schedule starting at operation index `0`:
  if a slot has already been acquired, the new schedule anchors `startNs` to the current monotonic
  time; otherwise it remains lazily unstarted. Threads that acquired a slot before the replacement
  keep that slot.
- **SEM-RATE-07:** Setting the phase to `DELIVERY_DRAIN` via `POST /set-phase` signals producer
  tasks to finish any in-flight send acquisition and exit the send loop without scheduling new
  slots, while consumers continue receiving.

## Latency metrics, histograms, and load

- **SEM-LAT-01:** All latency values are recorded in integer microseconds (`int64`). Nanosecond
  differences truncate toward zero via integer division by `1_000`; millisecond wall-clock
  differences multiply by `1_000`.
- **SEM-LAT-02:** `publishLatency` is measured on the monotonic clock as
  `(ackTimeNs - sendTimeNs) / 1_000`, where `sendTimeNs` is captured immediately before invoking the
  driver's asynchronous send call and `ackTimeNs` is captured upon successful acknowledgement.
- **SEM-LAT-03:** `publishDelayLatency` is measured on the monotonic clock as
  `(sendTimeNs - intendedSendTimeNs) / 1_000`, capturing scheduler/queueing delay before send.
- **SEM-LAT-04:** `publishScheduleLatency` is measured on the monotonic clock as
  `(ackTimeNs - intendedSendTimeNs) / 1_000` ([ADR 0009](../development/adr/0009-schedule-corrected-latency.md)).
- **SEM-LAT-05:** `endToEndLatency` is measured across wall clocks as
  `(receiveWallClockMillis - publishTimestampMillis) * 1_000`. Negative values (from cross-host
  clock skew or absent publish timestamps such as `Long.MAX_VALUE / 1000`) skip recording any
  latency sample while still incrementing `messagesReceived` and `bytesReceived`. Zero (`0`) is a
  valid sub-millisecond measurement and must be recorded.
- **SEM-LAT-06:** The four worker-level histograms use HdrHistogram precision of **4 significant value
  digits**. `publishLatency`, `publishDelayLatency`, and `publishScheduleLatency` clamp values above
  `60_000_000` µs (60 s) to `60_000_000` µs; `endToEndLatency` clamps values above `43_200_000_000`
  µs (12 h) to `43_200_000_000` µs. Failed sends must not record latency samples.
- **SEM-LAT-07:** Every latency histogram serialized on the wire is encoded as base64 without padding
  or whitespace requirements beyond standard base64 over an **HdrHistogram V2 compressed** byte
  buffer (`encodeIntoCompressedByteBuffer`).
- **SEM-LAT-08:** `GET /period-stats` drains and resets the interval views of the four worker-level
  histograms covering samples recorded since the previous `GET /period-stats` or `POST /reset-stats`.
- **SEM-LAT-09:** `GET /cumulative-latencies` drains and resets the cumulative views of the four
  worker-level histograms covering samples recorded since the previous `GET /cumulative-latencies` or
  `POST /reset-stats`. Polling `GET /period-stats` must not clear the cumulative view, and polling
  `GET /cumulative-latencies` must not clear the interval view.
- **SEM-LAT-10:** When `partitionTelemetry` is enabled: per-partition `publishLatency` and
  `endToEndLatency` histograms use **1 significant value digit** and clamp to `[0, 60_000_000]` µs
  (skipping negative end-to-end samples while counting `messagesReceived`); messages with `partition
  < 0` (`-1`, unknown partition) omit per-partition metrics; `GET /period-stats` emits and resets
  only partitions with `messagesSent > 0 || messagesReceived > 0` during that period; and queued
  rebalance events (`ASSIGNED`, `REVOKED`, `LOST`) are capped at `1_000` per reporting period, with
  overflow increments reported in `droppedRebalances` and reset on each `GET /period-stats`.
- **SEM-LAT-11:** `PeriodStats.load` samples interval process load since the previous `GET
  /period-stats` (or process start for the first period): `cpu = min(1.0, deltaCpuNanos /
  (deltaWallNanos * availableCores))`; on runtimes with stop-the-world GC, `gc = min(1.0,
  deltaGcMillis * 1_000_000.0 / deltaWallNanos)`, whereas runtimes without GC pauses omit `gc` or
  send `null`. If `deltaWallNanos <= 0` or CPU metrics are unavailable, `load` itself is `null` or
  omitted.

## Delivery stamp and verification window

When `verifyDelivery` is `true`, each produced message carries a 20-byte header overwritten at the
start of the payload bytes (preserving total payload length):

| Offset (bytes) | Length (bytes) |    Type    |                Value / Meaning                |
|----------------|----------------|------------|-----------------------------------------------|
| `0..3`         | `4`            | `int32` BE | Magic constant `0x4F4D4256` (`"OMBV"`)        |
| `4..11`        | `8`            | `int64` BE | Random per-producer identifier (`producerId`) |
| `12..19`       | `8`            | `int64` BE | Per-producer `0`-based `sequence` number      |

- **SEM-VER-01:** If `verifyDelivery` is `true` on `POST /start-load`, every entry in `payloadData`
  must have length `>= 20` bytes; otherwise the driver must reject the request with HTTP `400`
  (`invalid_request`) before starting load.
- **SEM-VER-02:** Each producer task picks a 64-bit random `producerId` (colliding across workers
  must be negligibly likely) and assigns consecutive `sequence` numbers `0, 1, 2, ...` to each
  stamped message it builds.
- **SEM-VER-03:** Stamping clones the selected payload template (without mutating shared templates)
  and overwrites bytes `0..19` in big-endian byte order with `0x4F4D4256`, `producerId`, and
  `sequence`, keeping the payload length unchanged.
- **SEM-VER-04:** `verifiedSent` increments by `1` only upon successful acknowledgement of a stamped
  send—never on send submission, failed sends, or readiness probes.
- **SEM-VER-05:** On consumption when `verifyDelivery` is `true`, payloads shorter than `20` bytes
  or whose leading 4 big-endian bytes differ from `0x4F4D4256` are skipped by delivery verification
  while still counting toward `messagesReceived` and `bytesReceived`.
- **SEM-VER-06:** Sequence verification state is keyed by `(topic, subscription)` and shared across
  all consumers assigned to that `(topic, subscription)` in the driver process, tracking an
  independent sliding window per `producerId`.
- **SEM-VER-07:** Each `(producerId)` sequence window maintains a sliding bitset of size `65_536`
  (`2^16`) starting at `base` (initially `0`) and tracking `highest` (initially `-1`), thread-safe
  per window:
  1. If `sequence < base`, classify as `DUPLICATE`.
  2. If `sequence - base >= 65_536`, advance `base` to `sequence - 65_536 + 1`, clearing the bitset
     slots of all evicted sequence numbers (or clearing the entire bitset if shifting by `>= 65_536`).
  3. Inspect bit `sequence & 65_535`: if already set, classify as `DUPLICATE`; otherwise set the bit.
  4. For a newly set bit, if `sequence < highest`, classify as `NEW_OUT_OF_ORDER`; otherwise set
     `highest = sequence` and classify as `NEW`.
- **SEM-VER-08:** Each classified message increments the verification counters: `DUPLICATE`
  increments `duplicated`; `NEW` increments `delivered`; and `NEW_OUT_OF_ORDER` increments both
  `delivered` and `outOfOrder`. The window lock covers classification only; the counters are
  updated and read independently, so a concurrent `GET /counters-stats` may observe one increment
  of a `NEW_OUT_OF_ORDER` message without the other.

## Message generation, probes, and consumer flow control

- **SEM-MSG-01:** With `keyDistributorType: NO_KEY`, messages are sent without a key (`null` /
  absent).
- **SEM-MSG-02:** `KEY_ROUND_ROBIN` and `RANDOM_NANO` select from a pre-generated pool of `10_000`
  keys, each formed by base64url-encoding `7` random bytes without padding (10 ASCII characters).
  `KEY_ROUND_ROBIN` advances per producer modulo `10_000`; `RANDOM_NANO` selects uniformly at random
  from `[0, 10_000)` per message.
- **SEM-MSG-03:** `ZIPFIAN` builds a shared immutable Vose alias table over keys `"zipf-0"` ..
  `"zipf-(keys - 1)"` with relative weights `(i + 1)^(-exponent)`. `keyDistribution` defaults to
  `keys = 10_000`, `exponent = 0.99`; valid configurations require `1 <= keys <= 1_000_000` and
  finite `exponent >= 0`.
- **SEM-MSG-04:** When `headers` (`count >= 1`, `valueSize >= 0`) is non-null on `POST /start-load`,
  the driver pre-generates `64` immutable header maps before starting sends. Map keys are `"omb_h0"`
  .. `"omb_h(count - 1)"`, and each value is `valueSize` random ASCII alphanumeric bytes
  (`[0-9A-Za-z]`). Each producer cycles through the `64` maps in send order (`sentIndex mod 64`).
- **SEM-MSG-05:** `payloadData` must contain at least one template (`length >= 1`). When
  `payloadWeights` is `null` or omitted, each message chooses a template uniformly at random. When
  `payloadWeights` is provided, its length must equal `payloadData.length`, every weight must be
  `>= 0`, and the weights must sum to a positive signed 32-bit integer `totalWeight > 0`. Sampling
  picks a uniform random integer `ticket` in `[0, totalWeight)` and selects the first bucket `i`
  where `ticket < cumulativeWeights[i]` (zero-weight buckets are never selected).
- **SEM-MSG-06:** `POST /create-topics` generates `numberOfTopics` topic names using index `i` in
  `[0, numberOfTopics)` formatted as `<topicNamePrefix>-<7-digit zero-padded i>-<7 random chars
  from [a-zA-Z0-9_-]>` and returns the created names in index order.
- **SEM-MSG-07:** `POST /probe-producers` sends one probe message per created producer with key
  `"key"` and a 10-byte zero-filled payload (`byte[10]`), waiting until every probe acknowledges
  (default timeout `60` seconds). A successful probe increments only `totalMessagesSent`—it must not
  increment interval `messagesSent`, `bytesSent`, `verifiedSent`, or record any latency sample. Any
  probe failure or timeout fails the request and cancels outstanding probes.
- **SEM-MSG-08:** `POST /pause-consumers` sets the consumer pause flag so consumer callbacks block
  after recording the already-arrived message before returning control to the broker client,
  applying backpressure until `POST /resume-consumers` or `POST /stop-all` unblocks them.
- **SEM-MSG-09:** `POST /start-load` creates `1` producer task per created producer handle (in
  topic/producer order) and may only run once per initialized driver lifecycle; calling
  `POST /start-load` a second time before `POST /stop-all` must fail.

## Counters, `reset-stats`, and `stop-all`

|                                    Metric / Field                                     |  `GET /period-stats`  | `GET /cumulative-latencies` |                        `GET /counters-stats`                        | `POST /reset-stats` | `POST /stop-all` (clean) |
|---------------------------------------------------------------------------------------|-----------------------|-----------------------------|---------------------------------------------------------------------|---------------------|--------------------------|
| `messagesSent`, `messageSendErrors`, `bytesSent`, `messagesReceived`, `bytesReceived` | Returned & reset      | Unchanged                   | Not included                                                        | **Preserved**       | Reset to `0`             |
| `totalMessagesSent`, `totalMessageSendErrors`, `totalMessagesReceived`                | Returned (cumulative) | Unchanged                   | Returned as `messagesSent`, `messageSendErrors`, `messagesReceived` | **Preserved**       | Reset to `0`             |
| `verifiedSent`, `delivered`, `duplicated`, `outOfOrder`                               | Not included          | Unchanged                   | Returned (cumulative)                                               | **Preserved**       | Reset to `0`             |
| 4 interval latency histograms                                                         | Returned & reset      | Unchanged                   | Unchanged                                                           | Reset               | Reset                    |
| 4 cumulative latency histograms                                                       | Unchanged             | Returned & reset            | Unchanged                                                           | Reset               | Reset                    |
| `partitions`, `rebalances`, `droppedRebalances`                                       | Returned & reset      | Unchanged                   | Unchanged                                                           | Cleared             | Cleared                  |
| `sendErrorReasons` (`lastSendError`)                                                  | Returned & **kept**   | Unchanged                   | Unchanged                                                           | Cleared             | Cleared                  |

- **SEM-STAT-01:** `GET /period-stats` reads and resets the interval counters (`messagesSent`,
  `messageSendErrors`, `bytesSent`, `messagesReceived`, `bytesReceived`) independently, not as one
  atomic snapshot: a send completing during the read may land its message count and its byte count
  in different periods. It also drains and resets the 4 interval histograms, drains and resets
  `partitions`, `rebalances`, and `droppedRebalances`, and updates the interval CPU/GC load
  baseline.
- **SEM-STAT-02:** `totalMessagesSent`, `totalMessageSendErrors`, `totalMessagesReceived` (also
  exposed as `messagesSent`, `messageSendErrors`, `messagesReceived` by `GET /counters-stats`), and
  the delivery verification totals (`verifiedSent`, `delivered`, `duplicated`, `outOfOrder`) are
  monotonic run totals unaffected by `GET /period-stats` and `POST /reset-stats`.
- **SEM-STAT-03:** On a send failure reported through the returned send future (other than a
  readiness probe, which fails `/probe-producers` directly), `messageSendErrors` and
  `totalMessageSendErrors` increment by `1`, no latency sample is recorded, and the error
  description is retained so `PeriodStats.sendErrorReasons` continues reporting it until cleared by
  `POST /reset-stats` or `POST /stop-all`. An exception
  thrown synchronously by `sendAsync` is not a counted send failure: it fails the producer task as
  described in SEM-STAT-06.
- **SEM-STAT-04:** `POST /reset-stats` resets both interval and cumulative latency histograms,
  clears partition telemetry and queued/dropped rebalances, and clears `sendErrorReasons`. It must
  preserve all message counters (`messagesSent`, `messageSendErrors`, `bytesSent`,
  `messagesReceived`, `bytesReceived`, `total*`, and delivery counters).
- **SEM-STAT-05:** `POST /stop-all` stops producer tasks, seals the callback gate (unblocking paused
  consumers and preventing late callbacks from mutating metrics), cancels active tasks, closes
  producers, consumers, and driver resources, waits for in-flight creations and callbacks to quiesce,
  and—if and only if cleanup finishes cleanly without errors or timeouts—resets all counters,
  latencies, partition telemetry, and error reasons. Calling `POST /stop-all` when no driver is
  initialized succeeds with `200`.
- **SEM-STAT-06:** Unhandled exceptions thrown by background producer tasks or consumer callbacks
  must be latched onto the active run and fail every subsequent stats request
  (`GET /period-stats`, `GET /cumulative-latencies`, `GET /counters-stats`, `POST /reset-stats`).
  `POST /stop-all` reports the latched fault only if no earlier request already reported it;
  cleanup failures still fail `POST /stop-all`.

## Error status rules and capability refusal

- **SEM-ERR-01:** Return HTTP `400` (`kind: invalid_request`) for invalid caller inputs, including
  malformed JSON or YAML, missing or out-of-range fields, invalid driver configuration,
  `payloadWeights` / `payloadData` length mismatches, `verifyDelivery` payloads shorter than `20`
  bytes, or invalid `keyDistribution` / `headers` parameters. Supervisors treat all `4xx` responses
  except `408` and `429` as permanent rejections without retrying.
- **SEM-ERR-02:** Return HTTP `400` (`kind: unsupported`) whenever a workload requests an
  unsupported driver capability rather than silently ignoring it:
  - `headers != null` on `POST /start-load` when `capabilities.headers` is `false`.
  - `partitionTelemetry: true` on `POST /create-consumers` or `POST /start-load` when
    `capabilities.partitionTelemetry` is `false`.
  - `sharedSubscriptions: true` or duplicate `(topic, subscription)` pairs in
    `topicsSubscriptions` on `POST /create-consumers` when `capabilities.sharedSubscriptions` is
    `false`.
- **SEM-ERR-03:** Return HTTP `500` (`kind: internal`) for broker operational failures, lifecycle
  timeouts (probes, resource closing, callback quiescence), invalid lifecycle state transitions
  (such as `POST /create-topics` before initialization or a second `POST /start-load`), or latched
  background task failures.
- **SEM-ERR-04:** Return HTTP `401` (`WWW-Authenticate: Bearer`) when the bearer token is missing or
  does not match `--token-file`, and HTTP `415` when a `POST` request omits or uses a media type
  other than `application/json` (or `application/yaml` for `POST /initialize-driver`).
- **SEM-ERR-05:** HTTP `400` and `500` responses must carry a JSON body matching
  `ErrorResponse` (`{"kind": "<kind>", "message": "<text>"}` where `kind` is `invalid_request`,
  `unsupported`, or `internal`) without language/runtime exception class names.
- **SEM-ERR-06:** The `capabilities` flags reported by post-init `GET /info` must match the exact
  capability checks enforced on `POST /create-consumers` and `POST /start-load`.

