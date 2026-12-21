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

# Driver process protocol

The driver process protocol is the HTTP/1.1 loopback contract between the Java worker supervisor and
a driver executable ([ADR 0023](../development/adr/0023-language-neutral-driver-protocol.md)). Its
machine-readable schema is the [OpenAPI 3.1 specification](driver-protocol.yaml), backed by golden
JSON fixtures in `sdk/java/worker-protocol/src/test/resources/golden/driver-protocol/` (released as the
`fixtures` classifier of `io.github.mihkels.omb:worker-protocol`), and its
hot-loop and measurement rules are defined in the normative
[driver protocol semantics](driver-protocol-semantics.md).

!!! note "Implementation status"
This page specifies the target protocol v1 contract from
[ADR 0023](../development/adr/0023-language-neutral-driver-protocol.md) (currently `Proposed`).
The protocol is implemented, including bundles that declare a `command` (descriptor version 2). The
Java drivers in this repository still use descriptor version 1 until
[#631](https://github.com/mihkels/open-messaging-benchmark/issues/631) moves them.

```text
coordinator ──worker API (HTTP/2 / TLS)──> worker supervisor (Java)
                                              │ spawns `command` from bundle
                                              ▼ loopback HTTP/1.1 + bearer token
                                  driver executable (SDK + driver code)
```

- **Protocol version:** integer starting at `1`. The supervisor queries `GET /info` right after
  startup and refuses an unsupported `protocolVersion` before initializing the driver. A new
  optional request field keeps the version, so drivers ignore request fields they do not know.
- **Public worker API vs. driver process protocol:** `GET /health` and `POST /set-run-id` belong to
  the supervisor's public worker API and are not served by the driver child process.

## Clause identifiers

Every normative launch, handshake, and HTTP transport rule has a stable, unique clause ID of the
form `PROTO-<SECTION>-NN` with one rule per clause so conformance tests and SDK code can cite it
directly. Clause IDs are **never reused or renumbered**; retired rules remain marked deprecated
rather than having their numbers reassigned.

| Section prefix |                     Scope                      |
|----------------|------------------------------------------------|
| `PROTO-LAUNCH` | CLI flags, token/port handshake, and stdin EOF |
| `PROTO-HTTP`   | HTTP/1.1 auth, media types, and endpoint rules |

## Launch contract

Before spawning a driver process, the supervisor creates an owner-only temporary work directory
(`0700` on POSIX) containing the token file (`0600`).

### Command and arguments

The supervisor validates `command[0]` from the bundle's `plugin.yaml` as a relative path inside the
bundle directory without path or symlink traversal, sets the child process working directory to the
bundle directory, and invokes `command` with the following appended flags:

|      Flag      | Required |                                            Description                                             |
|----------------|----------|----------------------------------------------------------------------------------------------------|
| `--port-file`  | yes      | Path inside the work directory where the child writes its bound loopback port, in at most 16 bytes |
| `--token-file` | yes      | Path inside the work directory holding the 32-byte base64url bearer token                          |
| `--tag`        | zero+    | Repeated `key=value` metric tags (`run_id`, `workload`, `driver`) when run tags are present        |

- **PROTO-LAUNCH-01:** `--port-file` and `--token-file` appear at most once; a missing or repeated
  flag must fail startup with exit status `2`.
- **PROTO-LAUNCH-02:** Every protocol v1 driver executable **must accept** repeated `--tag key=value`
  flags without failing; acting on them (for example, attaching them to metrics) is optional in v1,
  so drivers that omit metrics ignore them.

### Work directory handshake

1. **PROTO-LAUNCH-03 (Read and delete the token):** the child reads the UTF-8 bearer token from
   `--token-file` (32 random bytes, base64url-encoded without padding), trims surrounding
   whitespace, rejects an empty token, and **deletes `--token-file`** immediately after reading it
   so the secret does not stay on disk.
2. **PROTO-LAUNCH-04 (Bind loopback):** the child opens an HTTP/1.1 server bound strictly to
   `127.0.0.1` on an ephemeral port (`port 0`).
3. **PROTO-LAUNCH-05 (Write the port atomically):** the child writes the decimal ASCII port number
   to a sibling temporary file (such as `port.tmp`) and atomically renames it onto `--port-file`.
   The supervisor polls for `--port-file` up to the startup timeout (`120` seconds by default,
   configured via `omb.driver.startupTimeoutSeconds`) and fails the launch when the file does not
   hold a port number from `1` to `65535`.

### Environment variables

- **Always set:** `OMB_LOG_DIR`, the absolute path of the supervisor's log directory, and
  `OMB_JAVA_HOME`.
- **Forwarded when set:** `OMB_LOG_FORMAT` and `OMB_DRIVER_JVM_OPTS`.
- **Removed:** `CLASSPATH` and `OMB_WORKER_TOKEN` are stripped from the child environment so the
  driver cannot inherit host classpath entries or the public worker API token.

### Lifetime and exit codes

- **PROTO-LAUNCH-06 (Stdin EOF means exit):** the supervisor keeps standard input connected as a
  pipe (`PIPE`) and never writes to it. When standard input reaches `EOF` (because the supervisor
  closed it or died), the driver process must run an orderly shutdown (closing its HTTP server and
  driver resources) and exit with status `0` promptly.
- **Supervisor escalation:** during an ordinary stop (`DriverProcess.stop`), the supervisor waits up
  to `10` seconds after closing stdin, sends `SIGTERM`, waits `5` seconds, and sends `SIGKILL` if
  the child is still alive (or force-kills it immediately if the stop wait is interrupted). During
  best-effort supervisor JVM shutdown (`DriverProcess.stopOnShutdown`), the supervisor waits `5`
  seconds after closing stdin before sending `SIGKILL`, so drivers should keep cleanup well under
  `5` seconds when possible.
- **Exit codes:** `0` for normal exit (including stdin EOF), `2` for invalid or missing CLI launch
  flags, and non-zero for fatal startup failures.

## Transport, auth, and errors

- **Transport:** plain `HTTP/1.1` over `127.0.0.1:<port>`. TLS and HTTP/2 remain on the
  coordinator-to-supervisor leg.
- **PROTO-HTTP-01 (Authentication):** every endpoint requires `Authorization: Bearer <token>`
  matching the token from `--token-file` in constant time. Missing or invalid tokens return `401`
  with `WWW-Authenticate: Bearer`.
- **PROTO-HTTP-02 (`Content-Type` on `POST`):** every `POST` request must use
  `Content-Type: application/json` (or `application/yaml` for `POST /initialize-driver`); other
  media types return `415`.
- **Request size:** a driver process should accept request bodies of up to 256 MiB, because payload
  templates travel base64-encoded in `POST /start-load`. The Rust and Go SDKs reject larger bodies.
- **Error body:** `400` and `500` responses return JSON `{"kind": "<kind>", "message": "<text>"}`
  without Java class names:
  - `invalid_request` (`400`): malformed JSON/YAML, a `null` body, missing required fields, or
    invalid driver configuration.
  - `unsupported` (`400`): workload requests a capability the driver does not support (for example
    headers, partition telemetry, or shared subscriptions).
  - `internal` (`500`): operational broker failure or unexpected driver error.

## Endpoints

| Method |          Path           |       Request body       |   Response (`200`)    |                    Notes                    |
|--------|-------------------------|--------------------------|-----------------------|---------------------------------------------|
| `GET`  | `/info`                 | —                        | `DriverInfo` JSON     | Queried before and after init; kept on stop |
| `POST` | `/initialize-driver`    | Driver YAML              | Empty                 | Relative paths resolve from bundle `cwd`    |
| `POST` | `/set-phase`            | `RunPhase` JSON          | Empty                 | `WARMUP` .. `DELIVERY_DRAIN`                |
| `POST` | `/create-topics`        | `TopicsInfo` JSON        | `string[]` JSON       | Returns created topic names                 |
| `POST` | `/create-producers`     | `string[]` JSON          | Empty                 | One producer per topic entry                |
| `POST` | `/probe-producers`      | Empty (`json`)           | Empty                 | Sends readiness probe per producer          |
| `POST` | `/create-consumers`     | `ConsumerAssignment`     | Empty                 | Ready to receive upon `200`                 |
| `POST` | `/pause-consumers`      | Empty (`json`)           | Empty                 | Pauses delivery on all consumers            |
| `POST` | `/resume-consumers`     | Empty (`json`)           | Empty                 | Resumes delivery on all consumers           |
| `POST` | `/start-load`           | `ProducerWorkAssignment` | Empty                 | Starts rate-controlled send loops           |
| `POST` | `/adjust-publish-rate`  | Number JSON              | Empty                 | Updates aggregate driver publish rate       |
| `POST` | `/stop-all`             | Empty (`json`)           | Empty                 | Closes producers, consumers, driver         |
| `GET`  | `/period-stats`         | —                        | `PeriodStats` JSON    | Interval stats; resets interval window      |
| `GET`  | `/cumulative-latencies` | —                        | `CumulativeLatencies` | Histograms since previous call or reset     |
| `GET`  | `/counters-stats`       | —                        | `CountersStats` JSON  | Monotonic run totals                        |
| `POST` | `/reset-stats`          | Empty (`json`)           | Empty                 | Resets interval and cumulative histograms   |
| `GET`  | `/metrics`              | —                        | Prometheus text       | Optional in v1; `404` tolerated             |

### `GET /info` lifecycle

- **PROTO-HTTP-03:** `GET /info` follows two lifecycle states:
  1. **Pre-init (right after startup):** `client` and `capabilities` are `null` or omitted;
     `protocolVersion`, `sdk`, and `runtime` are populated so the supervisor can check protocol
     compatibility before sending configuration.
  2. **Post-init (after `POST /initialize-driver`):** `client` (for example `"kafka-clients 4.0.0"`
     or `"librdkafka 2.16.0"`) and `capabilities` (`headers`, `partitionTelemetry`,
     `sharedSubscriptions`) reflect the initialized driver and configuration. Both remain available
     after `POST /stop-all` until the process exits. If `POST /stop-all` fails or times out, the
     supervisor does not treat `GET /info` as proof of cleanup and retires the child process
     (closing stdin, escalating if needed, and confirming exit) before starting another driver.

### Initialization and metrics

- **PROTO-HTTP-04:** `POST /initialize-driver` accepts the raw driver configuration YAML inline in
  the request body and resolves any relative paths (such as keystore paths) from
  the bundle working directory (`cwd`).
- **PROTO-HTTP-05:** `GET /metrics` is optional in protocol v1: when implemented, it returns
  Prometheus text exposition metrics with status `200`; otherwise it returns `404`, which the
  supervisor tolerates.

### Histograms and `load.gc`

- **PROTO-HTTP-06:** `GET /period-stats` and `GET /cumulative-latencies` consume and reset their
  respective measurement window on read and are not replayable (if a response is lost in transit,
  the supervisor treats the poll as failed rather than retrying for the same window). All latency
  histograms (`publishLatency`, `publishDelayLatency`, `publishScheduleLatency`, `endToEndLatency`,
  and per-partition histograms) are serialized as base64-encoded **HdrHistogram V2 compressed**
  byte buffers (`Histogram.encodeIntoCompressedByteBuffer`). `PeriodStats.load.gc` is optional and
  nullable so runtimes without stop-the-world garbage collection omit it or send `null`.

