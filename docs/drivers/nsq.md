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

# NSQ

The NSQ driver benchmarks [NSQ](https://nsq.io/). Producers publish to one `nsqd` over TCP, consumers discover
`nsqd` through `nsqlookupd` and read from a channel. Each benchmark topic is an NSQ topic and each subscription is an
NSQ channel. It uses the `com.github.brainlag:nsq-client` library (1.0.0.RC4).

|          Item          |                                                                              Value                                                                              |
|------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Plugin ID              | `nsq`                                                                                                                                                           |
| Module                 | `driver-nsq`                                                                                                                                                    |
| `driverClass`          | `io.github.mihkels.omb.driver.nsq.NsqBenchmarkDriver`                                                                                                           |
| Example config shipped | `drivers/java/nsq/configuration/nsq.yaml` (`nsqd` and `nsqlookupd` on `localhost`)                                                                                            |
| Tested broker          | `nsqio/nsq:v1.3.0` (Compose stack `nsq`, NSQ 1.3.0 with `nsqlookupd` and one `nsqd`)                                                                            |
| Regression cases       | `nsq-contract` (nsqd publish, consumer discovery via nsqlookupd), `nsq-fanout` (2 topics x 2 channels)                                                          |
| Known limitations      | Partitions and keys are ignored; one `nsqd` for publishing; `nsqdHost` must identify the same daemon on HTTP and TCP; messages carry an 8-byte send-time prefix |

## Local Docker Compose

With the [shared local prerequisites](index.md#shared-prerequisites), run from the repository root:

```bash
e2e-tests/compose/run-e2e.sh --stacks nsq --cases nsq-contract
```

This starts nsqd, nsqlookupd and the benchmark containers, waits for readiness and runs the one-minute,
200 messages/s contract. The supplied config uses service names for publish and lookup connections.
Open `e2e-tests/target/e2e-reports/latest/index.html`; the result is in
`cases/nsq-contract/result.json`. Containers and volumes are removed afterward.

## Local kind cluster

Complete the [kind setup](index.md#shared-prerequisites), then:

```bash
mise run k8s:cluster
mise run k8s:run nsq nsq-contract
```

The brokers, workers and coordinator run in `omb-nsq`. Results and logs are saved in
`e2e-tests/target/k8s/nsq-contract/`; the namespace is removed after the run. See
[results, troubleshooting and cleanup](index.md#results-troubleshooting-and-cleanup) to inspect a
retained run or remove the cluster.

## Prerequisites and broker setup

The driver uses three ports, all configurable:

|         Port         |                            Used for                             |             Configurable             |
|----------------------|-----------------------------------------------------------------|--------------------------------------|
| nsqd TCP 4150        | Publishing (`PUB`) from every producer                          | Yes, `nsqdTcpPort` (default 4150)    |
| nsqd HTTP 4151       | Creating topics before the run (`POST /topic/create?topic=...`) | Yes, `nsqdHttpPort` (default 4151)   |
| nsqlookupd HTTP 4161 | Consumer discovery of `nsqd` instances for a topic              | Yes, `lookupHttpPort` (default 4161) |

In addition:

- `nsqd` must register with `nsqlookupd` (`--lookupd-tcp-address`) so that consumers can find it.
- The address `nsqd` announces to `nsqlookupd` (`--broadcast-address`, default the host name) must be reachable from
  the workers on port 4150. Consumers connect to that announced address, not to `nsqdHost`.
- `nsqdHost:nsqdHttpPort` and `nsqdHost:nsqdTcpPort` must reach the same single publishing daemon. Consumers read its
  advertised identity from the `nsqd` HTTP `/info` endpoint and wait for `nsqlookupd` to discover it.

The regression suite starts NSQ from
[`e2e-tests/compose/stacks/nsq.yaml`](https://github.com/mihkels/open-messaging-benchmark/blob/main/e2e-tests/compose/stacks/nsq.yaml),
where `nsqd` announces `--broadcast-address=nsqd`. For a benchmark running on the Docker host, announce `localhost`
instead and publish the ports:

```bash
docker network create nsq
docker run -d --name nsqlookupd --network nsq -p 4160:4160 -p 4161:4161 nsqio/nsq:v1.3.0 /nsqlookupd
docker run -d --name nsqd --network nsq -p 4150:4150 -p 4151:4151 nsqio/nsq:v1.3.0 \
  /nsqd --broadcast-address=localhost --lookupd-tcp-address=nsqlookupd:4160 --data-path=/tmp
```

The image is multi-arch and runs natively on Apple Silicon.

## Minimal configuration and benchmark command

The shipped `drivers/java/nsq/configuration/nsq.yaml`:

```yaml
name: Nsq
driverClass: io.github.mihkels.omb.driver.nsq.NsqBenchmarkDriver

nsqdHost: localhost
nsqdHttpPort: 4151
nsqdTcpPort: 4150
lookupHttpPort: 4161
lookupHost: localhost
```

Set `nsqdHost` to the `nsqd` host and `lookupHost` to the `nsqlookupd` host. Change `nsqdHttpPort` only if `nsqd`
listens for HTTP on a non-default port (`--http-address`).

Run a local-mode benchmark from the repository root (after `package/build-dist.sh`) or from `/benchmark`
in the container image:

```bash
bin/benchmark --drivers drivers/java/nsq/configuration/nsq.yaml workloads/1-topic-1-partition-1kb.yaml
```

Host names depend on where the benchmark runs:

- Source checkout or distribution on the Docker host with the commands above: `localhost` works.
- Benchmark inside a container: `localhost` is the container itself; use host names the container can resolve, and
  make `nsqd` broadcast an address the container can reach.
- Compose regression suite: [`e2e-tests/compose/drivers/nsq.yaml`](https://github.com/mihkels/open-messaging-benchmark/blob/main/e2e-tests/compose/drivers/nsq.yaml)
  uses `nsqdHost: nsqd` and `lookupHost: nsqlookupd`.

For remote workers add `--workers` or `--workers-file`; see [Distributed runs](../getting-started/distributed-runs.md).
Install the plugin bundle on every worker, see [Runtime and plugins](../reference/runtime-and-plugins.md), and
[Using your broker](../getting-started/using-your-broker.md) for adapting a shipped configuration.

## Configuration reference

All keys are read by `NsqConfig`. Unknown keys are ignored.

|       Key        |  Type  | Default  |                                             Description                                              |
|------------------|--------|----------|------------------------------------------------------------------------------------------------------|
| `nsqdHost`       | string | required | Host of the `nsqd` that producers publish to (TCP) and that topics are created on (HTTP).            |
| `nsqdHttpPort`   | int    | `4151`   | `nsqd` HTTP port used for topic creation. Must be from 1 to 65535; other values fail initialization. |
| `nsqdTcpPort`    | int    | `4150`   | `nsqd` TCP port producers publish to. Must be from 1 to 65535.                                       |
| `lookupHost`     | string | required | Host of `nsqlookupd`; consumers query its HTTP API.                                                  |
| `lookupHttpPort` | int    | `4161`   | `nsqlookupd` HTTP port. Must be from 1 to 65535.                                                     |

There are no pass-through client properties. The consumer uses the
[nsq-client library](https://github.com/brainlag/JavaNSQClient) defaults, including 200 messages per batch; the
driver bounds consumer readiness to 30 seconds and each discovery HTTP request to three seconds.

## Semantics

**Topics and partitions.** Topic names start with `Nsq-Benchmark` followed by an index and a random suffix.
`createTopic` sends `POST /topic/create?topic=<topic>` to `http://<nsqdHost>:<nsqdHttpPort>` and fails on any
response other than HTTP 200. Creating the topic up front makes `nsqd` register it with `nsqlookupd` before consumers
look it up; otherwise consumers would only find it at their next periodic lookup. NSQ has no partitions;
`partitionsPerTopic` is accepted, logged as ignored, and has no effect.

**Producers.** Each producer has its own NSQ producer connected to `nsqdHost:nsqdTcpPort`. A send is handed to a virtual-thread executor
that performs a blocking publish; up to 1000 sends per producer can be outstanding, after which `sendAsync` waits.
The send completes after the publish call returns. The driver owns a copy of the message bytes, so caller buffers may
be reused after completion or cancellation. Keys are ignored.

**Publish errors.** Exceptions and timeouts reported by the NSQ client, interrupted capacity waits, executor rejection
and producer shutdown complete sends exceptionally. They are counted as publish errors rather than successful sends.

**Subscriptions and consumers.** Each consumer queries `nsqlookupd` at `lookupHost:lookupHttpPort` for the topic and connects
to the announced `nsqd` instances. The benchmark subscription name is used as the NSQ channel. Consumers of the same
channel share messages; each channel receives a copy of every message in the topic, so multiple subscriptions per
topic work. Consumer creation waits until the publishing daemon appears in discovery, every node in the discovery
snapshot has acknowledged the actual consumer connection's `SUB`, and its `RDY` command has been sent. A rejected
`SUB` fails creation; empty discovery, unavailable nodes or a missing acknowledgement time out after 30 seconds.
Cancellation closes partial connections, including those still being established. Once ready, consumers recheck
discovery every minute; an empty result retains healthy connections, and changed nodes are reconnected. Cancelling a
batch requests abandonment without waiting for connection cleanup; its creation-quiescence barrier tracks late
connections, callbacks, scheduled work and scoped-channel closure, and reports cleanup failures. The barrier may
remain pending if client code does not stop, so callers should use a bounded wait.

**Acknowledgement.** Each message is finished (`FIN`) after the benchmark callback returns. The client requeues a
message if its callback executor rejects delivery; a callback that throws does not send `FIN`.

**End-to-end latency.** The producer puts its send time, 8 bytes big-endian epoch milliseconds, in front of each
payload, so every message is 8 bytes larger on the wire than `messageSize`. The consumer reads the send time,
strips it, and hands the original payload to the benchmark, so reported sizes and `verifyDelivery` are unchanged.
Latency covers the full path from producer to consumer and depends on synchronised worker clocks. The timestamp
`nsqd` assigns on receipt is not used, since it would leave out the producer-to-`nsqd` leg. A message shorter than
8 bytes, which no benchmark producer sends, is counted but gives no latency sample. See
[Latency and backlog](../methodology/latency-and-backlog.md).

**Durability.** Messages are held in `nsqd` memory and written to disk (`--data-path`) when the in-memory queue is
full, according to `nsqd` settings. The driver does not change this.

**Cleanup.** Each producer closes its client and executor and fails its pending sends. Each consumer sends `CLS`,
waits up to 15 seconds for running callbacks to finish and send `FIN`, and closes its connections. Consumer close
waits at most 30 seconds; connection, `CLS` timeout and drain failures are reported, and cleanup can continue after a timeout.
Calling consumer `close()` from its own callback is rejected to avoid a deadlock; retry from another thread after
the callback returns. The driver owns the shared consumer I/O event loop and HTTP client, cancels unfinished consumer
creations, and closes those shared resources after the handles. Topics and channels are not deleted after a run. Remove
them through the `nsqd` HTTP API
(`/topic/delete`) or by restarting a disposable `nsqd`.

**Workload features.** Multiple topics, multiple subscriptions per topic and multiple consumers per subscription
work. Partition counts and keys are ignored. For backlog workloads (`consumerBacklogSizeGB`) the framework blocks the
consumer callback; messages accumulate in the channel on `nsqd`. See [Workloads](../guides/workloads.md).

## Tuning examples

The driver exposes no throughput settings: per-producer concurrency (1000 outstanding sends) and the consumer's
max-in-flight are fixed by the driver and the client library. Parallelism comes from the workload, through more
topics, more producers per topic and more consumers per subscription; see [Workloads](../guides/workloads.md).

A non-default `nsqd` HTTP port:

```yaml
nsqdHost: nsqd-1.example.com
nsqdHttpPort: 14151
lookupHost: nsqlookupd-1.example.com
```

All producers publish to the single `nsqdHost`, so an NSQ deployment with several `nsqd` instances is only partly
exercised: consumers will connect to every `nsqd` that `nsqlookupd` returns, but publishing goes to one. Take this
into account when comparing with other systems; see [Fair comparisons](../methodology/fair-comparisons.md).

## Troubleshooting and verification

Run the NSQ regression cases (Docker required, see the
[Compose suite README](https://github.com/mihkels/open-messaging-benchmark/blob/main/e2e-tests/compose/README.md)):

```bash
e2e-tests/compose/run-e2e.sh --stacks nsq
e2e-tests/compose/run-e2e.sh --cases nsq-contract,nsq-fanout
```

A passing case is a functional check at a low rate, not a performance result.

Common problems:

- `Failed to create NSQ topic <topic>: HTTP <code>` or a connection error during topic creation: `nsqdHost` or
  `nsqdHttpPort` does not point to the `nsqd` HTTP API.
- `<port key> must be between 1 and 65535`: invalid `nsqdHttpPort`, `nsqdTcpPort` or `lookupHttpPort` in the driver file.
- Messages are published but nothing is consumed: consumers cannot reach the address `nsqd` announced to
  `nsqlookupd` (check `--broadcast-address`), `nsqd` is not registered with `nsqlookupd`, or `lookupHost` is wrong.
  `http://<lookupHost>:<lookupHttpPort>/lookup?topic=<topic>` shows what consumers receive.
- A consumer readiness timeout means discovery, publisher identity, a connection, `SUB` acknowledgement or `RDY`
  did not become ready in 30 seconds. Compare `/info` on the publishing `nsqd` with the lookup result, and check
  broadcast addresses and broker logs. A rejected `SUB` is reported immediately with the broker's error.
- Publish errors or timeouts fail the corresponding sends. Check broker connectivity and the worker's reported cause.

General advice is in [Troubleshooting](../guides/troubleshooting.md); result interpretation in
[Results](../guides/results.md).

Source and configuration files:

- Driver source: [`drivers/java/nsq/src/main/java`](https://github.com/mihkels/open-messaging-benchmark/tree/main/drivers/java/nsq/src/main/java/io/github/mihkels/omb/driver/nsq)
- Shipped config: [`drivers/java/nsq/configuration/nsq.yaml`](https://github.com/mihkels/open-messaging-benchmark/blob/main/drivers/java/nsq/configuration/nsq.yaml)
- Regression config: [`e2e-tests/compose/drivers/nsq.yaml`](https://github.com/mihkels/open-messaging-benchmark/blob/main/e2e-tests/compose/drivers/nsq.yaml)
- Stack file: [`e2e-tests/compose/stacks/nsq.yaml`](https://github.com/mihkels/open-messaging-benchmark/blob/main/e2e-tests/compose/stacks/nsq.yaml)

