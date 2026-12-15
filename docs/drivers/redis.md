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

# Redis

The Redis driver benchmarks [Redis Streams](https://redis.io/docs/latest/develop/data-types/streams/). Each benchmark
topic is one stream, written with `XADD`, and each subscription is a consumer group read with `XREADGROUP` and
acknowledged with `XACK`. It uses the [Jedis](https://github.com/redis/jedis) client (8.0.2) against a single
Redis endpoint.

|          Item          |                                                                                                    Value                                                                                                    |
|------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Plugin ID              | `redis`                                                                                                                                                                                                     |
| Module                 | `driver-redis`                                                                                                                                                                                              |
| `driverClass`          | `io.github.mihkels.omb.driver.redis.RedisBenchmarkDriver`                                                                                                                                                   |
| Example config shipped | `drivers/java/redis/configuration/redis.yaml` (`127.0.0.1:6379`)                                                                                                                                                          |
| Tested broker          | `redis:7.4-alpine` (Compose stack `redis`, Redis 7.4)                                                                                                                                                       |
| Regression cases       | `redis-contract`, `redis-fanout`, `redis-random-payload`                                                                                                                                                    |
| Known limitations      | Partitions are ignored (one stream per topic); keys are stored but not used; single node only, no Cluster, Sentinel or TLS; synchronous sends; trimming can discard unread entries; streams are not deleted |

## Local Docker Compose

With the [shared local prerequisites](index.md#shared-prerequisites), run from the repository root:

```bash
e2e-tests/compose/run-e2e.sh --stacks redis --cases redis-contract
```

This starts Redis and the benchmark containers, waits for readiness and runs the one-minute,
200 messages/s Streams contract. Open `e2e-tests/target/e2e-reports/latest/index.html`; the result is
in `cases/redis-contract/result.json`. Containers and volumes are removed afterward.

## Local kind cluster

Complete the [kind setup](index.md#shared-prerequisites), then:

```bash
mise run k8s:cluster
mise run k8s:run redis redis-contract
```

The broker, workers and coordinator run in `omb-redis`. Results and logs are saved in
`e2e-tests/target/k8s/redis-contract/`; the namespace is removed after the run. See
[results, troubleshooting and cleanup](index.md#results-troubleshooting-and-cleanup) to inspect a
retained run or remove the cluster.

## Prerequisites and broker setup

The driver needs one Redis server with Streams support (Redis 5.0 or later; tested with 7.4) reachable on its TCP
port. If the server requires authentication, set `redisPass` and, for ACL authentication, `redisUser`.
The user needs the stream commands `XADD`,
`XGROUP`, `XREADGROUP` and `XACK`. Nothing has to be created in advance: the driver creates streams and consumer
groups on demand.

The regression suite starts Redis from
[`e2e-tests/compose/stacks/redis.yaml`](https://github.com/mihkels/open-messaging-benchmark/blob/main/e2e-tests/compose/stacks/redis.yaml).
A comparable local server with the same image:

```bash
docker run -d --name redis -p 6379:6379 redis:7.4-alpine
```

The image is multi-arch and runs natively on Apple Silicon. Streams live in memory, so size `maxmemory` and the host
memory for the retained entries across all streams. Approximate entry-count trimming is not a byte
limit (see [Tuning examples](#tuning-examples) below).

## Minimal configuration and benchmark command

The shipped `drivers/java/redis/configuration/redis.yaml`:

```yaml
name: Redis
driverClass: io.github.mihkels.omb.driver.redis.RedisBenchmarkDriver

redisPort: 6379
redisHost: 127.0.0.1
jedisPoolMaxTotal: 8
jedisPoolMaxIdle: 8
```

Change `redisHost` (and `redisPort`) to your server. All four keys shown are required: the driver has no defaults.

Run a local-mode benchmark from the repository root (after `package/build-dist.sh`) or from `/benchmark`
in the container image:

```bash
bin/benchmark --drivers drivers/java/redis/configuration/redis.yaml workloads/1-topic-1-partition-1kb.yaml
```

Host names depend on where the benchmark runs:

- Source checkout or distribution on the machine running the `docker run` server above: `127.0.0.1` works.
- Benchmark inside a container: `127.0.0.1` is the container itself; use a host name the container can resolve.
- Compose regression suite: [`e2e-tests/compose/drivers/redis.yaml`](https://github.com/mihkels/open-messaging-benchmark/blob/main/e2e-tests/compose/drivers/redis.yaml)
  uses the service name `redis`.

For remote workers add `--workers` or `--workers-file`; see [Distributed runs](../getting-started/distributed-runs.md).
Install the plugin bundle on every worker, see [Runtime and plugins](../reference/runtime-and-plugins.md), and
[Using your broker](../getting-started/using-your-broker.md) for adapting a shipped configuration.

## Configuration reference

All keys are read by `RedisClientConfig`. Unknown keys are ignored.

|         Key         |  Type   |   Default    |                                                           Description                                                            |
|---------------------|---------|--------------|----------------------------------------------------------------------------------------------------------------------------------|
| `redisHost`         | string  | required     | Redis host name or IP address.                                                                                                   |
| `redisPort`         | integer | required     | Redis TCP port.                                                                                                                  |
| `jedisPoolMaxTotal` | integer | pool default | Maximum connections in the producer/admin pool of one driver instance (one per worker). Consumers use a separate unbounded pool. |
| `jedisPoolMaxIdle`  | integer | pool default | Maximum idle connections kept in the producer/admin pool.                                                                        |
| `redisStreamMaxLen` | long    | `1000000`    | Approximate maximum entries per stream, applied with `XADD MAXLEN ~ N`.                                                          |
| `redisPass`         | string  | none         | Password. When unset, no authentication is sent.                                                                                 |
| `redisUser`         | string  | none         | ACL user name, used only with `redisPass`.                                                                                       |

The connection and socket timeout is fixed at 2000 ms. Other pool settings are the Apache Commons Pool defaults;
in particular a caller waits without a time limit when the pool is exhausted. There are no pass-through client
properties. See the [Jedis documentation](https://redis.io/docs/latest/develop/clients/jedis/) for client behaviour.

## Semantics

**Topics and partitions.** Topic names start with `redis-openmessaging-benchmark` followed by an index and a random
suffix. Each topic is a single stream key. `createTopic` does nothing; the stream is created by the first consumer
group creation (`MKSTREAM`) or the first `XADD`. `partitionsPerTopic` is accepted and ignored: a topic with
16 partitions is still one stream, so per-partition parallelism does not exist with this driver.

**Producers.** A send runs `XADD <stream> * payload <bytes>` on a pooled connection and completes when Redis
replies. The call is synchronous: `sendAsync` returns only after the command has completed, so a producer has at most
one send in flight. Each append applies approximate `MAXLEN ~ redisStreamMaxLen` trimming (default
1,000,000 entries). If the workload provides a key, its plain value is stored in a `key` field; it
is not used for routing, ordering or consumption.

**Subscriptions and consumers.** Each subscription is a consumer group named after the benchmark subscription,
created with `XGROUP CREATE <stream> <group> 0-0 MKSTREAM`; if it already exists (`BUSYGROUP`) it is reused. Each
consumer has a random consumer name and one thread that loops on
`XREADGROUP GROUP <group> <consumer> COUNT 100 BLOCK 1000 STREAMS <stream> >`. Consumers in the same group share the
stream's entries; every group receives every entry, so multiple subscriptions per topic work.

**Acknowledgement.** Each entry is acknowledged with `XACK` immediately after the benchmark callback. Entries that
were delivered but never acknowledged (for example when a worker stops) stay in the group's pending entries list; the
driver does not claim or redeliver them.

**End-to-end latency.** Each entry carries the producer's send time in epoch milliseconds in a `ts` field next to
`payload`, and the consumer uses it as the publish time. Latency therefore covers the full path from producer to
consumer and depends on synchronised worker clocks. The stream entry ID's time is not used: Redis takes it from the
server clock, so it would leave out the producer-to-Redis leg. An entry without a readable `ts` field is counted
but gives no latency sample. See [Latency and backlog](../methodology/latency-and-backlog.md).

**Payloads.** Payloads are written and read as bytes, including non-UTF-8 binary payloads.

**Durability.** Durability is whatever the Redis server is configured for (RDB snapshots, AOF, replication). The
driver does not wait for replication (`WAIT`) or persistence.

**Cleanup.** Producer close waits for its synchronous sends, and consumer close waits for its reader
thread with a bounded timeout. The driver owns both connection pools; handles do not close them.
Streams are trimmed during appends, but streams and consumer groups are not deleted after a run.
Remaining data stays in Redis memory until you delete the keys (for example
`redis-cli --scan --pattern 'redis-openmessaging-benchmark*'` and `DEL`, or `FLUSHDB` on a dedicated
server).

**Workload features.** Multiple topics, multiple subscriptions per topic and multiple consumers per subscription
work. Partition counts and keys are ignored. Backlog workloads (`consumerBacklogSizeGB`) are handled by the framework
blocking the consumer callback; a blocked consumer thread stops issuing `XREADGROUP`, so the backlog accumulates in
the stream. See [Workloads](../guides/workloads.md).

## Tuning examples

Pool size:

```yaml
jedisPoolMaxTotal: 64
jedisPoolMaxIdle: 64
```

These settings bound the producer/admin pool only. Blocking `XREADGROUP` calls use a separate pool
with no connection-count limit, so consumers cannot exhaust producer connections. Size the producer
pool for concurrent sends and account for consumer connections when sizing Redis client limits.

Stream retention:

```yaml
redisStreamMaxLen: 1000000
```

Trimming is approximate and can retain more entries than the configured length. It does not wait
for every consumer group to read or acknowledge entries. For backlog workloads, set the length
above the largest expected backlog per stream plus a safety margin; otherwise unread entries can
be trimmed and consumers cannot drain the expected backlog.

Password-only authentication (`requirepass`):

```yaml
redisPass: secret
```

For ACL authentication, also set `redisUser` to a user allowed to run the stream commands.

Producer concurrency is controlled by the workload (`producersPerTopic`, topics) rather than by a driver setting,
because each producer sends one command at a time. Because Redis is single-node here, partitions do not add
parallelism; compare against partitioned systems with that in mind, see
[Fair comparisons](../methodology/fair-comparisons.md).

## Troubleshooting and verification

Run the Redis regression cases (Docker required, see the
[Compose suite README](https://github.com/mihkels/open-messaging-benchmark/blob/main/e2e-tests/compose/README.md)):

```bash
e2e-tests/compose/run-e2e.sh --stacks redis
e2e-tests/compose/run-e2e.sh --cases redis-contract,redis-fanout,redis-random-payload
```

A passing case is a functional check at a low rate, not a performance result.

Common problems:

- `NullPointerException` during producer or consumer creation: `redisPort`, `jedisPoolMaxTotal` or
  `jedisPoolMaxIdle` is missing from the driver file.
- `Failed to create consumer group ...`: the consumer group could not be created, for example because the key exists
  and is not a stream, or the user lacks permission for `XGROUP`.
- `NOAUTH` or `WRONGPASS`: check `redisPass` and, for ACL authentication, `redisUser` and the
  user's stream-command permissions.
- Publishing stalls: check the producer pool capacity, Redis client limits and server load;
  consumers use a separate pool.
- `OOM command not allowed when used memory > 'maxmemory'`: approximate trimming is not a byte limit;
  reduce `redisStreamMaxLen`, delete old benchmark keys or
  raise `maxmemory`.
- High or negative-looking end-to-end latency: clock offset between the producer and consumer workers.

General advice is in [Troubleshooting](../guides/troubleshooting.md); result interpretation in
[Results](../guides/results.md).

Source and configuration files:

- Driver source: [`drivers/java/redis/src/main/java`](https://github.com/mihkels/open-messaging-benchmark/tree/main/drivers/java/redis/src/main/java/io/github/mihkels/omb/driver/redis)
- Shipped config: [`drivers/java/redis/configuration/redis.yaml`](https://github.com/mihkels/open-messaging-benchmark/blob/main/drivers/java/redis/configuration/redis.yaml)
- Regression config: [`e2e-tests/compose/drivers/redis.yaml`](https://github.com/mihkels/open-messaging-benchmark/blob/main/e2e-tests/compose/drivers/redis.yaml)
- Stack file: [`e2e-tests/compose/stacks/redis.yaml`](https://github.com/mihkels/open-messaging-benchmark/blob/main/e2e-tests/compose/stacks/redis.yaml)

