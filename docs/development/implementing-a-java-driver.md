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

# Implementing a Java driver

This guide covers writing, packaging, and testing a benchmark driver using the Java SDK
(`io.github.mihkels.omb:sdk-java`). For the language-neutral lifecycle and measurement contract, read
[Implementing a driver](implementing-a-driver.md) first.

The running example on this page is the broker-less loopback driver in
[`examples/external-driver-plugin`](https://github.com/mihkels/open-messaging-benchmark/tree/main/examples/external-driver-plugin).
The loopback driver delivers within one driver process, so it works only in local mode (no
`--workers`). To package and install a driver, see [Packaging a plugin](packaging-a-plugin.md).

## Maven setup

A Java driver targets **JDK 27** and depends on `io.github.mihkels.omb:sdk-java` in normal
**`compile` scope** (never `provided`), because descriptor v2 bundles are self-contained and copy
`sdk-java` and its runtime closure into `lib/`.

For an external plugin built outside this repository (matching
[`examples/external-driver-plugin/pom.xml`](https://github.com/mihkels/open-messaging-benchmark/blob/main/examples/external-driver-plugin/pom.xml)):

```xml
<properties>
    <maven.compiler.release>27</maven.compiler.release>
    <omb.version>0.6.0</omb.version>
</properties>

<dependencies>
    <dependency>
        <groupId>io.github.mihkels.omb</groupId>
        <artifactId>sdk-java</artifactId>
        <version>${omb.version}</version>
    </dependency>
    <!-- Add your messaging client library dependencies here -->
</dependencies>
```

Check [Packaging a plugin](packaging-a-plugin.md#getting-sdk-java-from-maven-central) for published
Maven Central versions, or run `package/build-dist.sh --sdk-only` from a repository checkout to
install `sdk-java` into your local Maven repository.

## The SPI

The SPI lives in package
[`io.github.mihkels.omb.driver`](https://github.com/mihkels/open-messaging-benchmark/tree/main/sdk/java/sdk-java/src/main/java/io/github/mihkels/omb/driver):

|              Type              |                           Kind                           |                                              Purpose                                               |
|--------------------------------|----------------------------------------------------------|----------------------------------------------------------------------------------------------------|
| `BenchmarkDriver`              | interface, extends `AutoCloseable`                       | Entry point: configuration, metadata, capabilities, topics, producers, consumers                   |
| `BenchmarkProducer`            | interface, extends `AutoCloseable`                       | `sendAsync(Optional<String> key, byte[] payload)` plus optional headers/result overloads           |
| `BenchmarkConsumer`            | interface, extends `AutoCloseable`                       | Marker for a subscription; only `close()` is called                                                |
| `ConsumerCallback`             | interface                                                | Implemented by `sdk-java`; call it for every received message and optional rebalances              |
| `SendResult`, `RebalanceEvent` | records                                                  | Optional [partition telemetry](#partition-telemetry): where a send went and assignment changes     |
| `TopicInfo`                    | record `(topic, partitions)`                             | Argument of `createTopics`                                                                         |
| `ProducerInfo`                 | record `(id, topic)`                                     | Argument of `createProducers`                                                                      |
| `ConsumerInfo`                 | record `(id, topic, subscriptionName, consumerCallback)` | Argument of `createConsumers`                                                                      |
| `ClientLibraries`              | helper class                                             | `fromClass(...)` and `format(...)` resolve client library names and versions for `clientLibrary()` |
| `DriverConfigs`                | helper class                                             | `read(configurationFile, MyConfig.class)` reads the driver YAML and ignores unknown keys           |
| `ResourceCreator`              | helper class                                             | Batched creation with retries, for `createProducers` / `createConsumers`                           |
| `PendingSendTracker`           | helper class                                             | Tracks a producer's sends independently of the client library's close behavior                     |
| `ResourceNames`                | helper class                                             | `randomSuffix()` returns a short random suffix for broker-side resource names                      |
| `Failures`                     | helper class                                             | Collects failures of a multi-step cleanup so every step runs and none is lost                      |
| `AbandonableCreation`          | interface                                                | Optional cooperative stop signal for a resource-creation future                                    |
| `ResourceCreationCompletion`   | interface                                                | Optional completion barrier for a resource-creation future, including cleanup                      |
| `DriverApiVersion`             | constant `CURRENT = 2`                                   | Java SPI version constant                                                                          |

`TopicInfo`, `ProducerInfo`, and `ConsumerInfo` are nested in `BenchmarkDriver`. The `BenchmarkDriver`
interface is:

```java
public interface BenchmarkDriver extends AutoCloseable {
    void initialize(Path configurationFile, MeterRegistry statsLogger)
            throws IOException, InterruptedException;

    String getTopicNamePrefix();

    default Optional<String> clientLibrary() {
        return Optional.empty();
    }

    default boolean supportsHeaders() {
        return false;
    }

    default boolean supportsPartitionTelemetry() {
        return false;
    }

    default boolean supportsSharedSubscriptions() {
        return true;
    }

    CompletableFuture<Void> createTopic(String topic, int partitions);

    default CompletableFuture<Void> createTopics(List<TopicInfo> topicInfos) { ... }

    CompletableFuture<BenchmarkProducer> createProducer(String topic);

    default CompletableFuture<List<BenchmarkProducer>> createProducers(List<ProducerInfo> producers) { ... }

    CompletableFuture<BenchmarkConsumer> createConsumer(
            String topic, String subscriptionName, ConsumerCallback consumerCallback);

    default CompletableFuture<List<BenchmarkConsumer>> createConsumers(List<ConsumerInfo> consumers) { ... }
}
```

The default batch methods delegate to the corresponding single-resource method for each entry.
Producer and consumer batches succeed after every entry succeeds, or fail as soon as creation fails.

Each bundle ships the `sdk-java` jar it was built against inside `lib/`, so a bundle stays
self-contained and communicates with the supervisor over `protocolVersion: 1`
([Driver process protocol](../reference/driver-protocol.md)). See
[Packaging a plugin](packaging-a-plugin.md#migrating-from-descriptor-v1) if you are migrating an
older descriptor v1 plugin.

## Lifecycle

The driver runs inside the isolated driver JVM launched by `DriverProcessMain`, which hosts
`LocalWorker` (see [Architecture](architecture.md)). One benchmark run calls it in this order:

```text
new Driver()                       public no-argument constructor
initialize(configFile, statsLogger)
clientLibrary() / supports*()      queried for GET /info after initialization
getTopicNamePrefix()
createTopics(...)                  on the leader worker only, in distributed mode
createConsumers(...)
createProducers(...)
producer.sendAsync(...)            readiness probe, then the measured load
consumerCallback.messageReceived(...)
producer.close() ...               for every producer
consumer.close() ...               for every consumer
close()
```

### Construction, `initialize`, and `clientLibrary`

`LocalWorker` loads `driverClass` from the driver YAML with `Class.forName(...)` and calls its public
no-argument constructor. It then calls `initialize(configurationFile, statsLogger)`:

- `configurationFile` is a temporary YAML file (`driver-configuration*.yaml`) written by
  `DriverProcessMain` from the `POST /initialize-driver` body. **Do not resolve relative paths
  against `configurationFile`'s parent directory**; resolve relative paths against the process
  working directory (`Path.of(...)`), which the supervisor sets to the bundle directory.
- Use `DriverConfigs.read(configurationFile, MyConfig.class)` from `sdk-java`. It ignores unknown
  framework keys such as `name`, `driver`, and `driverClass` and leaves field defaults intact when
  YAML sets a key to `null`.
- `statsLogger` is a host-owned Micrometer `MeterRegistry` backed by the driver process's
  `PrometheusMeterRegistry`, so meters registered there are exposed on `/metrics` (see
  [Monitoring](../guides/monitoring.md)). Do not close the registry.
- Open broker connections and admin clients here. Throwing an exception fails initialization for the
  whole workload.

The loopback driver logs initialization:

```java
@Override
public void initialize(Path configurationFile, MeterRegistry statsLogger) {
    log.info(
            "Loopback driver initialized from {} using bundled commons-lang3 {}",
            configurationFile,
            StringUtils.defaultString(StringUtils.class.getPackage().getImplementationVersion()));
}
```

Override `clientLibrary()` so `GET /info` and result metadata record the exact client stack:

```java
@Override
public Optional<String> clientLibrary() {
    return ClientLibraries.fromClass(
            "kafka-clients", KafkaProducer.class, "org.apache.kafka", "kafka-clients");
}
```

`ClientLibraries.fromClass(...)` checks `Implementation-Version` in the package manifest and falls
back to `META-INF/maven/<groupId>/<artifactId>/pom.properties`. For non-Maven version sources, use
`ClientLibraries.format(libraryName, version)`.

### Topic names and creation

`getTopicNamePrefix()` returns the first part of every generated topic name
(`<prefix>-<7-digit index>-<random suffix>`, for example `loopback-0000000-AbCdEfG`). Choose a
prefix that satisfies the messaging system's naming restrictions.

`createTopic(topic, partitions)` creates a topic with the requested partition count. In distributed
mode only the first worker creates topics, so do not rely on state stored in the creating driver
instance. Override `createTopics(List<TopicInfo>)` when the broker supports batch topic creation.

### Creating producers and consumers

`createProducer(topic)` and `createConsumer(topic, subscriptionName, consumerCallback)` each return a
non-null `CompletableFuture` that completes with a non-null handle once the resource is usable, or
completes exceptionally with the cause if creation fails:

- The benchmark creates consumers before producers.
- A consumer must be subscribed and positioned to receive messages published immediately after its
  creation future completes.
- Every distinct subscription name must behave as an independent subscription receiving every message
  on the topic; consumers sharing a subscription name split messages between them unless
  `supportsSharedSubscriptions()` returns `false`.

Single-resource creation hands its handle to the caller. A batch owns all created handles until the
batch future succeeds and hands them to the worker. On failure or cancellation, cancel pending work
where possible and close every untransferred handle (including late completions) exactly once. The
default `createProducers` and `createConsumers` methods handle this automatically via
`ResourceBatch`.

The loopback consumer registers the callback and removes it on `close()`:

```java
Subscription subscription =
        topics
                .computeIfAbsent(topic, t -> new ConcurrentHashMap<>())
                .computeIfAbsent(subscriptionName, s -> new Subscription());
subscription.consumers.add(consumerCallback);
BenchmarkConsumer consumer = () -> subscription.consumers.remove(consumerCallback);
return CompletableFuture.completedFuture(consumer);
```

For brokers where creating many clients concurrently is slow or rate-limited, override
`createProducers` / `createConsumers` and use `ResourceCreator`:

```java
return new ResourceCreator<ProducerInfo, BenchmarkProducer>(
                "producer",
                config.producerCreationBatchSize,
                config.producerCreationDelay,
                config.resourceCreationMaxRetries,
                producer -> createProducer(producer.topic()))
        .create(producers);
```

`ResourceCreator` splits creation into batches of `maxBatchSize`, waits `interBatchDelayMs` before
each batch, retries failed entries up to `maxRetries` times, logs progress every 10 s, and closes
untransferred handles on failure or cancellation.

## Asynchronous semantics

All creation methods and `sendAsync` return non-null `CompletableFuture`s. Operational failures must
complete them exceptionally rather than returning `null`, hanging, or reporting success:

- `LocalWorker` joins on the futures from `createTopics`, `createProducers`, and `createConsumers`.
- Producers run on virtual threads, waiting for the shared rate limiter, calling `sendAsync`, and
  looping. Return from `sendAsync` without waiting for the broker acknowledgement.
- Publish latency is measured from calling `sendAsync` until the returned future completes. Define
  and document the completion point for your driver (for example client acceptance, buffering, or
  broker ack).
- Complete the future exceptionally on send failure so `messageSendErrors` increments and
  `sendErrorReasons` captures the cause. Throwing synchronously from `sendAsync` or returning `null`
  fails the producer task (`Producer or callback task failed`) and fails the run.
- `key` is `Optional.empty()` when the workload uses `NO_KEY`.

The loopback producer delivers synchronously and returns a completed future:

```java
@Override
public CompletableFuture<Void> sendAsync(Optional<String> key, byte[] payload) {
    long now = System.currentTimeMillis();
    subscriptions.values().forEach(s -> s.deliver(payload, now));
    return CompletableFuture.completedFuture(null);
}
```

### Payload ownership

The caller owns the `byte[]` passed to `sendAsync` and may share it across concurrent sends. Treat it
as read-only and stop referencing it once your send future completes or is cancelled. Copy into
driver-owned storage before mutating bytes or retaining them past completion.

## Capabilities

Three optional capabilities are controlled by default methods on `BenchmarkDriver`:

### Message headers

Workloads with `headers` call the three-argument overload on `BenchmarkProducer`:

```java
default CompletableFuture<Void> sendAsync(
        Optional<String> key, byte[] payload, Map<String, byte[]> headers) {
    return sendAsync(key, payload);
}
```

To support headers, override this overload and override `BenchmarkDriver.supportsHeaders()` to return
`true`. `LocalWorker` refuses workloads with headers when `supportsHeaders()` returns `false`.

- The header map and value arrays follow the same ownership rules as `payload`.
- If the broker only supports string headers, decode each value with `StandardCharsets.ISO_8859_1`.
- Write driver-internal headers (such as a publish timestamp) **after** workload headers so a
  workload header cannot overwrite them.

### Partition telemetry

Workloads with `partitionTelemetry: true` expect per-message partition reporting and rebalance
events ([ADR 0001](adr/0001-partition-telemetry.md)):

```java
// BenchmarkProducer: called instead of sendAsync when partitionTelemetry is enabled
default CompletableFuture<SendResult> sendAsyncWithResult(
        Optional<String> key, byte[] payload, @Nullable Map<String, byte[]> headers) { ... }

// ConsumerCallback: pass ConsumerCallback.UNKNOWN_PARTITION (-1) when unknown
default void messageReceived(byte[] payload, long publishTimestamp, int partition) { ... }
default void messageReceived(ByteBuffer payload, long publishTimestamp, int partition) { ... }
default void partitionsChanged(RebalanceEvent event) {}
```

Override `BenchmarkDriver.supportsPartitionTelemetry()` to return `true`, implement
`sendAsyncWithResult` returning `new SendResult(partition)` (or `SendResult.UNKNOWN`), pass the
partition on `ConsumerCallback.messageReceived`, and invoke `partitionsChanged(new
RebalanceEvent(kind, timestampMillis, partitions))` from rebalance listeners (skipping empty
changes). See the Kafka driver for the reference implementation.

### Shared subscriptions

`BenchmarkDriver.supportsSharedSubscriptions()` returns `true` by default. If your client API or
protocol cannot split a subscription across multiple consumers (so each consumer replays the full
topic), override `supportsSharedSubscriptions()` to return `false`. The worker rejects consumer
creation when `consumerPerSubscription > 1`, even across distributed workers.

## Timestamps, probes, pausing, and cleanup

- **End-to-end publish timestamp:** Call `ConsumerCallback.messageReceived(payload, publishTimestamp)`
  (or the `ByteBuffer` / partition overloads) once per message with **epoch milliseconds**
  (`System.currentTimeMillis()`). If the message has no publish timestamp, pass
  `ConsumerCallback.NO_PUBLISH_TIMESTAMP` (`Long.MAX_VALUE / 1000`). See
  [End-to-end publish timestamp](implementing-a-driver.md#end-to-end-publish-timestamp).
- **Readiness probes:** After consumer and producer creation, the worker sends
  `sendAsync(Optional.of("key"), new byte[10])` on each producer and waits up to 60 s for consumers
  to receive at least `topics × subscriptionsPerTopic` messages. Ensure newly created consumers are
  already subscribed and deliver 10-byte probe messages normally.
- **Pausing consumers:** `ConsumerCallback.messageReceived` blocks while consumers are paused. Tolerate
  long-blocked callbacks without timing out client sessions and apply back-pressure rather than
  buffering unboundedly.
- **Error handling and cleanup:** On `POST /stop-all`, `LocalWorker` closes handed-off producer and
  consumer handles concurrently within a shared 45-second deadline, then closes the driver within a
  separate 45-second deadline. `BenchmarkProducer.close()` must flush or abandon in-flight sends and
  settle their futures; `BenchmarkConsumer.close()` must stop delivery to `ConsumerCallback`;
  `BenchmarkDriver.close()` releases shared connections and thread pools.

## Driver configuration file

A driver YAML configuration specifies `name`, the bundle `driver` ID, and `driverClass` for
`DriverProcessMain`:

```yaml
name: Loopback
driver: loopback
driverClass: com.example.omb.loopback.LoopbackBenchmarkDriver
```

`name` appears in results and default output filenames. `driver` selects the plugin bundle by `id`,
and `driverClass` selects the `BenchmarkDriver` class inside that bundle. Document every
driver-specific configuration key on the driver's documentation page.

## Packaging a descriptor v2 bundle

Java drivers package as self-contained `descriptorVersion: 2` bundles:

```text
<bundle>/
  plugin.yaml
  bin/run.sh
  lib/*.jar          driver jar, sdk-java, and complete runtime dependency closure
  ext/*.jar          optional user-supplied jars (e.g. JMS client providers)
```

- **In-tree drivers** (`drivers/java/<name>`) only need `src/main/plugin/plugin.yaml` with
  `descriptorVersion: 2`, `protocolVersion: 1`, and `command: ["bin/run.sh"]`. The root `pom.xml`'s
  `omb-driver-bundle` profile automatically populates `target/omb-plugin/lib/` and copies the shared
  launcher from `sdk-java` (`META-INF/omb/run.sh`) to `target/omb-plugin/bin/run.sh`.
- **External drivers** copy runtime dependencies and the driver jar to `target/omb-plugin/lib/` and
  include an executable `bin/run.sh` (`0755`) that resolves `OMB_JAVA_HOME`, applies
  `OMB_DRIVER_JVM_OPTS`, passes `OMB_LOG_DIR`/`OMB_LOG_FORMAT`, sorts `lib/*.jar` and `ext/*.jar` on
  the classpath, and `exec`s `io.github.mihkels.omb.worker.DriverProcessMain "$@"`.

See [Packaging a plugin](packaging-a-plugin.md) for the complete `plugin.yaml` schema and
[`examples/external-driver-plugin`](https://github.com/mihkels/open-messaging-benchmark/tree/main/examples/external-driver-plugin)
for a working standalone Maven build.

## Running tests and conformance

For in-tree Java drivers, install the SDK and run unit tests and static analysis (`Checkstyle`,
`Error Prone` + `NullAway`, `SpotBugs`, `ArchUnit`, `JaCoCo`):

```bash
package/build-dist.sh --sdk-only
mvn -f drivers/java -pl <name> -am verify
```

To build and run the external loopback example from the repository root:

```bash
package/build-dist.sh --sdk-only
mvn -q -f examples/external-driver-plugin/pom.xml package
OMB_PLUGIN_PATH="$PWD/examples/external-driver-plugin/target/omb-plugin" \
  bin/benchmark -d examples/external-driver-plugin/loopback.yaml \
  -o loopback-result.json e2e-tests/compose/workloads/contract.yaml
```

To verify protocol and semantics compliance using the conformance runner (`framework/conformance` /
`io.github.mihkels.omb.conformance.ConformanceMain`, introduced by
[#633](https://github.com/mihkels/open-messaging-benchmark/issues/633)):

- Loopback mode (no broker required): `--bundle <bundleDir>`
- Broker mode (against a running broker): `--bundle <bundleDir> --driver-config <driver.yaml>`

For Testcontainers contracts and the Compose regression suite, see
[Testing a driver](testing-a-driver.md).
