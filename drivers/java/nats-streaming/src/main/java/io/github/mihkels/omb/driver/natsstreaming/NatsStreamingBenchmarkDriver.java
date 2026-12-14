/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.github.mihkels.omb.driver.natsstreaming;

import io.github.mihkels.omb.driver.BenchmarkConsumer;
import io.github.mihkels.omb.driver.BenchmarkDriver;
import io.github.mihkels.omb.driver.BenchmarkProducer;
import io.github.mihkels.omb.driver.ClientLibraries;
import io.github.mihkels.omb.driver.ConsumerCallback;
import io.github.mihkels.omb.driver.DriverConfigs;
import io.github.mihkels.omb.driver.Failures;
import io.github.mihkels.omb.driver.ResourceNames;
import io.micrometer.core.instrument.MeterRegistry;
import io.nats.streaming.NatsStreaming;
import io.nats.streaming.Options;
import io.nats.streaming.StreamingConnection;
import io.nats.streaming.SubscriptionOptions;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.jspecify.annotations.Nullable;
import org.slf4j.LoggerFactory;

public class NatsStreamingBenchmarkDriver implements BenchmarkDriver {
    // Outlasts the client, which expires a message once it is unacknowledged for DEFAULT_ACK_WAIT, or
    // closes itself sooner if the server stops answering pings. With the client's 5 s close request
    // it stays within the 45 s a worker gives a driver to close.
    private static final Duration ACK_WAIT = SubscriptionOptions.DEFAULT_ACK_WAIT.plusSeconds(5);

    private final ConnectionFactory connectionFactory;
    private final Duration ackWait;
    private final Set<CompletableFuture<Void>> unacknowledged = ConcurrentHashMap.newKeySet();
    private String clusterId;
    private @Nullable StreamingConnection natsStreamingPublisher;
    private final SubscriptionOptions.Builder subBuilder = new SubscriptionOptions.Builder();
    private final Options.Builder optsBuilder = new Options.Builder();
    private volatile boolean closed;

    public NatsStreamingBenchmarkDriver() {
        this(NatsStreaming::connect);
    }

    NatsStreamingBenchmarkDriver(ConnectionFactory connectionFactory) {
        this(connectionFactory, ACK_WAIT);
    }

    NatsStreamingBenchmarkDriver(ConnectionFactory connectionFactory, Duration ackWait) {
        this.connectionFactory = connectionFactory;
        this.ackWait = ackWait;
    }

    @FunctionalInterface
    interface ConnectionFactory {
        StreamingConnection connect(String clusterId, String clientId, Options options)
                throws IOException, InterruptedException;
    }

    @Override
    public void initialize(Path configurationFile, MeterRegistry statsLogger) throws IOException {
        NatsStreamingClientConfig config =
                DriverConfigs.read(configurationFile, NatsStreamingClientConfig.class);
        clusterId = config.clusterId;
        if (config.natsHostUrl != null) {
            optsBuilder.natsUrl(config.natsHostUrl);
        }
        optsBuilder.maxPubAcksInFlight(config.maxPubAcksInFlight);

        subBuilder.maxInFlight(config.maxInFlight);
    }

    @Override
    public String getTopicNamePrefix() {
        return "Nats-streaming-benchmark";
    }

    @Override
    public Optional<String> clientLibrary() {
        return ClientLibraries.fromClass(
                "java-nats-streaming", NatsStreaming.class, "io.nats", "java-nats-streaming");
    }

    @Override
    public CompletableFuture<Void> createTopic(String topic, int partitions) {
        log.info("nats streaming create a topic {}", topic);
        log.info("ignore partitions");
        CompletableFuture<Void> future = new CompletableFuture<>();
        future.complete(null);
        return future;
    }

    @Override
    public synchronized CompletableFuture<BenchmarkProducer> createProducer(String topic) {
        if (closed) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("NATS Streaming driver is closed"));
        }
        if (natsStreamingPublisher == null) {
            String clientId = "ProducerInstance" + ResourceNames.randomSuffix();
            try {
                natsStreamingPublisher =
                        connectionFactory.connect(clusterId, clientId, optsBuilder.build());
            } catch (Exception e) {
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                log.warn("nats streaming create producer exception", e);
                return CompletableFuture.failedFuture(e);
            }
        }

        return CompletableFuture.completedFuture(
                new NatsStreamingBenchmarkProducer(natsStreamingPublisher, topic, unacknowledged));
    }

    @Override
    public CompletableFuture<BenchmarkConsumer> createConsumer(
            String topic, String subscriptionName, ConsumerCallback consumerCallback) {
        if (closed) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("NATS Streaming driver is closed"));
        }
        StreamingConnection streamingConnection = null;
        String clientId = "ConsumerInstance" + ResourceNames.randomSuffix();
        try {
            streamingConnection = connectionFactory.connect(clusterId, clientId, optsBuilder.build());
            streamingConnection.subscribe(
                    topic,
                    subscriptionName,
                    // Server store time (ns since epoch), not the client send time: E2E latency
                    // excludes the producer-to-server leg and is not comparable to other drivers.
                    message ->
                            consumerCallback.messageReceived(
                                    message.getData(), TimeUnit.NANOSECONDS.toMillis(message.getTimestamp())),
                    subBuilder.build());
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            Failures.closeAfterFailure(e, streamingConnection);
            log.warn("nats streaming create consumer exception", e);
            return CompletableFuture.failedFuture(e);
        }
        return CompletableFuture.completedFuture(
                new NatsStreamingBenchmarkConsumer(streamingConnection));
    }

    @Override
    public synchronized void close() throws IOException, InterruptedException, TimeoutException {
        closed = true;
        if (natsStreamingPublisher != null) {
            StreamingConnection publisher = natsStreamingPublisher;
            natsStreamingPublisher = null;
            try (publisher) {
                awaitAcknowledgements();
            }
        }
    }

    // Closing the client while it tracks an unacknowledged message throws a NullPointerException and
    // leaves the connection registered on the server (java-nats-streaming 2.2.3, the final release)
    private void awaitAcknowledgements() throws InterruptedException {
        try {
            CompletableFuture.allOf(unacknowledged.toArray(CompletableFuture<?>[]::new))
                    .get(ackWait.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException | ExecutionException e) {
            log.warn(
                    "Closing the NATS Streaming publisher with {} unacknowledged messages",
                    unacknowledged.size(),
                    e);
        }
    }

    private static final org.slf4j.Logger log =
            LoggerFactory.getLogger(NatsStreamingBenchmarkDriver.class);
}
