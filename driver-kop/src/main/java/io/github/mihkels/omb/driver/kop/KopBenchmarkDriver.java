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
package io.github.mihkels.omb.driver.kop;

import io.github.mihkels.omb.driver.BenchmarkConsumer;
import io.github.mihkels.omb.driver.BenchmarkDriver;
import io.github.mihkels.omb.driver.BenchmarkProducer;
import io.github.mihkels.omb.driver.ConsumerCallback;
import io.github.mihkels.omb.driver.DriverConfigs;
import io.github.mihkels.omb.driver.Failures;
import io.github.mihkels.omb.driver.ResourceCreator;
import io.github.mihkels.omb.driver.kafka.KafkaBenchmarkConsumer;
import io.github.mihkels.omb.driver.kafka.KafkaBenchmarkDriver;
import io.github.mihkels.omb.driver.kafka.KafkaBenchmarkProducer;
import io.github.mihkels.omb.driver.kop.config.ClientType;
import io.github.mihkels.omb.driver.kop.config.Config;
import io.github.mihkels.omb.driver.kop.config.PulsarConfig;
import io.github.mihkels.omb.driver.pulsar.PulsarBenchmarkConsumer;
import io.github.mihkels.omb.driver.pulsar.PulsarBenchmarkDriver;
import io.github.mihkels.omb.driver.pulsar.PulsarBenchmarkProducer;
import io.micrometer.core.instrument.MeterRegistry;
import io.streamnative.pulsar.handlers.kop.KafkaPayloadProcessor;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerBuilder;
import org.apache.pulsar.client.api.ProducerBuilder;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.DeserializationFeature;

public class KopBenchmarkDriver implements BenchmarkDriver {

    private @Nullable Config config;
    // Cleared on close; the Pulsar resources exist only for the Pulsar client types
    private @Nullable AdminClient admin;
    private Properties producerProperties;
    private Properties consumerProperties;
    private @Nullable PulsarClient client;

    // Built once in initialize() and cloned for every Pulsar producer
    @SuppressWarnings("java:S1450")
    private @Nullable ProducerBuilder<byte[]> producerBuilder;

    private @Nullable ConsumerBuilder<ByteBuffer> consumerBuilder;

    public static Config loadConfig(Path file) throws IOException {
        return DriverConfigs.read(file, Config.class, DeserializationFeature.USE_LONG_FOR_INTS);
    }

    @Override
    public void initialize(Path configurationFile, MeterRegistry statsLogger) throws IOException {
        config = loadConfig(configurationFile);
        final Properties commonProperties = config.getKafkaProperties();
        admin = AdminClient.create(commonProperties);

        producerProperties = new Properties();
        producerProperties.putAll(commonProperties);
        producerProperties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerProperties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);

        consumerProperties = new Properties();
        consumerProperties.putAll(commonProperties);
        consumerProperties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProperties.put(
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);

        final PulsarConfig pulsarConfig = config.pulsarConfig();
        if (config.producerType().equals(ClientType.PULSAR)) {
            producerBuilder =
                    PulsarBenchmarkDriver.configureProducer(
                                    getPulsarClient(pulsarConfig.serviceUrl()).newProducer(),
                                    pulsarConfig.batchingEnabled(),
                                    pulsarConfig.batchingMaxPublishDelayMs(),
                                    pulsarConfig.batchingMaxBytes(),
                                    pulsarConfig.blockIfQueueFull(),
                                    pulsarConfig.pendingQueueSize())
                            .maxPendingMessagesAcrossPartitions(
                                    pulsarConfig.maxPendingMessagesAcrossPartitions());
        }
        if (config.consumerType().equals(ClientType.PULSAR)) {
            consumerBuilder =
                    getPulsarClient(pulsarConfig.serviceUrl())
                            .newConsumer(Schema.BYTEBUFFER)
                            .subscriptionType(SubscriptionType.Failover)
                            .receiverQueueSize(pulsarConfig.receiverQueueSize())
                            .maxTotalReceiverQueueSizeAcrossPartitions(
                                    pulsarConfig.maxTotalReceiverQueueSizeAcrossPartitions());
        }
    }

    @Override
    public String getTopicNamePrefix() {
        return "test-topic";
    }

    @Override
    public Optional<String> clientLibrary() {
        Config current = config;
        if (current == null) {
            return Optional.empty();
        }
        // Producer client first, so that Kafka-to-Pulsar and Pulsar-to-Kafka stay separate series
        return Optional.of(
                Stream.of(current.producerType(), current.consumerType())
                        .distinct()
                        .map(KopBenchmarkDriver::clientLibrary)
                        .collect(Collectors.joining(" / ")));
    }

    private static String clientLibrary(ClientType type) {
        return type == ClientType.KAFKA
                ? KafkaBenchmarkDriver.resolveClientLibrary().orElse("kafka-clients")
                : PulsarBenchmarkDriver.resolveClientLibrary().orElse("pulsar-client");
    }

    @Override
    public CompletableFuture<Void> createTopic(String topic, int partitions) {
        // replicationFactor is meaningless in KoP
        final NewTopic newTopic = new NewTopic(topic, partitions, (short) 1L);
        final CompletableFuture<Void> future = new CompletableFuture<>();
        open(admin, "admin client")
                .createTopics(List.of(newTopic))
                .all()
                .whenComplete((result, throwable) -> {
                    if (throwable == null) {
                        future.complete(null);
                    } else {
                        future.completeExceptionally(throwable);
                    }
                });
        return future;
    }

    @Override
    public CompletableFuture<BenchmarkProducer> createProducer(String topic) {
        Config current = Objects.requireNonNull(config, "KoP driver is not initialized");
        if (current.producerType().equals(ClientType.KAFKA)) {
            KafkaProducer<String, byte[]> producer = null;
            try {
                producer = new KafkaProducer<>(producerProperties);
                return CompletableFuture.completedFuture(new KafkaBenchmarkProducer(producer, topic));
            } catch (RuntimeException error) {
                Failures.closeAfterFailure(error, producer);
                return CompletableFuture.failedFuture(error);
            }
        } else {
            try {
                ProducerBuilder<byte[]> builder = open(producerBuilder, "Pulsar producer builder");
                return ResourceCreator.compose(
                        CompletableFuture.completedFuture(List.of(topic)),
                        name -> builder.clone().topic(name).createAsync(),
                        producers -> new PulsarBenchmarkProducer(producers.get(0)));
            } catch (RuntimeException error) {
                return CompletableFuture.failedFuture(error);
            }
        }
    }

    @SuppressWarnings("checkstyle:LineLength")
    @Override
    public CompletableFuture<BenchmarkConsumer> createConsumer(
            String topic, String subscriptionName, ConsumerCallback consumerCallback) {
        Config current = Objects.requireNonNull(config, "KoP driver is not initialized");
        if (current.consumerType().equals(ClientType.KAFKA)) {
            final Properties properties = new Properties();
            properties.putAll(consumerProperties);
            properties.put(ConsumerConfig.GROUP_ID_CONFIG, subscriptionName);
            properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
            KafkaConsumer<String, byte[]> kafkaConsumer = null;
            try {
                kafkaConsumer = new KafkaConsumer<>(properties);
                return KafkaBenchmarkConsumer.create(
                        kafkaConsumer, topic, properties, consumerCallback, current.pollTimeoutMs());
            } catch (RuntimeException error) {
                Failures.closeAfterFailure(error, kafkaConsumer);
                return CompletableFuture.failedFuture(error);
            }
        } else {
            try {
                return ResourceCreator.compose(
                        open(client, "Pulsar client").getPartitionsForTopic(topic, true),
                        partition ->
                                createInternalPulsarConsumer(partition, subscriptionName, consumerCallback),
                        PulsarBenchmarkConsumer::new);
            } catch (RuntimeException error) {
                return CompletableFuture.failedFuture(error);
            }
        }
    }

    @Override
    public synchronized void close() throws Exception {
        AdminClient ownedAdmin = admin;
        PulsarClient ownedClient = client;
        admin = null;
        client = null;

        Failures failures = new Failures();
        failures.closeRestoringInterruptNow(ownedAdmin);
        failures.closeRestoringInterruptNow(ownedClient);
        failures.throwIfAny();
    }

    private static <T> T open(@Nullable T resource, String name) {
        if (resource == null) {
            throw new IllegalStateException("KoP " + name + " is not initialized or already closed");
        }
        return resource;
    }

    private PulsarClient getPulsarClient(String serviceUrl) throws PulsarClientException {
        PulsarClient current = client;
        if (current == null) {
            current = PulsarClient.builder().serviceUrl(serviceUrl).build();
            client = current;
        }
        return current;
    }

    private CompletableFuture<Consumer<ByteBuffer>> createInternalPulsarConsumer(
            String topic, String subscriptionName, ConsumerCallback callback) {
        return open(consumerBuilder, "Pulsar consumer builder")
                .clone()
                .topic(topic)
                .subscriptionName(subscriptionName)
                .messagePayloadProcessor(
                        new KafkaPayloadProcessor()) // support consuming Kafka format messages
                .poolMessages(true)
                .messageListener((c, msg) -> {
                    try {
                        callback.messageReceived(msg.getValue(), msg.getPublishTime());
                        c.acknowledgeAsync(msg);
                    } finally {
                        msg.release();
                    }
                })
                .subscribeAsync();
    }
}
