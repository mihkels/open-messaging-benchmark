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
package io.github.mihkels.omb.loopback;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.mihkels.omb.driver.BenchmarkConsumer;
import io.github.mihkels.omb.driver.BenchmarkProducer;
import io.github.mihkels.omb.driver.ConsumerCallback;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@Timeout(15)
class LoopbackBenchmarkDriverTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final AtomicInteger FILE_IDS = new AtomicInteger();

    private final LoopbackBenchmarkDriver driver = new LoopbackBenchmarkDriver();
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private Path configFile;

    private CompletableFuture<BenchmarkConsumer> createConsumer(
            String topic, String subscription, BiConsumer<byte[], Long> callback) {
        return driver.createConsumer(
                topic,
                subscription,
                new ConsumerCallback() {
                    @Override
                    public void messageReceived(byte[] payload, long timestamp) {
                        callback.accept(payload, timestamp);
                    }

                    @Override
                    public void messageReceived(ByteBuffer payload, long timestamp) {
                        byte[] bytes = new byte[payload.remaining()];
                        payload.duplicate().get(bytes);
                        callback.accept(bytes, timestamp);
                    }
                });
    }

    private void initialize(String yaml) throws Exception {
        Path directory = Path.of("target", "loopback-driver-tests");
        Files.createDirectories(directory);
        configFile = directory.resolve("config-" + FILE_IDS.incrementAndGet() + ".yaml");
        Files.writeString(configFile, yaml);
        driver.initialize(configFile, registry);
    }

    @AfterEach
    void cleanup() throws Exception {
        try {
            driver.close();
        } finally {
            registry.close();
            if (configFile != null) {
                Files.deleteIfExists(configFile);
            }
        }
    }

    @Test
    void reportsExpectedCapabilitiesAndMetadata() {
        assertEquals("synthetic", driver.getTopicNamePrefix());
        assertTrue(driver.supportsHeaders());
        assertFalse(driver.supportsPartitionTelemetry());
        assertTrue(driver.supportsSharedSubscriptions());
        assertThat(driver.clientLibrary()).contains("loopback");
    }

    @ParameterizedTest
    @ValueSource(strings = {"sync", "async"})
    void loopbackFansOutAndRoundRobinsWithoutCopyingPayload(String mode) throws Exception {
        initialize(
                """
                mode: %s
                queueCapacity: 32
                threads: 1
                name: loopback
                driverClass: ignored
                """
                        .formatted(mode));
        driver.createTopic("topic", 1).join();
        List<Integer> order = new ArrayList<>();
        AtomicInteger broadcast = new AtomicInteger();
        byte[] payload = new byte[128];
        long before = System.currentTimeMillis();
        for (int id = 0; id < 3; id++) {
            int consumerId = id;
            createConsumer(
                            "topic",
                            "group",
                            (data, timestamp) -> {
                                assertSame(payload, data);
                                assertTrue(timestamp >= before && timestamp <= System.currentTimeMillis());
                                order.add(consumerId);
                            })
                    .join();
        }
        createConsumer("topic", "other-group", (data, timestamp) -> broadcast.incrementAndGet()).join();
        BenchmarkProducer producer = driver.createProducer("topic").join();
        producer.close();
        for (int i = 0; i < 9; i++) {
            producer.sendAsync(Optional.empty(), payload).get(2, TimeUnit.SECONDS);
        }
        assertEquals(List.of(0, 1, 2, 0, 1, 2, 0, 1, 2), order);
        assertEquals(9, broadcast.get());
        assertEquals(9, registry.get("synthetic.sends").counter().count());
        assertEquals(18, registry.get("synthetic.receives").counter().count());
    }

    @Test
    void concurrentProducersSpreadEvenlyAcrossConsumers() throws Exception {
        initialize("mode: sync\n");
        int threads = 8;
        int sends = 1000;
        AtomicInteger[] counts = new AtomicInteger[4];
        for (int i = 0; i < counts.length; i++) {
            AtomicInteger count = new AtomicInteger();
            counts[i] = count;
            createConsumer("topic", "sub", (data, timestamp) -> count.incrementAndGet()).join();
        }
        List<Thread> senders = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
            BenchmarkProducer producer = driver.createProducer("topic").join();
            senders.add(
                    Thread.ofPlatform()
                            .start(() -> {
                                for (int i = 0; i < sends; i++) {
                                    producer.sendAsync(Optional.empty(), new byte[1]).join();
                                }
                            }));
        }
        for (Thread sender : senders) {
            sender.join();
        }
        int total = 0;
        int min = Integer.MAX_VALUE;
        int max = 0;
        for (AtomicInteger count : counts) {
            total += count.get();
            min = Math.min(min, count.get());
            max = Math.max(max, count.get());
        }
        assertEquals(threads * sends, total);
        int spread = max - min;
        assertTrue(spread <= threads, () -> "uneven spread " + spread);
    }

    @Test
    void closeWaitsForConcurrentSendsAndRejectsLaterOnes() throws Exception {
        initialize("mode: sync\n");
        AtomicInteger delivered = new AtomicInteger();
        AtomicInteger lateDeliveries = new AtomicInteger();
        AtomicInteger succeeded = new AtomicInteger();
        AtomicReference<Throwable> unexpected = new AtomicReference<>();
        AtomicBoolean closeReturned = new AtomicBoolean();
        createConsumer(
                        "topic",
                        "sub",
                        (data, timestamp) -> {
                            if (closeReturned.get()) {
                                lateDeliveries.incrementAndGet();
                            }
                            delivered.incrementAndGet();
                        })
                .join();
        BenchmarkProducer producer = driver.createProducer("topic").join();
        CountDownLatch started = new CountDownLatch(4);
        CountDownLatch firstSend = new CountDownLatch(1);
        List<Thread> senders = new ArrayList<>();
        for (int t = 0; t < 4; t++) {
            senders.add(
                    Thread.ofPlatform()
                            .start(() -> {
                                started.countDown();
                                while (true) {
                                    try {
                                        producer.sendAsync(Optional.empty(), new byte[1]).join();
                                        succeeded.incrementAndGet();
                                        firstSend.countDown();
                                    } catch (CompletionException error) {
                                        if (!(error.getCause() instanceof IllegalStateException)) {
                                            unexpected.set(error);
                                        }
                                        return;
                                    }
                                }
                            }));
        }
        started.await();
        firstSend.await();
        driver.close();
        closeReturned.set(true);
        for (Thread sender : senders) {
            sender.join(2000);
            assertFalse(sender.isAlive());
        }
        assertEquals(null, unexpected.get());
        assertEquals(0, lateDeliveries.get());
        assertEquals(succeeded.get(), delivered.get());
        assertTrue(succeeded.get() > 0);
    }

    @Test
    void sendOnlyDoesNotDeliver() throws Exception {
        initialize("mode: send-only\n");
        AtomicInteger count = new AtomicInteger();
        createConsumer("topic", "sub", (data, timestamp) -> count.incrementAndGet()).join();
        driver.createProducer("topic").join().sendAsync(Optional.empty(), new byte[1]).join();
        assertEquals(0, count.get());
        assertEquals(1, registry.get("synthetic.sends").counter().count());
    }

    @Test
    void closedConsumersAreRemovedAndTopicsAreIsolated() throws Exception {
        initialize("mode: sync\n");
        AtomicInteger count = new AtomicInteger();
        BenchmarkConsumer removed =
                createConsumer("topic", "sub", (data, timestamp) -> count.incrementAndGet()).join();
        removed.close();
        removed.close();
        createConsumer("different-topic", "sub", (data, timestamp) -> count.incrementAndGet()).join();
        driver.createProducer("topic").join().sendAsync(Optional.empty(), new byte[1]).join();
        assertEquals(0, count.get());
        createConsumer("topic", "sub", (data, timestamp) -> count.incrementAndGet()).join();
        driver.createProducer("topic").join().sendAsync(Optional.empty(), new byte[1]).join();
        assertEquals(1, count.get());
    }

    @Test
    void asyncQueueIsBoundedAndCloseDrainsAcceptedSends() throws Exception {
        initialize("mode: async\nqueueCapacity: 1\nthreads: 1\n");
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        createConsumer(
                        "topic",
                        "sub",
                        (data, timestamp) -> {
                            entered.countDown();
                            await(release);
                        })
                .join();
        BenchmarkProducer producer = driver.createProducer("topic").join();
        CompletableFuture<Void> first = producer.sendAsync(Optional.empty(), new byte[1]);
        try {
            assertTrue(entered.await(2, TimeUnit.SECONDS));
            assertFalse(first.cancel(true));
            CompletableFuture<Void> queued = producer.sendAsync(Optional.empty(), new byte[1]);
            CompletableFuture<Void> rejected = producer.sendAsync(Optional.empty(), new byte[1]);
            assertTrue(
                    assertThrows(CompletionException.class, rejected::join).getCause()
                            instanceof RejectedExecutionException);
            assertFalse(first.isDone());
            assertFalse(queued.isDone());
            release.countDown();
            driver.close();
            assertTrue(first.isDone());
            assertTrue(queued.isDone());
            first.join();
            queued.join();
            assertEquals(2, registry.get("synthetic.sends").counter().count());
            assertEquals(1, registry.get("synthetic.rejections").counter().count());
        } finally {
            release.countDown();
        }
    }

    @Test
    void boundedCloseFailsQueuedWorkButDoesNotReleaseRunningPayloadEarly() throws Exception {
        initialize("mode: async\nqueueCapacity: 1\nthreads: 1\ncloseTimeoutMillis: 100\n");
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        createConsumer(
                        "topic",
                        "sub",
                        (data, timestamp) -> {
                            entered.countDown();
                            await(release);
                        })
                .join();
        BenchmarkProducer producer = driver.createProducer("topic").join();
        CompletableFuture<Void> running = producer.sendAsync(Optional.empty(), new byte[1]);
        try {
            assertTrue(entered.await(2, TimeUnit.SECONDS));
            CompletableFuture<Void> queued = producer.sendAsync(Optional.empty(), new byte[1]);
            long start = System.nanoTime();
            assertThrows(IOException.class, driver::close);
            assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(2));
            assertTrue(queued.isCompletedExceptionally());
            assertFalse(running.isDone());
        } finally {
            release.countDown();
            running.get(2, TimeUnit.SECONDS);
        }
    }

    @Test
    void boundedCloseAlsoAccountsForSynchronousCallbacks() throws Exception {
        initialize("mode: sync\ncloseTimeoutMillis: 100\n");
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        createConsumer(
                        "topic",
                        "sub",
                        (data, timestamp) -> {
                            entered.countDown();
                            await(release);
                        })
                .join();
        BenchmarkProducer producer = driver.createProducer("topic").join();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread sender =
                Thread.ofPlatform()
                        .start(() -> {
                            try {
                                producer.sendAsync(Optional.empty(), new byte[1]).join();
                            } catch (Throwable error) {
                                failure.set(error);
                            }
                        });
        try {
            assertTrue(entered.await(2, TimeUnit.SECONDS));
            assertThrows(IOException.class, driver::close);
        } finally {
            release.countDown();
            sender.join(2000);
        }
        assertFalse(sender.isAlive());
        assertEquals(null, failure.get());
    }

    @ParameterizedTest
    @ValueSource(strings = {"sync", "async"})
    void callbackFailuresCompleteTheSendExceptionally(String mode) throws Exception {
        initialize("mode: " + mode + "\n");
        IllegalStateException failure = new IllegalStateException("callback failure");
        createConsumer(
                        "topic",
                        "sub",
                        (data, timestamp) -> {
                            throw failure;
                        })
                .join();
        CompletableFuture<Void> send =
                driver.createProducer("topic").join().sendAsync(Optional.empty(), new byte[1]);
        assertSame(failure, assertThrows(CompletionException.class, send::join).getCause());
    }

    @Test
    void independentReceiveStreamNeedsNoLocalProducerAndReusesItsPayload() throws Exception {
        initialize("mode: send-only\nreceiveRate: 500\nreceivePayloadSize: 64\n");
        CountDownLatch delivered = new CountDownLatch(6);
        AtomicReference<byte[]> first = new AtomicReference<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        for (int i = 0; i < 2; i++) {
            createConsumer(
                            "remote-topic",
                            "sub",
                            (data, timestamp) -> {
                                try {
                                    first.compareAndSet(null, data);
                                    assertSame(first.get(), data);
                                    assertEquals(64, data.length);
                                    assertTrue(timestamp <= System.currentTimeMillis());
                                } catch (Throwable error) {
                                    failure.set(error);
                                } finally {
                                    delivered.countDown();
                                }
                            })
                    .join();
        }
        assertTrue(delivered.await(2, TimeUnit.SECONDS));
        driver.close();
        assertNotNull(first.get());
        assertEquals(null, failure.get());
        assertTrue(registry.get("synthetic.receives").counter().count() >= 6);
        assertEquals(0, registry.get("synthetic.sends").counter().count());
    }

    @Test
    void closeRejectsAllNewWorkWithoutClosingHostRegistry() throws Exception {
        initialize("mode: sync\n");
        BenchmarkProducer producer = driver.createProducer("topic").join();
        driver.close();
        driver.close();
        assertThrows(
                CompletionException.class, () -> producer.sendAsync(Optional.empty(), new byte[1]).join());
        assertThrows(CompletionException.class, () -> driver.createTopic("new", 1).join());
        assertThrows(CompletionException.class, () -> driver.createProducer("new").join());
        assertThrows(
                CompletionException.class,
                () -> createConsumer("new", "sub", (data, timestamp) -> {}).join());
        registry.counter("host.still.open").increment();
        assertEquals(1, registry.get("host.still.open").counter().count());
    }

    @Test
    void captureFileRecordsNdjsonWithHeadersKeysAndStampHex(@TempDir Path tempDir) throws Exception {
        Path capture = tempDir.resolve("capture.ndjson");
        initialize("mode: sync\ncaptureFile: " + capture.toAbsolutePath() + "\n");
        driver.createTopic("t1", 1).join();
        BenchmarkProducer producer = driver.createProducer("t1").join();

        byte[] p1 = new byte[24];
        p1[0] = 0x4f;
        p1[1] = 0x4d;
        p1[2] = 0x42;
        p1[3] = 0x56;
        p1[23] = 0x7f;
        producer
                .sendAsync(Optional.of("k1"), p1, Map.of("omb_h0", "aB3d".getBytes(StandardCharsets.UTF_8)))
                .join();

        byte[] p2 = new byte[] {0x01, 0x02, 0x03};
        producer.sendAsync(Optional.empty(), p2).join();
        driver.close();

        List<String> lines = Files.readAllLines(capture);
        assertThat(lines).hasSize(2);
        JsonNode first = JSON.readTree(lines.get(0));
        assertThat(first.get("topic").asString()).isEqualTo("t1");
        assertThat(first.get("key").asString()).isEqualTo("k1");
        assertThat(first.get("headers").get("omb_h0").asString()).isEqualTo("aB3d");
        assertThat(first.get("payloadLength").asInt()).isEqualTo(24);
        assertThat(first.get("stampHex").asString())
                .isEqualTo("4f4d425600000000000000000000000000000000");

        JsonNode second = JSON.readTree(lines.get(1));
        assertThat(second.get("key").isNull()).isTrue();
        assertThat(second.get("headers").isEmpty()).isTrue();
        assertThat(second.get("payloadLength").asInt()).isEqualTo(3);
        assertThat(second.get("stampHex").asString()).isEqualTo("010203");
    }

    @Test
    void rejectedInitializeDoesNotTruncateTheCaptureFile(@TempDir Path tempDir) throws Exception {
        Path capture = tempDir.resolve("capture.ndjson");
        initialize("mode: sync\ncaptureFile: " + capture.toAbsolutePath() + "\n");
        driver.createProducer("t").join().sendAsync(Optional.empty(), new byte[] {1}).join();
        driver.close();
        assertThrows(IllegalStateException.class, () -> driver.initialize(configFile, registry));
        assertThat(Files.readAllLines(capture)).hasSize(1);
    }

    @Test
    void captureRecordsAsyncSendsTheBoundedQueueRejects(@TempDir Path tempDir) throws Exception {
        Path capture = tempDir.resolve("capture.ndjson");
        initialize(
                "mode: async\nqueueCapacity: 1\nthreads: 1\ncaptureFile: "
                        + capture.toAbsolutePath()
                        + "\n");
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        createConsumer(
                        "t",
                        "sub",
                        (data, timestamp) -> {
                            entered.countDown();
                            await(release);
                        })
                .join();
        BenchmarkProducer producer = driver.createProducer("t").join();
        try {
            CompletableFuture<Void> running = producer.sendAsync(Optional.of("running"), new byte[1]);
            assertTrue(entered.await(2, TimeUnit.SECONDS));
            CompletableFuture<Void> queued = producer.sendAsync(Optional.of("queued"), new byte[1]);
            assertFalse(running.isDone() || queued.isDone());
            CompletableFuture<Void> rejected = producer.sendAsync(Optional.of("rejected"), new byte[1]);
            assertThrows(CompletionException.class, rejected::join);
        } finally {
            release.countDown();
        }
        driver.close();
        List<String> keys = new ArrayList<>();
        for (String line : Files.readAllLines(capture)) {
            keys.add(JSON.readTree(line).get("key").asString());
        }
        assertThat(keys).containsExactly("running", "queued", "rejected");
    }

    @Test
    void duplicateEveryAndDropStampEveryAndDelayAndStallBehaveDeterministically() throws Exception {
        initialize(
                """
                mode: sync
                delayMillis: 5
                duplicateEvery: 2
                dropStampEvery: 3
                stallAfterMessages: 2
                stallDurationMillis: 60
                """);
        List<byte[]> received = Collections.synchronizedList(new ArrayList<>());
        createConsumer("t", "sub", (data, ts) -> received.add(data)).join();
        BenchmarkProducer producer = driver.createProducer("t").join();

        // Readiness probe must bypass fault counters and faults
        long probeStart = System.nanoTime();
        producer.sendAsync(Optional.of("key"), new byte[10]).join();
        assertThat(received).hasSize(1);
        received.clear();

        long start = System.nanoTime();
        for (int n = 1; n <= 4; n++) {
            byte[] payload = stampedPayload(42L, n);
            producer.sendAsync(Optional.empty(), payload).join();
            // Caller's original payload must never be mutated by dropStampEvery
            assertThat(ByteBuffer.wrap(payload, 0, 4).getInt()).isEqualTo(0x4F4D4256);
        }
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        // 4 messages * 5ms delay + 60ms stall once
        assertThat(elapsedMs).isGreaterThanOrEqualTo(70L);
        assertThat(probeStart).isLessThan(start);
        // n=1 (1x), n=2 (2x), n=3 (1x, zeroed), n=4 (2x) => 6 deliveries
        assertThat(received).hasSize(6);
        assertThat(ByteBuffer.wrap(received.get(0), 12, 8).getLong()).isEqualTo(1L);
        assertThat(ByteBuffer.wrap(received.get(1), 12, 8).getLong()).isEqualTo(2L);
        assertThat(ByteBuffer.wrap(received.get(2), 12, 8).getLong()).isEqualTo(2L);
        assertThat(received.get(3)).containsOnly(0);
        assertThat(ByteBuffer.wrap(received.get(4), 12, 8).getLong()).isEqualTo(4L);
        assertThat(ByteBuffer.wrap(received.get(5), 12, 8).getLong()).isEqualTo(4L);
    }

    @Test
    void reorderWindowReversesFullWindowsIdlePartialWindowsAndDrainsOnClose() throws Exception {
        initialize("mode: sync\nreorderWindow: 4\n");
        List<Long> sequences = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch firstBatch = new CountDownLatch(4);
        CountDownLatch idleBatch = new CountDownLatch(6);
        createConsumer(
                        "t",
                        "sub",
                        (data, ts) -> {
                            sequences.add(ByteBuffer.wrap(data, 12, 8).getLong());
                            firstBatch.countDown();
                            idleBatch.countDown();
                        })
                .join();
        BenchmarkProducer producer = driver.createProducer("t").join();
        // Readiness probe must bypass reorderWindow immediately
        CountDownLatch probeLatch = new CountDownLatch(1);
        createConsumer("probe-t", "sub", (data, ts) -> probeLatch.countDown()).join();
        driver.createProducer("probe-t").join().sendAsync(Optional.of("key"), new byte[10]).join();
        assertTrue(probeLatch.await(2, TimeUnit.SECONDS));

        for (long seq = 0; seq < 4; seq++) {
            producer.sendAsync(Optional.empty(), stampedPayload(1L, seq)).join();
        }
        assertTrue(firstBatch.await(2, TimeUnit.SECONDS));
        assertThat(sequences.subList(0, 4)).containsExactly(3L, 2L, 1L, 0L);

        // Partial window of 2 messages flushes after ~100ms idle
        producer.sendAsync(Optional.empty(), stampedPayload(1L, 4L)).join();
        producer.sendAsync(Optional.empty(), stampedPayload(1L, 5L)).join();
        assertTrue(idleBatch.await(2, TimeUnit.SECONDS));
        assertThat(sequences.subList(4, 6)).containsExactly(5L, 4L);

        // Remaining partial window drains on close()
        producer.sendAsync(Optional.empty(), stampedPayload(1L, 6L)).join();
        producer.sendAsync(Optional.empty(), stampedPayload(1L, 7L)).join();
        driver.close();
        assertThat(sequences.subList(6, 8)).containsExactly(7L, 6L);
    }

    @Test
    void reorderWindowSplitsWhenProducerSequenceSpanExceeds65536() throws Exception {
        initialize("mode: sync\nreorderWindow: 4\n");
        List<Long> sequences = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch delivered = new CountDownLatch(2);
        createConsumer(
                        "t",
                        "sub",
                        (data, ts) -> {
                            sequences.add(ByteBuffer.wrap(data, 12, 8).getLong());
                            delivered.countDown();
                        })
                .join();
        BenchmarkProducer producer = driver.createProducer("t").join();
        producer.sendAsync(Optional.empty(), stampedPayload(7L, 0L)).join();
        // Span 0..65536 is 65_537 > 65_536, so seq 0 must flush before seq 65536 joins
        producer.sendAsync(Optional.empty(), stampedPayload(7L, 65_536L)).join();
        driver.close();
        assertTrue(delivered.await(2, TimeUnit.SECONDS));
        assertThat(sequences).containsExactly(0L, 65_536L);
    }

    @Test
    void concurrentProducersKeepReorderWindowsInDrainOrderAndLoseNothingOnClose() throws Exception {
        int window = 8;
        int producers = 8;
        int perProducer = 2_000;
        initialize("mode: sync\nreorderWindow: " + window + "\n");
        // Deliveries are serialized by the reorder lock; read after close()
        List<long[]> deliveries = Collections.synchronizedList(new ArrayList<>());
        createConsumer(
                        "t",
                        "sub",
                        (data, ts) -> {
                            ByteBuffer buf = ByteBuffer.wrap(data);
                            deliveries.add(new long[] {buf.getLong(4), buf.getLong(12)});
                        })
                .join();
        List<Thread> threads = new ArrayList<>();
        for (int p = 0; p < producers; p++) {
            long producerId = p;
            BenchmarkProducer producer = driver.createProducer("t").join();
            threads.add(
                    Thread.ofPlatform()
                            .start(() -> {
                                for (long seq = 0; seq < perProducer; seq++) {
                                    producer.sendAsync(Optional.empty(), stampedPayload(producerId, seq)).join();
                                }
                            }));
        }
        for (Thread thread : threads) {
            thread.join();
        }
        driver.close();
        assertEquals(producers * perProducer, deliveries.size());
        assertThat(batchOrderViolation(deliveries, window)).isNull();
    }

    /*
     * Each delivered batch is a reversed, contiguous slice of drain order, so a producer's sequences in
     * one batch form a contiguous descending range of at most `window` values, and its batches ascend
     * without gaps. Batch boundaries are inferred per producer from the ascents, so idle-flushed partial
     * windows cannot cause a false failure.
     */
    private static @Nullable String batchOrderViolation(List<long[]> deliveries, int window) {
        // producer -> {top, bottom, base}: the current descending run and the next sequence it must end
        // at
        Map<Long, long[]> runs = new HashMap<>();
        for (long[] delivery : deliveries) {
            long producer = delivery[0];
            long seq = delivery[1];
            long[] run = runs.get(producer);
            if (run != null && seq == run[1] - 1) {
                if (run[0] - seq >= window) {
                    return "producer " + producer + " run from " + run[0] + " exceeds the window at " + seq;
                }
                run[1] = seq;
                continue;
            }
            long base = 0;
            if (run != null) {
                if (run[1] != run[2]) {
                    return "producer " + producer + " run " + run[0] + ".." + run[1] + " misses " + run[2];
                }
                base = run[0] + 1;
            }
            if (seq < base) {
                return "producer " + producer + " seq " + seq + " after a batch reached " + (base - 1);
            }
            runs.put(producer, new long[] {seq, seq, base});
        }
        for (Map.Entry<Long, long[]> entry : runs.entrySet()) {
            long[] run = entry.getValue();
            if (run[1] != run[2]) {
                return "producer "
                        + entry.getKey()
                        + " last run "
                        + run[0]
                        + ".."
                        + run[1]
                        + " misses "
                        + run[2];
            }
        }
        return null;
    }

    @Test
    void batchOrderViolationAcceptsPartialWindowsAndRejectsSwappedBatches() {
        // Producer 1 interleaves; a partial idle-flushed window {2} sits between full windows
        List<long[]> valid =
                List.of(
                        new long[] {0, 1},
                        new long[] {1, 0},
                        new long[] {0, 0},
                        new long[] {0, 2},
                        new long[] {0, 4},
                        new long[] {1, 1},
                        new long[] {0, 3});
        assertThat(batchOrderViolation(valid, 3)).isNull();
        List<long[]> swapped =
                List.of(new long[] {0, 3}, new long[] {0, 2}, new long[] {0, 1}, new long[] {0, 0});
        assertThat(batchOrderViolation(swapped, 2)).contains("exceeds the window");
        List<long[]> gap = List.of(new long[] {0, 1}, new long[] {0, 3}, new long[] {0, 2});
        assertThat(batchOrderViolation(gap, 2)).contains("misses 0");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "mode: unknown",
                "mode: \"\"",
                "queueCapacity: 0",
                "queueCapacity: -1",
                "threads: 0",
                "receiveRate: -1",
                "receiveRate: .inf",
                "receivePayloadSize: 0",
                "closeTimeoutMillis: 0",
                "captureFile: relative/path.ndjson",
                "captureFile: \"   \"",
                "delayMillis: -1",
                "duplicateEvery: -1",
                "reorderWindow: -1",
                "reorderWindow: 65537",
                "dropStampEvery: -1",
                "stallAfterMessages: -1",
                "stallDurationMillis: -1"
            })
    void rejectsInvalidConfiguration(String yaml) {
        assertThrows(IllegalArgumentException.class, () -> initialize(yaml + "\n"));
    }

    @Test
    void rejectsCreationBeforeInitializationAndInvalidPartitions() throws Exception {
        assertThrows(CompletionException.class, () -> driver.createProducer("topic").join());
        initialize("mode: sync\n");
        assertThrows(CompletionException.class, () -> driver.createTopic("topic", 0).join());
        assertThrows(IllegalStateException.class, () -> driver.initialize(configFile, registry));
    }

    private static byte[] stampedPayload(long producerId, long sequence) {
        byte[] payload = new byte[32];
        ByteBuffer buf = ByteBuffer.wrap(payload).order(ByteOrder.BIG_ENDIAN);
        buf.putInt(0x4F4D4256);
        buf.putLong(producerId);
        buf.putLong(sequence);
        return payload;
    }

    private static void await(CountDownLatch latch) {
        boolean interrupted = false;
        try {
            while (latch.getCount() != 0) {
                try {
                    if (!latch.await(5, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("Test callback was not released");
                    }
                } catch (InterruptedException ignored) {
                    interrupted = true;
                }
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
