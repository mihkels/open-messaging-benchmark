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

import io.github.mihkels.omb.driver.BenchmarkConsumer;
import io.github.mihkels.omb.driver.BenchmarkDriver;
import io.github.mihkels.omb.driver.BenchmarkProducer;
import io.github.mihkels.omb.driver.ConsumerCallback;
import io.github.mihkels.omb.driver.DriverConfigs;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.composite.CompositeMeterRegistry;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.ObjectMapper;

/**
 * In-process, broker-less loopback driver fixture for conformance testing and framework benchmarks.
 *
 * <p>Fans out delivered messages to each subscription on the target topic and round-robins within
 * each subscription. Supports {@code sync}, {@code async}, and {@code send-only} modes, independent
 * {@code receiveRate} generation, NDJSON {@code captureFile} recording, and deterministic fault
 * injection ({@code delayMillis}, {@code duplicateEvery}, {@code reorderWindow}, {@code
 * dropStampEvery}, {@code stallAfterMessages}, {@code stallDurationMillis}).
 */
public final class LoopbackBenchmarkDriver implements BenchmarkDriver {

    private static final int STAMP_LENGTH = 20;
    private static final int STAMP_MAGIC = 0x4F4D4256;
    private static final long MAX_REORDER_SPAN = 65_536L;
    private static final long REORDER_IDLE_MILLIS = 100L;
    private static final int PROBE_PAYLOAD_BYTES = 10;
    private static final String PROBE_KEY = "key";

    private static final VarHandle INT_BE =
            MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.BIG_ENDIAN);
    private static final VarHandle LONG_BE =
            MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final HexFormat HEX = HexFormat.of();

    // One counter per 128-byte line, so concurrent producers never write the same cache line.
    private static final int PAD = 16;
    // A power of two of at least twice the processors, so stripe() can mask the thread id.
    private static final int STRIPES =
            Integer.highestOneBit(Runtime.getRuntime().availableProcessors() * 2 - 1) << 1;

    /** YAML configuration for {@link LoopbackBenchmarkDriver}. */
    public static final class Configuration {
        public @Nullable String mode = "sync";
        public int queueCapacity = 1024;
        public int threads = 1;
        public double receiveRate;
        public int receivePayloadSize = 1024;
        public long closeTimeoutMillis = 5000;
        public @Nullable String captureFile;
        public long delayMillis;
        public int duplicateEvery;
        public int reorderWindow;
        public int dropStampEvery;
        public long stallAfterMessages;
        public long stallDurationMillis;
    }

    private final Object lifecycle = new Object();
    private final Object captureLock = new Object();
    private final Map<String, Topic> topics = new ConcurrentHashMap<>();
    private final AtomicLong receiveCursor = new AtomicLong();
    private final AtomicLong producerIds = new AtomicLong();
    private final AtomicLong sendSequence = new AtomicLong();
    private final AtomicBoolean stalled = new AtomicBoolean();
    // Sends register here before they check closed; close sets closed and then waits for every
    // stripe.
    private final AtomicLongArray inFlight = new AtomicLongArray(STRIPES * PAD);
    private volatile Consumer[] consumers = new Consumer[0];
    private volatile boolean initialized;
    private volatile boolean closed;
    private boolean deliver;
    // Only sequence-dependent faults advance the shared send counter, so plain runs avoid contention.
    private boolean sequenced;
    private Configuration configuration = new Configuration();
    private @Nullable ThreadPoolExecutor executor;
    private @Nullable ScheduledThreadPoolExecutor receiver;
    private @Nullable ReorderBuffer reorderBuffer;
    private @Nullable BufferedWriter captureWriter;
    // First capture write failure; guarded by captureLock. Once set the capture is incomplete.
    private @Nullable IOException captureFailure;
    private Counter sent;
    private Counter received;
    private Counter rejected;
    private Counter receiveErrors;

    /** Creates an uninitialized loopback driver instance. */
    public LoopbackBenchmarkDriver() {
        MeterRegistry noop = new CompositeMeterRegistry();
        this.sent = noop.counter("synthetic.sends");
        this.received = noop.counter("synthetic.receives");
        this.rejected = noop.counter("synthetic.rejections");
        this.receiveErrors = noop.counter("synthetic.receive.errors");
    }

    @SuppressWarnings("FutureReturnValueIgnored")
    @Override
    public void initialize(Path configurationFile, MeterRegistry registry) throws IOException {
        Configuration config = DriverConfigs.read(configurationFile, Configuration.class);
        validateConfiguration(config);
        BufferedWriter writer = null;
        try {
            synchronized (lifecycle) {
                if (initialized || closed) {
                    throw new IllegalStateException("Driver already initialized or closed");
                }
                // Opened only after the state check, so a rejected initialize never truncates the file.
                if (config.captureFile != null) {
                    writer = Files.newBufferedWriter(Path.of(config.captureFile), StandardCharsets.UTF_8);
                }
                configuration = config;
                captureWriter = writer;
                deliver = !"send-only".equals(config.mode);
                sequenced =
                        config.duplicateEvery > 0
                                || config.dropStampEvery > 0
                                || (config.stallAfterMessages > 0 && config.stallDurationMillis > 0);
                sent = registry.counter("synthetic.sends");
                received = registry.counter("synthetic.receives");
                rejected = registry.counter("synthetic.rejections");
                receiveErrors = registry.counter("synthetic.receive.errors");
                if ("async".equals(config.mode)) {
                    executor =
                            new ThreadPoolExecutor(
                                    config.threads,
                                    config.threads,
                                    0,
                                    TimeUnit.MILLISECONDS,
                                    new ArrayBlockingQueue<>(config.queueCapacity),
                                    daemonFactory("loopback-send"));
                }
                if (config.reorderWindow > 0 && deliver) {
                    reorderBuffer = new ReorderBuffer(config.reorderWindow);
                }
                initialized = true;
                if (config.receiveRate > 0) {
                    byte[] payload = new byte[config.receivePayloadSize];
                    receiver = new ScheduledThreadPoolExecutor(1, daemonFactory("loopback-receive"));
                    receiver.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
                    receiver.scheduleAtFixedRate(
                            () -> independentReceive(payload),
                            0,
                            Math.max(1, Math.round(1_000_000_000d / config.receiveRate)),
                            TimeUnit.NANOSECONDS);
                }
            }
        } catch (RuntimeException | Error e) {
            if (writer != null) {
                try {
                    writer.close();
                } catch (IOException suppressed) {
                    e.addSuppressed(suppressed);
                }
            }
            throw e;
        }
    }

    private static void validateConfiguration(@Nullable Configuration config) {
        if (config == null
                || !List.of("sync", "async", "send-only").contains(config.mode == null ? "" : config.mode)
                || config.queueCapacity <= 0
                || config.threads <= 0
                || !Double.isFinite(config.receiveRate)
                || config.receiveRate < 0
                || config.receivePayloadSize <= 0
                || config.closeTimeoutMillis <= 0
                || config.delayMillis < 0
                || config.duplicateEvery < 0
                || config.reorderWindow < 0
                || config.reorderWindow > MAX_REORDER_SPAN
                || config.dropStampEvery < 0
                || config.stallAfterMessages < 0
                || config.stallDurationMillis < 0) {
            throw new IllegalArgumentException("Invalid loopback driver configuration");
        }
        if (config.captureFile != null
                && (config.captureFile.isBlank() || !Path.of(config.captureFile).isAbsolute())) {
            throw new IllegalArgumentException("captureFile must be an absolute path");
        }
    }

    private static ThreadFactory daemonFactory(String prefix) {
        AtomicLong ids = new AtomicLong();
        return task -> {
            Thread thread = new Thread(task, prefix + "-" + ids.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
    }

    @Override
    public String getTopicNamePrefix() {
        return "synthetic";
    }

    @Override
    public Optional<String> clientLibrary() {
        return Optional.of("loopback");
    }

    @Override
    public boolean supportsHeaders() {
        return true;
    }

    @Override
    public boolean supportsPartitionTelemetry() {
        return false;
    }

    @Override
    public boolean supportsSharedSubscriptions() {
        return true;
    }

    private boolean available() {
        return initialized && !closed;
    }

    private static <T> CompletableFuture<T> unavailable() {
        return CompletableFuture.failedFuture(new IllegalStateException("Driver not running"));
    }

    @Override
    public CompletableFuture<Void> createTopic(String topic, int partitions) {
        synchronized (lifecycle) {
            if (!available()) {
                return unavailable();
            }
            if (partitions <= 0) {
                return CompletableFuture.failedFuture(
                        new IllegalArgumentException("partitions must be positive"));
            }
            topics.computeIfAbsent(topic, ignored -> new Topic());
            return CompletableFuture.completedFuture(null);
        }
    }

    @Override
    public CompletableFuture<BenchmarkProducer> createProducer(String topic) {
        synchronized (lifecycle) {
            if (!available()) {
                return unavailable();
            }
            Topic target = topics.computeIfAbsent(topic, ignored -> new Topic());
            // Each producer round-robins on its own cursor; distinct starts keep producers on different
            // consumers.
            AtomicLong cursor = new AtomicLong(producerIds.getAndIncrement());
            return CompletableFuture.completedFuture(
                    new BenchmarkProducer() {
                        @Override
                        public CompletableFuture<Void> sendAsync(Optional<String> key, byte[] payload) {
                            return send(topic, target, cursor, key, payload, null);
                        }

                        @Override
                        public CompletableFuture<Void> sendAsync(
                                Optional<String> key, byte[] payload, Map<String, byte[]> headers) {
                            return send(topic, target, cursor, key, payload, headers);
                        }

                        @Override
                        public void close() {
                            // Producers own no resources; the driver owns the executor.
                        }
                    });
        }
    }

    @Override
    public CompletableFuture<BenchmarkConsumer> createConsumer(
            String topic, String subscriptionName, ConsumerCallback callback) {
        synchronized (lifecycle) {
            if (!available()) {
                return unavailable();
            }
            Topic target = topics.computeIfAbsent(topic, ignored -> new Topic());
            Subscription subscription = target.byName.get(subscriptionName);
            if (subscription == null) {
                subscription = new Subscription();
                target.byName.put(subscriptionName, subscription);
                target.subscriptions = with(target.subscriptions, subscription);
            }
            Consumer consumer = new Consumer(subscription, callback);
            subscription.members = with(subscription.members, consumer);
            consumers = with(consumers, consumer);
            return CompletableFuture.completedFuture(consumer);
        }
    }

    private static <T> T[] with(T[] array, T element) {
        T[] copy = Arrays.copyOf(array, array.length + 1);
        copy[array.length] = element;
        return copy;
    }

    private static <T> T[] without(T[] array, T element) {
        return Arrays.stream(array)
                .filter(member -> !Objects.equals(member, element))
                .toArray(length -> Arrays.copyOf(array, length));
    }

    private static int stripe() {
        return (int) (Thread.currentThread().threadId() & (STRIPES - 1)) * PAD;
    }

    private CompletableFuture<Void> send(
            String topicName,
            Topic topic,
            AtomicLong cursor,
            Optional<String> key,
            byte[] payload,
            @Nullable Map<String, byte[]> headers) {
        int stripe = stripe();
        inFlight.getAndIncrement(stripe);
        if (!available()) {
            inFlight.getAndDecrement(stripe);
            return unavailable();
        }
        Send task =
                new Send(
                        new SendContext(topicName, topic, stripe, cursor.getAndIncrement(), key, headers),
                        payload,
                        System.currentTimeMillis());
        // Captured at submission, so a send the bounded queue rejects still gets its record.
        try {
            recordCapture(topicName, key, headers, payload);
        } catch (RuntimeException error) {
            task.fail(error);
            return task.completion;
        }
        if (executor == null) {
            task.run();
        } else {
            try {
                executor.execute(task);
            } catch (RejectedExecutionException error) {
                rejected.increment();
                task.fail(error);
            }
        }
        return task.completion;
    }

    private static boolean isProbe(
            Optional<String> key, byte[] payload, @Nullable Map<String, byte[]> headers) {
        if (key.isEmpty()
                || !PROBE_KEY.equals(key.get())
                || payload.length != PROBE_PAYLOAD_BYTES
                || (headers != null && !headers.isEmpty())) {
            return false;
        }
        for (byte b : payload) {
            if (b != 0) {
                return false;
            }
        }
        return true;
    }

    private void recordCapture(
            String topicName,
            Optional<String> key,
            @Nullable Map<String, byte[]> headers,
            byte[] payload) {
        BufferedWriter writer = captureWriter;
        if (writer == null) {
            return;
        }
        Map<String, String> headerStrings;
        if (headers == null || headers.isEmpty()) {
            headerStrings = Map.of();
        } else {
            headerStrings = new LinkedHashMap<>(headers.size());
            for (Map.Entry<String, byte[]> entry : headers.entrySet()) {
                headerStrings.put(entry.getKey(), new String(entry.getValue(), StandardCharsets.UTF_8));
            }
        }
        String stampHex = HEX.formatHex(payload, 0, Math.min(STAMP_LENGTH, payload.length));
        CaptureEntry record =
                new CaptureEntry(topicName, key.orElse(null), headerStrings, payload.length, stampHex);
        String line = JSON.writeValueAsString(record);
        synchronized (captureLock) {
            if (captureFailure != null) {
                throw new UncheckedIOException("Capture file is incomplete", captureFailure);
            }
            try {
                writer.write(line);
                writer.newLine();
            } catch (IOException e) {
                // Kept so close() cannot report a complete capture after a partial record
                captureFailure = e;
                throw new UncheckedIOException("Failed writing capture record for " + topicName, e);
            }
        }
    }

    private record CaptureEntry(
            String topic,
            @Nullable String key,
            Map<String, String> headers,
            int payloadLength,
            String stampHex) {}

    private static byte[] zeroStamp(byte[] source) {
        byte[] copy = source.clone();
        Arrays.fill(copy, 0, Math.min(STAMP_LENGTH, copy.length), (byte) 0);
        return copy;
    }

    private record SendContext(
            String topicName,
            Topic topic,
            int stripe,
            long cursorSequence,
            Optional<String> key,
            @Nullable Map<String, byte[]> headers) {}

    private final class Send implements Runnable {
        // Swapped in once the send settles so the retained future no longer pins the caller's payload
        private static final byte[] RELEASED = new byte[0];
        private final SendContext ctx;
        private final boolean probe;
        private byte[] payload;
        private final long timestamp;
        // Cancellation must not release caller-owned storage while a callback still uses it.
        private final CompletableFuture<Void> completion =
                new CompletableFuture<>() {
                    @Override
                    public boolean cancel(boolean mayInterruptIfRunning) {
                        return false;
                    }
                };

        Send(SendContext ctx, byte[] payload, long timestamp) {
            this.ctx = ctx;
            this.probe = isProbe(ctx.key(), payload, ctx.headers());
            this.payload = payload;
            this.timestamp = timestamp;
        }

        @Override
        public void run() {
            try {
                byte[] sourcePayload = payload;
                if (probe) {
                    if (deliver) {
                        deliverToSubscriptions(
                                ctx.topic(), ctx.cursorSequence(), sourcePayload, timestamp, false);
                    }
                    sent.increment();
                    payload = RELEASED;
                    completion.complete(null);
                    return;
                }

                long n = sequenced ? sendSequence.incrementAndGet() : 0;
                if (configuration.stallAfterMessages > 0
                        && configuration.stallDurationMillis > 0
                        && n == configuration.stallAfterMessages
                        && stalled.compareAndSet(false, true)) {
                    Thread.sleep(configuration.stallDurationMillis);
                }
                if (configuration.delayMillis > 0) {
                    Thread.sleep(configuration.delayMillis);
                }

                boolean duplicate =
                        sequenced
                                && configuration.duplicateEvery > 0
                                && (n % configuration.duplicateEvery == 0);
                boolean dropStamp =
                        sequenced
                                && configuration.dropStampEvery > 0
                                && (n % configuration.dropStampEvery == 0);
                byte[] deliveredPayload = dropStamp ? zeroStamp(sourcePayload) : sourcePayload;

                if (deliver) {
                    ReorderBuffer buffer = reorderBuffer;
                    if (buffer != null) {
                        byte[] ownedPayload = dropStamp ? deliveredPayload : deliveredPayload.clone();
                        buffer.add(
                                new BufferedDelivery(
                                        ctx.topic(), ctx.cursorSequence(), ownedPayload, timestamp, duplicate));
                    } else {
                        deliverToSubscriptions(
                                ctx.topic(), ctx.cursorSequence(), deliveredPayload, timestamp, duplicate);
                    }
                }
                sent.increment();
                payload = RELEASED;
                completion.complete(null);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                payload = RELEASED;
                completion.completeExceptionally(e);
            } catch (Throwable failure) {
                payload = RELEASED;
                completion.completeExceptionally(failure);
            } finally {
                inFlight.getAndDecrement(ctx.stripe());
            }
        }

        void fail(Throwable failure) {
            payload = RELEASED;
            completion.completeExceptionally(failure);
            inFlight.getAndDecrement(ctx.stripe());
        }
    }

    private void deliverToSubscriptions(
            Topic topic, long sequence, byte[] payload, long timestamp, boolean duplicate) {
        for (Subscription subscription : topic.subscriptions) {
            subscription.deliver(sequence, payload, timestamp, duplicate);
        }
    }

    private static final class BufferedDelivery {
        private final Topic topic;
        private final long sequence;
        private final byte[] payload;
        private final long timestamp;
        private final boolean duplicate;

        private BufferedDelivery(
                Topic topic, long sequence, byte[] payload, long timestamp, boolean duplicate) {
            this.topic = topic;
            this.sequence = sequence;
            this.payload = payload;
            this.timestamp = timestamp;
            this.duplicate = duplicate;
        }

        Topic topic() {
            return topic;
        }

        long sequence() {
            return sequence;
        }

        byte[] payload() {
            return payload;
        }

        long timestamp() {
            return timestamp;
        }

        boolean duplicate() {
            return duplicate;
        }
    }

    private record SeqBounds(long min, long max) {}

    private static final int MAX_PENDING_BATCHES = 64;

    private final class ReorderBuffer {
        private final int windowSize;
        private final Object lock = new Object();
        private final List<BufferedDelivery> window = new ArrayList<>();
        private final Map<Long, SeqBounds> producerBounds = new HashMap<>();
        private final ExecutorService flusher =
                Executors.newSingleThreadExecutor(daemonFactory("loopback-reorder-flush"));
        private final ScheduledThreadPoolExecutor idleTimer =
                new ScheduledThreadPoolExecutor(1, daemonFactory("loopback-reorder-timer"));
        // Bounds queued batches; a full backlog blocks the sender, so a paused or slow consumer
        // applies backpressure instead of growing the heap
        private final Semaphore backlog = new Semaphore(MAX_PENDING_BATCHES);
        private long generation;

        ReorderBuffer(int windowSize) {
            this.windowSize = windowSize;
            this.idleTimer.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
        }

        @SuppressWarnings("FutureReturnValueIgnored")
        void add(BufferedDelivery entry) {
            long scheduledGen = -1;
            synchronized (lock) {
                byte[] p = entry.payload();
                if (p.length >= STAMP_LENGTH && (int) INT_BE.get(p, 0) == STAMP_MAGIC) {
                    long producerId = (long) LONG_BE.get(p, 4);
                    long seq = (long) LONG_BE.get(p, 12);
                    SeqBounds current = producerBounds.get(producerId);
                    if (current != null) {
                        long nextMin = Math.min(current.min(), seq);
                        long nextMax = Math.max(current.max(), seq);
                        if (nextMax - nextMin + 1 > MAX_REORDER_SPAN) {
                            submitFlush(drainLocked());
                        }
                    }
                    SeqBounds updated = producerBounds.get(producerId);
                    if (updated == null) {
                        producerBounds.put(producerId, new SeqBounds(seq, seq));
                    } else {
                        producerBounds.put(
                                producerId,
                                new SeqBounds(Math.min(updated.min(), seq), Math.max(updated.max(), seq)));
                    }
                }
                window.add(entry);
                generation++;
                // Batches are queued under the lock that drained them, so windows flush in drain order
                // and close() cannot shut the flusher down between a drain and its submission.
                if (window.size() >= windowSize) {
                    submitFlush(drainLocked());
                } else {
                    scheduledGen = generation;
                }
            }
            if (scheduledGen >= 0) {
                long targetGen = scheduledGen;
                if (!idleTimer.isShutdown()) {
                    try {
                        idleTimer.schedule(
                                () -> flushIfIdle(targetGen), REORDER_IDLE_MILLIS, TimeUnit.MILLISECONDS);
                    } catch (RejectedExecutionException _) {
                        // Driver is closing; close() drains remaining items.
                    }
                }
            }
        }

        private void flushIfIdle(long expectedGen) {
            synchronized (lock) {
                if (generation == expectedGen && !window.isEmpty()) {
                    submitFlush(drainLocked());
                }
            }
        }

        private List<BufferedDelivery> drainLocked() {
            List<BufferedDelivery> copy = List.copyOf(window);
            window.clear();
            producerBounds.clear();
            generation++;
            return copy;
        }

        private void submitFlush(List<BufferedDelivery> batch) {
            if (batch.isEmpty() || flusher.isShutdown()) {
                return;
            }
            if (!acquireBacklogSlot()) {
                return;
            }
            try {
                flusher.execute(() -> {
                    try {
                        deliverReversed(batch);
                    } finally {
                        backlog.release();
                    }
                });
            } catch (RejectedExecutionException _) {
                // Driver close already shut down flusher after timeout.
                backlog.release();
            }
        }

        // Waits for a backlog slot; gives up once close() shuts the flusher down
        private boolean acquireBacklogSlot() {
            try {
                while (!backlog.tryAcquire(10, TimeUnit.MILLISECONDS)) {
                    if (flusher.isShutdown()) {
                        return false;
                    }
                }
                return true;
            } catch (InterruptedException _) {
                Thread.currentThread().interrupt();
                return false;
            }
        }

        private void deliverReversed(List<BufferedDelivery> batch) {
            for (int i = batch.size() - 1; i >= 0; i--) {
                BufferedDelivery entry = batch.get(i);
                try {
                    deliverToSubscriptions(
                            entry.topic(),
                            entry.sequence(),
                            entry.payload(),
                            entry.timestamp(),
                            entry.duplicate());
                } catch (Throwable _) {
                    receiveErrors.increment();
                }
            }
        }

        void drainAndClose(long deadlineNanos) throws InterruptedException, TimeoutException {
            idleTimer.shutdownNow();
            synchronized (lock) {
                submitFlush(drainLocked());
                flusher.shutdown();
            }
            long waitNanos = Math.max(1L, deadlineNanos - System.nanoTime());
            if (!flusher.awaitTermination(waitNanos, TimeUnit.NANOSECONDS)) {
                flusher.shutdownNow();
                throw new TimeoutException("Reorder flush still running");
            }
        }

        void forceShutdown() {
            idleTimer.shutdownNow();
            flusher.shutdownNow();
        }
    }

    private static final class Topic {
        // Written under lifecycle; the send path only reads the published arrays.
        private final Map<String, Subscription> byName = new HashMap<>();
        private volatile Subscription[] subscriptions = new Subscription[0];
    }

    private static final class Subscription {
        private volatile Consumer[] members = new Consumer[0];

        void deliver(long sequence, byte[] payload, long timestamp, boolean duplicate) {
            Consumer[] snapshot = members;
            if (snapshot.length == 0) {
                return;
            }
            int start = (int) Math.floorMod(sequence, (long) snapshot.length);
            for (int i = 0; i < snapshot.length; i++) {
                Consumer selected = snapshot[(start + i) % snapshot.length];
                if (selected.deliver(payload, timestamp)) {
                    if (duplicate) {
                        selected.deliver(payload, timestamp);
                    }
                    return;
                }
            }
        }
    }

    private final class Consumer implements BenchmarkConsumer {
        private final Subscription subscription;
        private final ConsumerCallback callback;
        private boolean stopped;

        Consumer(Subscription subscription, ConsumerCallback callback) {
            this.subscription = subscription;
            this.callback = callback;
        }

        synchronized boolean deliver(byte[] payload, long timestamp) {
            if (stopped) {
                return false;
            }
            callback.messageReceived(payload, timestamp);
            received.increment();
            return true;
        }

        @Override
        public synchronized void close() {
            stopped = true;
            synchronized (lifecycle) {
                subscription.members = without(subscription.members, this);
                consumers = without(consumers, this);
            }
        }
    }

    private void independentReceive(byte[] payload) {
        Consumer[] snapshot = consumers;
        if (snapshot.length == 0) {
            return;
        }
        int index = (int) Math.floorMod(receiveCursor.getAndIncrement(), (long) snapshot.length);
        try {
            snapshot[index].deliver(payload, System.currentTimeMillis());
        } catch (Throwable _) {
            receiveErrors.increment();
        }
    }

    @Override
    public void close() throws IOException, InterruptedException {
        synchronized (lifecycle) {
            if (closed) {
                return;
            }
            closed = true;
            if (!initialized) {
                return;
            }
        }
        long deadline =
                System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(configuration.closeTimeoutMillis);
        if (receiver != null) {
            receiver.shutdownNow();
        }
        if (executor != null) {
            executor.shutdown();
        }
        try {
            awaitSends(deadline);
            if (executor != null
                    && !executor.awaitTermination(
                            Math.max(1, deadline - System.nanoTime()), TimeUnit.NANOSECONDS)) {
                throw new TimeoutException("Send executor still running");
            }
            if (reorderBuffer != null) {
                reorderBuffer.drainAndClose(deadline);
            }
            if (receiver != null
                    && !receiver.awaitTermination(
                            Math.max(1, deadline - System.nanoTime()), TimeUnit.NANOSECONDS)) {
                throw new TimeoutException("Receive callback still running");
            }
        } catch (TimeoutException | InterruptedException failure) {
            if (executor != null) {
                for (Runnable pending : executor.shutdownNow()) {
                    ((Send) pending).fail(failure);
                }
            }
            if (reorderBuffer != null) {
                reorderBuffer.forceShutdown();
            }
            if (failure instanceof InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                releaseResources(interrupted);
                throw interrupted;
            }
            // Running callbacks retain their send future/payload until they return, even after timeout.
            IOException timeout =
                    new IOException("Loopback driver did not drain before its close deadline", failure);
            releaseResources(timeout);
            throw timeout;
        } catch (RuntimeException failure) {
            releaseResources(failure);
            throw failure;
        }
        releaseResources(null);
    }

    // Closes the capture file and drops topics; a capture failure is suppressed into the primary
    // shutdown failure, if there is one, and thrown otherwise
    private void releaseResources(@Nullable Throwable primary) throws IOException {
        try {
            closeCaptureWriter();
        } catch (IOException captureClose) {
            if (primary == null) {
                throw captureClose;
            }
            primary.addSuppressed(captureClose);
        } finally {
            synchronized (lifecycle) {
                consumers = new Consumer[0];
            }
            topics.clear();
        }
    }

    private void closeCaptureWriter() throws IOException {
        BufferedWriter writer = captureWriter;
        captureWriter = null;
        if (writer != null) {
            synchronized (captureLock) {
                // close() flushes and still releases the file when that flush fails
                writer.close();
                if (captureFailure != null) {
                    throw new IOException("Capture file is incomplete", captureFailure);
                }
            }
        }
    }

    // A stripe seen at zero after closed is set stays zero: a later send sees closed and backs out.
    private void awaitSends(long deadline) throws InterruptedException, TimeoutException {
        for (int stripe = 0; stripe < STRIPES * PAD; stripe += PAD) {
            while (inFlight.get(stripe) != 0) {
                if (deadline - System.nanoTime() <= 0) {
                    throw new TimeoutException("Sends still in flight");
                }
                Thread.sleep(1);
            }
        }
    }
}
