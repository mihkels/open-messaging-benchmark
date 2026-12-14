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
package io.github.mihkels.omb.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import io.github.mihkels.omb.driver.AbandonableCreation;
import io.github.mihkels.omb.driver.BenchmarkConsumer;
import io.github.mihkels.omb.driver.BenchmarkDriver;
import io.github.mihkels.omb.driver.BenchmarkProducer;
import io.github.mihkels.omb.driver.ConsumerCallback;
import io.github.mihkels.omb.driver.RebalanceEvent;
import io.github.mihkels.omb.driver.SendResult;
import io.github.mihkels.omb.driver.ResourceCreator;
import io.github.mihkels.omb.utils.distributor.KeyDistribution;
import io.github.mihkels.omb.utils.distributor.KeyDistributorType;
import io.github.mihkels.omb.utils.payload.MessageHeaders;
import io.github.mihkels.omb.utils.payload.PayloadTemplates;
import io.github.mihkels.omb.worker.commands.ConsumerAssignment;
import io.github.mihkels.omb.worker.commands.CountersStats;
import io.github.mihkels.omb.worker.commands.DriverCapabilities;
import io.github.mihkels.omb.worker.commands.DriverInfo;
import io.github.mihkels.omb.worker.commands.PartitionPeriod;
import io.github.mihkels.omb.worker.commands.PeriodStats;
import io.github.mihkels.omb.worker.commands.ProducerWorkAssignment;
import io.github.mihkels.omb.worker.commands.RebalanceKind;
import io.github.mihkels.omb.worker.commands.RunPhase;
import io.github.mihkels.omb.worker.commands.TopicSubscription;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.dataformat.yaml.YAMLFactory;

class LocalWorkerLifecycleTest {
    @TempDir Path directory;

    @AfterEach
    void clearFixtures() {
        FixtureDriver.fixtures.clear();
    }

    @Test
    @Timeout(10)
    void latencyTimersUpdateWithoutAStatsPoll() throws Exception {
        PrometheusMeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        WorkerStats stats = new WorkerStats(registry);
        try (LocalWorker ignored =
                new LocalWorker(stats, Duration.ofSeconds(5), Duration.ofSeconds(5), Duration.ofSeconds(5))) {
            stats.recordProducerSuccess(128, 0, 1_000, 2_000);
            var timer = registry.get("produce_latency").timer();
            while (timer.count() == 0) {
                Thread.sleep(50);
            }
            assertThat(timer.count()).isEqualTo(1);
        } finally {
            registry.close();
        }
    }

    @Test
    void interruptsRateWaitAndWaitsForOutstandingCompletion() throws Exception {
        BenchmarkProducer producer = mock(BenchmarkProducer.class);
        CompletableFuture<Void> send = new CompletableFuture<>();
        CountDownLatch sent = new CountDownLatch(1);
        CountDownLatch closed = new CountDownLatch(1);
        when(producer.sendAsync(any(), any()))
                .thenAnswer(ignored -> {
                    sent.countDown();
                    return send;
                });
        doAnswer(
                        ignored -> {
                            closed.countDown();
                            return null;
                        })
                .when(producer)
                .close();
        Scenario scenario = new Scenario(List.of(producer));
        try (LocalWorker worker = worker(scenario, Duration.ofSeconds(2))) {
            worker.createProducers(List.of("topic"));
            worker.startLoad(assignment());
            assertThat(sent.await(1, TimeUnit.SECONDS)).isTrue();

            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread stopper = thread(worker::stopAll, failure);
            assertThat(closed.await(1, TimeUnit.SECONDS)).isTrue();
            stopper.join(100);
            assertThat(stopper.isAlive()).isTrue();
            send.complete(null);
            stopper.join(5000);
            assertThat(stopper.isAlive()).isFalse();
            assertThat(failure.get()).isNull();
            verify(producer, times(1)).sendAsync(any(), any());
            worker.stopAll();
            verify(producer, times(1)).close();
        }
    }

    @Test
    void adjustsPublishRateAndResetsPeriodAndCumulativeStats() throws Exception {
        BenchmarkProducer producer = mock(BenchmarkProducer.class);
        when(producer.sendAsync(any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        try (LocalWorker worker = worker(new Scenario(List.of(producer)), Duration.ofSeconds(2))) {
            worker.createProducers(List.of("topic"));
            worker.resetStats();
            assertThat(worker.getCountersStats().messagesSent()).isZero();
            assertThat(worker.getPeriodStats().messagesSent()).isZero();
            assertThat(worker.getCumulativeLatencies().publishLatency.getTotalCount()).isZero();

            worker.startLoad(
                    new ProducerWorkAssignment(List.of(new byte[8]), 2, KeyDistributorType.NO_KEY));
            waitUntil(() -> worker.getCountersStats().messagesSent() > 0);

            // At the initial 2 msg/s only a handful of sends fit in the wait; reaching 200 shows
            // the running producer task picked up the new rate (#266)
            worker.adjustPublishRate(10_000);
            waitUntil(() -> worker.getCountersStats().messagesSent() >= 200);
        }
    }

    @Test
    void propagatesProducerAndConsumerCreationFailures() throws Exception {
        Scenario scenario = new Scenario(List.of());
        scenario.createProducers =
                () -> CompletableFuture.failedFuture(new IOException("producer creation failed"));
        scenario.createConsumers =
                () -> CompletableFuture.failedFuture(new IOException("consumer creation failed"));

        try (LocalWorker worker = worker(scenario, Duration.ofSeconds(2))) {
            assertThatThrownBy(() -> worker.createProducers(List.of("topic")))
                    .hasRootCauseMessage("producer creation failed");
            assertThatThrownBy(() -> worker.createConsumers(assignmentForConsumer()))
                    .hasRootCauseMessage("consumer creation failed");
            worker.stopAll();
            assertThat(scenario.closeCount.get()).isEqualTo(1);
            assertThat(worker.canReuseAfterFailure()).isTrue();
        }
    }

    // SEM-MSG-02: per-producer KEY_ROUND_ROBIN cycles the 10_000-key pool
    @Test
    void producersDoNotShareAKeyDistributor() throws Exception {
        int producerCount = Runtime.getRuntime().availableProcessors() * 2 + 1;
        int keysPerProducer = 50;
        List<List<String>> keys = new ArrayList<>();
        List<BenchmarkProducer> producers = new ArrayList<>();
        for (int i = 0; i < producerCount; i++) {
            List<String> producerKeys = java.util.Collections.synchronizedList(new ArrayList<>());
            keys.add(producerKeys);
            BenchmarkProducer producer = mock(BenchmarkProducer.class);
            when(producer.sendAsync(any(), any()))
                    .thenAnswer(invocation -> {
                        java.util.Optional<String> key = invocation.getArgument(0);
                        producerKeys.add(key.orElseThrow());
                        return CompletableFuture.completedFuture(null);
                    });
            producers.add(producer);
        }

        try (LocalWorker worker = worker(new Scenario(producers), Duration.ofSeconds(2))) {
            worker.createProducers(java.util.Collections.nCopies(producerCount, "topic"));
            worker.startLoad(
                    // A rate the producers can keep lets them park between sends; a saturating rate never
                    // parks, so producers holding a carrier thread can starve the others past the deadline.
                    new ProducerWorkAssignment(
                            List.of(new byte[8]), 20_000, KeyDistributorType.KEY_ROUND_ROBIN));
            waitUntil(() -> keys.stream().allMatch(k -> k.size() >= keysPerProducer));
            worker.stopAll();
        }

        List<String> expected = List.copyOf(keys.getFirst().subList(0, keysPerProducer));
        for (List<String> producerKeys : keys) {
            assertThat(producerKeys.subList(0, keysPerProducer)).containsExactlyElementsOf(expected);
        }
    }

    @Test
    void producersUseConfiguredZipfianKeys() throws Exception {
        List<String> keys = java.util.Collections.synchronizedList(new ArrayList<>());
        BenchmarkProducer producer = mock(BenchmarkProducer.class);
        when(producer.sendAsync(any(), any()))
                .thenAnswer(invocation -> {
                    java.util.Optional<String> key = invocation.getArgument(0);
                    keys.add(key.orElseThrow());
                    return CompletableFuture.completedFuture(null);
                });
        try (LocalWorker worker = worker(new Scenario(List.of(producer)), Duration.ofSeconds(2))) {
            worker.createProducers(List.of("topic"));
            worker.startLoad(
                    new ProducerWorkAssignment(
                            PayloadTemplates.of(List.of(new byte[8]), null),
                            10_000,
                            KeyDistributorType.ZIPFIAN,
                            new KeyDistribution(1, 0.99)));
            waitUntil(() -> keys.size() >= 20);
            worker.stopAll();
        }
        assertThat(keys).containsOnly("zipf-0");
    }

    @Test
    void ignoresCallbacksFromAnEarlierRun() throws Exception {
        BenchmarkConsumer firstConsumer = mock(BenchmarkConsumer.class);
        Scenario first = new Scenario(List.of());
        first.consumers = List.of(firstConsumer);
        try (LocalWorker worker = worker(first, Duration.ofSeconds(2))) {
            worker.createConsumers(assignmentForConsumer());
            ConsumerCallback oldCallback = first.callback;
            oldCallback.messageReceived(new byte[8], System.currentTimeMillis());
            assertThat(worker.getCountersStats().messagesReceived()).isEqualTo(1);
            worker.stopAll();

            Scenario second = new Scenario(List.of());
            initialize(worker, second);
            oldCallback.messageReceived(new byte[8], System.currentTimeMillis());
            assertThat(worker.getCountersStats().messagesReceived()).isZero();
            worker.createConsumers(assignmentForConsumer());
            second.callback.messageReceived(new byte[8], System.currentTimeMillis());
            assertThat(worker.getCountersStats().messagesReceived()).isEqualTo(1);
        }
    }

    // SEM-MSG-08: pauseConsumers blocks callbacks after recording until resumed or stopped
    @Test
    void resumesPausedCallbacksBeforeReset() throws Exception {
        Scenario scenario = new Scenario(List.of());
        scenario.consumers = List.of(mock(BenchmarkConsumer.class));
        try (LocalWorker worker = worker(scenario, Duration.ofSeconds(2))) {
            worker.createConsumers(assignmentForConsumer());
            worker.pauseConsumers();
            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread callback =
                    thread(
                            () -> scenario.callback.messageReceived(new byte[8], System.currentTimeMillis()),
                            failure);
            waitUntil(() -> worker.getCountersStats().messagesReceived() == 1);
            assertThat(callback.isAlive()).isTrue();
            worker.stopAll();
            callback.join(1000);
            assertThat(callback.isAlive()).isFalse();
            assertThat(failure.get()).isNull();
        }
    }

    @Test
    void waitsForCreationTaskToExitAndClosesItsLateResult() throws Exception {
        BenchmarkProducer producer = mock(BenchmarkProducer.class);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Scenario scenario = new Scenario(List.of());
        scenario.createProducers =
                () -> {
                    entered.countDown();
                    awaitIgnoringInterrupts(release);
                    return CompletableFuture.completedFuture(List.of(producer));
                };
        try (LocalWorker worker = worker(scenario, Duration.ofSeconds(2))) {
            AtomicReference<Throwable> creationFailure = new AtomicReference<>();
            Thread creation = thread(() -> worker.createProducers(List.of("topic")), creationFailure);
            assertThat(entered.await(1, TimeUnit.SECONDS)).isTrue();
            AtomicReference<Throwable> stopFailure = new AtomicReference<>();
            Thread stopper = thread(worker::stopAll, stopFailure);
            stopper.join(100);
            assertThat(stopper.isAlive()).isTrue();
            release.countDown();
            stopper.join(5000);
            creation.join(1000);
            assertThat(stopper.isAlive()).isFalse();
            assertThat(creation.isAlive()).isFalse();
            assertThat(creationFailure.get()).isNotNull();
            assertThat(stopFailure.get()).isNull();
            verify(producer, times(1)).close();
        } finally {
            release.countDown();
        }
    }

    @Test
    void closesLateAsynchronousCreationWithoutDiscardingItsFuture() throws Exception {
        BenchmarkProducer producer = mock(BenchmarkProducer.class);
        CompletableFuture<List<BenchmarkProducer>> creation = new CompletableFuture<>();
        Scenario scenario = new Scenario(List.of());
        scenario.createProducers = () -> creation;
        try (LocalWorker worker = worker(scenario, Duration.ofSeconds(2))) {
            AtomicReference<Throwable> creationFailure = new AtomicReference<>();
            Thread creator = thread(() -> worker.createProducers(List.of("topic")), creationFailure);
            waitUntil(() -> scenario.producerCreationStarted.get() == 1);
            AtomicReference<Throwable> stopFailure = new AtomicReference<>();
            Thread stopper = thread(worker::stopAll, stopFailure);
            creator.join(1000);
            assertThat(creator.isAlive()).isFalse();
            assertThat(creation.isCancelled()).isFalse();
            stopper.join(100);
            assertThat(stopper.isAlive()).isTrue();
            creation.complete(List.of(producer));
            stopper.join(5000);
            creator.join(1000);
            assertThat(stopFailure.get()).isNull();
            assertThat(stopper.isAlive()).isFalse();
            assertThat(creationFailure.get()).isNotNull();
            verify(producer, times(1)).close();
        }
    }

    @Test
    void requestsCooperativeCreationAbandonmentAndWaitsForItsResult() throws Exception {
        BenchmarkProducer producer = mock(BenchmarkProducer.class);
        CountDownLatch abandoned = new CountDownLatch(1);
        class CooperativeCreation extends CompletableFuture<List<BenchmarkProducer>>
                implements AbandonableCreation {
            @Override
            public void abandonCreation() {
                abandoned.countDown();
            }
        }
        CooperativeCreation creation = new CooperativeCreation();
        Scenario scenario = new Scenario(List.of());
        scenario.createProducers = () -> creation;
        try (LocalWorker worker = worker(scenario, Duration.ofSeconds(2))) {
            AtomicReference<Throwable> creationFailure = new AtomicReference<>();
            Thread creator = thread(() -> worker.createProducers(List.of("topic")), creationFailure);
            waitUntil(() -> scenario.producerCreationStarted.get() == 1);
            AtomicReference<Throwable> stopFailure = new AtomicReference<>();
            Thread stopper = thread(worker::stopAll, stopFailure);
            assertThat(abandoned.await(1, TimeUnit.SECONDS)).isTrue();
            assertThat(creation.isCancelled()).isFalse();
            stopper.join(100);
            assertThat(stopper.isAlive()).isTrue();
            creation.complete(List.of(producer));
            stopper.join(5000);
            creator.join(1000);
            assertThat(stopFailure.get()).isNull();
            assertThat(stopper.isAlive()).isFalse();
            assertThat(creationFailure.get()).isNotNull();
            verify(producer, times(1)).close();
        }
    }

    @Test
    void reportsCleanupFailuresSuppressedOnAbandonedLegacyCreation() throws Exception {
        CountDownLatch dispatched = new CountDownLatch(1);
        class CooperativeCreation extends CompletableFuture<List<BenchmarkProducer>>
                implements AbandonableCreation {
            @Override
            public void abandonCreation() {
                var cancellation = new java.util.concurrent.CancellationException("creation abandoned");
                cancellation.addSuppressed(new IOException("partial producer close failed"));
                completeExceptionally(cancellation);
            }
        }
        CooperativeCreation creation = new CooperativeCreation();
        Scenario scenario = new Scenario(List.of());
        scenario.createProducers =
                () -> {
                    dispatched.countDown();
                    return creation;
                };
        try (LocalWorker worker = worker(scenario, Duration.ofSeconds(2))) {
            AtomicReference<Throwable> creationFailure = new AtomicReference<>();
            Thread creator = thread(() -> worker.createProducers(List.of("topic")), creationFailure);
            assertThat(dispatched.await(1, TimeUnit.SECONDS)).isTrue();
            Throwable stopFailure = catchThrowable(worker::stopAll);
            creator.join(1000);
            assertThat(stopFailure).hasStackTraceContaining("partial producer close failed");
            assertThat(worker.canReuseAfterFailure()).isFalse();
            assertThat(creationFailure.get()).isNotNull();
        }
    }

    @Test
    void timesOutPendingLegacyCreationWithoutDiscardingItsLateResult() throws Exception {
        BenchmarkProducer producer = mock(BenchmarkProducer.class);
        CompletableFuture<List<BenchmarkProducer>> creation = new CompletableFuture<>();
        Scenario scenario = new Scenario(List.of());
        scenario.createProducers = () -> creation;
        try (LocalWorker worker = worker(scenario, Duration.ofMillis(150))) {
            AtomicReference<Throwable> creationFailure = new AtomicReference<>();
            Thread creator = thread(() -> worker.createProducers(List.of("topic")), creationFailure);
            waitUntil(() -> scenario.producerCreationStarted.get() == 1);
            Throwable stopFailure = catchThrowable(worker::stopAll);
            creator.join(1000);
            assertThat(stopFailure)
                    .hasRootCauseInstanceOf(java.util.concurrent.TimeoutException.class)
                    .hasStackTraceContaining("Resource creation callbacks did not finish");
            assertThat(worker.canReuseAfterFailure()).isFalse();
            assertThat(creation.isCancelled()).isFalse();
            creation.complete(List.of(producer));
            verify(producer, times(1)).close();
            assertThat(creationFailure.get()).isNotNull();
        }
    }

    @Test
    void waitsForCancelledResourceBatchToDisposeItsLateCreation() throws Exception {
        BenchmarkProducer producer = mock(BenchmarkProducer.class);
        CompletableFuture<BenchmarkProducer> delayed = new CompletableFuture<>();
        CountDownLatch dispatched = new CountDownLatch(1);
        ResourceCreator<String, BenchmarkProducer> batch =
                new ResourceCreator<>(
                        "producer",
                        1,
                        0,
                        0,
                        topic -> {
                            dispatched.countDown();
                            return delayed;
                        });
        AtomicReference<CompletableFuture<List<BenchmarkProducer>>> result = new AtomicReference<>();
        Scenario scenario = new Scenario(List.of());
        scenario.createProducers =
                () -> {
                    CompletableFuture<List<BenchmarkProducer>> created = batch.create(List.of("topic"));
                    result.set(created);
                    return created;
                };
        try (LocalWorker worker = worker(scenario, Duration.ofSeconds(2))) {
            AtomicReference<Throwable> creationFailure = new AtomicReference<>();
            Thread creator = thread(() -> worker.createProducers(List.of("topic")), creationFailure);
            assertThat(dispatched.await(1, TimeUnit.SECONDS)).isTrue();
            AtomicReference<Throwable> stopFailure = new AtomicReference<>();
            Thread stopper = thread(worker::stopAll, stopFailure);
            waitUntil(() -> result.get() != null && result.get().isDone());
            stopper.join(100);
            assertThat(stopper.isAlive()).isTrue();
            delayed.complete(producer);
            stopper.join(5000);
            creator.join(1000);
            assertThat(stopFailure.get()).isNull();
            assertThat(stopper.isAlive()).isFalse();
            assertThat(creationFailure.get()).isNotNull();
            assertThat(worker.canReuseAfterFailure()).isTrue();
            verify(producer, times(1)).close();
        }
    }

    @Test
    void reportsFailureClosingCancelledResourceBatchLateResult() throws Exception {
        BenchmarkProducer producer = mock(BenchmarkProducer.class);
        doThrow(new IOException("late producer close failed")).when(producer).close();
        CompletableFuture<BenchmarkProducer> delayed = new CompletableFuture<>();
        CountDownLatch dispatched = new CountDownLatch(1);
        ResourceCreator<String, BenchmarkProducer> batch =
                new ResourceCreator<>(
                        "producer",
                        1,
                        0,
                        0,
                        topic -> {
                            dispatched.countDown();
                            return delayed;
                        });
        AtomicReference<CompletableFuture<List<BenchmarkProducer>>> result = new AtomicReference<>();
        Scenario scenario = new Scenario(List.of());
        scenario.createProducers =
                () -> {
                    CompletableFuture<List<BenchmarkProducer>> created = batch.create(List.of("topic"));
                    result.set(created);
                    return created;
                };
        try (LocalWorker worker = worker(scenario, Duration.ofSeconds(2))) {
            AtomicReference<Throwable> creationFailure = new AtomicReference<>();
            Thread creator = thread(() -> worker.createProducers(List.of("topic")), creationFailure);
            assertThat(dispatched.await(1, TimeUnit.SECONDS)).isTrue();
            AtomicReference<Throwable> stopFailure = new AtomicReference<>();
            Thread stopper = thread(worker::stopAll, stopFailure);
            waitUntil(() -> result.get() != null && result.get().isDone());
            delayed.complete(producer);
            stopper.join(5000);
            creator.join(1000);
            assertThat(stopper.isAlive()).isFalse();
            assertThat(stopFailure.get()).hasStackTraceContaining("late producer close failed");
            assertThat(creationFailure.get()).isNotNull();
            assertThat(worker.canReuseAfterFailure()).isFalse();
            verify(producer, times(1)).close();
        }
    }

    @Test
    void timesOutCancelledResourceBatchThatCannotQuiesce() throws Exception {
        BenchmarkProducer producer = mock(BenchmarkProducer.class);
        CompletableFuture<BenchmarkProducer> delayed = new CompletableFuture<>();
        CountDownLatch dispatched = new CountDownLatch(1);
        ResourceCreator<String, BenchmarkProducer> batch =
                new ResourceCreator<>(
                        "producer",
                        1,
                        0,
                        0,
                        topic -> {
                            dispatched.countDown();
                            return delayed;
                        });
        Scenario scenario = new Scenario(List.of());
        scenario.createProducers = () -> batch.create(List.of("topic"));
        try (LocalWorker worker = worker(scenario, Duration.ofMillis(200))) {
            AtomicReference<Throwable> creationFailure = new AtomicReference<>();
            Thread creator = thread(() -> worker.createProducers(List.of("topic")), creationFailure);
            assertThat(dispatched.await(1, TimeUnit.SECONDS)).isTrue();
            Throwable stopFailure = catchThrowable(worker::stopAll);
            creator.join(1000);
            assertThat(stopFailure)
                    .hasRootCauseInstanceOf(java.util.concurrent.TimeoutException.class)
                    .hasStackTraceContaining("Resource creation callbacks did not finish");
            assertThat(worker.canReuseAfterFailure()).isFalse();
            delayed.complete(producer);
            verify(producer, times(1)).close();
            assertThat(creationFailure.get()).isNotNull();
        }
    }

    @Test
    void rejectsReuseAfterOutstandingCallbacksTimeOut() throws Exception {
        BenchmarkProducer producer = mock(BenchmarkProducer.class);
        CompletableFuture<Void> send = new CompletableFuture<>();
        CountDownLatch sent = new CountDownLatch(1);
        when(producer.sendAsync(any(), any()))
                .thenAnswer(ignored -> {
                    sent.countDown();
                    return send;
                });
        Scenario scenario = new Scenario(List.of(producer));
        try (LocalWorker worker = worker(scenario, Duration.ofMillis(150))) {
            worker.createProducers(List.of("topic"));
            worker.startLoad(assignment());
            assertThat(sent.await(1, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(worker::stopAll)
                    .hasRootCauseMessage("Outstanding send or consumer callbacks did not finish");
            assertThatThrownBy(() -> initialize(worker, new Scenario(List.of())))
                    .hasMessageContaining("could not be safely stopped");
            send.complete(null);
        }
    }

    @Test
    void boundsCallbackGateSealingWhenAStatisticsUpdateStalls() throws Exception {
        WorkerStats stats = new WorkerStats(new PrometheusMeterRegistry(PrometheusConfig.DEFAULT));
        RunCallbacks callbacks = new RunCallbacks(stats, ignored -> {});
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        assertThat(callbacks.beginSend()).isTrue();
        Thread completion =
                Thread.ofVirtual()
                        .start(() ->
                                callbacks.completeSend(
                                        8,
                                        0,
                                        0,
                                        () -> {
                                            entered.countDown();
                                            awaitIgnoringInterrupts(release);
                                            return 0L;
                                        },
                                        null));
        try {
            assertThat(entered.await(1, TimeUnit.SECONDS)).isTrue();
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(150);
            assertThat(callbacks.seal(deadline)).isFalse();
        } finally {
            release.countDown();
            completion.join(2000);
        }
        assertThat(completion.isAlive()).isFalse();
        assertThat(callbacks.awaitQuiescence(System.nanoTime() + TimeUnit.SECONDS.toNanos(1))).isTrue();
    }

    @Test
    void sealingReleasesPausedConsumersButStillWaitsForOutstandingSends() throws Exception {
        WorkerStats stats = new WorkerStats(new PrometheusMeterRegistry(PrometheusConfig.DEFAULT));
        AtomicReference<Throwable> failure = new AtomicReference<>();
        RunCallbacks callbacks = new RunCallbacks(stats, failure::set);
        callbacks.pause();
        assertThat(callbacks.beginSend()).isTrue();
        Thread receiver = thread(() -> callbacks.receive(8, System.currentTimeMillis()), failure);
        boolean sendFinished = false;
        try {
            waitUntil(() -> stats.toCountersStats().messagesReceived() == 1);
            assertThat(receiver.isAlive()).isTrue();
            assertThat(callbacks.awaitQuiescence(System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(50)))
                    .isFalse();
            assertThat(callbacks.seal(System.nanoTime() + TimeUnit.SECONDS.toNanos(1))).isTrue();
            receiver.join(1000);
            assertThat(receiver.isAlive()).isFalse();
            assertThat(callbacks.awaitQuiescence(System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(50)))
                    .isFalse();
            callbacks.abortSend();
            sendFinished = true;
            assertThat(callbacks.awaitQuiescence(System.nanoTime() + TimeUnit.SECONDS.toNanos(1)))
                    .isTrue();
            assertThat(callbacks.beginSend()).isFalse();
            assertThat(failure.get()).isNull();
        } finally {
            callbacks.resume();
            if (!sendFinished) {
                callbacks.abortSend();
            }
            receiver.join(1000);
        }
    }

    @Test
    void reportsAnInterruptIgnoringProducerAndForbidsReuse() throws Exception {
        BenchmarkProducer producer = mock(BenchmarkProducer.class);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        when(producer.sendAsync(any(), any()))
                .thenAnswer(ignored -> {
                    entered.countDown();
                    awaitIgnoringInterrupts(release);
                    return CompletableFuture.completedFuture(null);
                });
        LocalWorker worker = worker(new Scenario(List.of(producer)), Duration.ofMillis(150));
        try {
            worker.createProducers(List.of("topic"));
            worker.startLoad(assignment());
            assertThat(entered.await(1, TimeUnit.SECONDS)).isTrue();
            Throwable failure = catchThrowable(worker::stopAll);
            assertThat(messages(failure)).contains("producer task did not exit after cancellation");
            assertThat(worker.canReuseAfterFailure()).isFalse();
            verify(producer).close();
        } finally {
            release.countDown();
            worker.close();
        }
    }

    @Test
    void propagatesUnexpectedTaskFailureButCountsOrdinarySendFailure() throws Exception {
        BenchmarkProducer broken = mock(BenchmarkProducer.class);
        when(broken.sendAsync(any(), any())).thenThrow(new IllegalStateException("unexpected send"));
        try (LocalWorker worker = worker(new Scenario(List.of(broken)), Duration.ofSeconds(2))) {
            worker.createProducers(List.of("topic"));
            worker.startLoad(assignment());
            waitUntil(() -> {
                try {
                    worker.getCountersStats();
                    return false;
                } catch (IllegalStateException e) {
                    return e.getMessage().contains("Producer or callback task failed");
                }
            });
            worker.stopAll();

            BenchmarkProducer failedSend = mock(BenchmarkProducer.class);
            when(failedSend.sendAsync(any(), any()))
                    .thenReturn(CompletableFuture.failedFuture(new IOException("ordinary failure")));
            initialize(worker, new Scenario(List.of(failedSend)));
            worker.createProducers(List.of("topic"));
            worker.startLoad(assignment());
            waitUntil(() -> worker.getCountersStats().messageSendErrors() == 1);
            assertThat(worker.getCountersStats().messagesSent()).isZero();
        }
    }

    @Test
    @Timeout(5)
    void readinessFailsPromptlyEvenIfAnotherProbeNeverCompletes() throws Exception {
        BenchmarkProducer waiting = mock(BenchmarkProducer.class);
        BenchmarkProducer failing = mock(BenchmarkProducer.class);
        CompletableFuture<Void> pending = new CompletableFuture<>();
        when(waiting.sendAsync(any(), any())).thenReturn(pending);
        when(failing.sendAsync(any(), any()))
                .thenReturn(CompletableFuture.failedFuture(new IOException("probe rejected")));
        doAnswer(
                        ignored -> {
                            pending.completeExceptionally(new IOException("closed"));
                            return null;
                        })
                .when(waiting)
                .close();
        try (LocalWorker worker =
                worker(new Scenario(List.of(waiting, failing)), Duration.ofSeconds(2))) {
            worker.createProducers(List.of("first", "second"));
            assertThatThrownBy(worker::probeProducers).hasRootCauseMessage("probe rejected");
            assertThat(pending).isNotDone();
        }
    }

    @Test
    @Timeout(5)
    void failedProbeIsNotBlockedByAnotherProducersSendCall() throws Exception {
        BenchmarkProducer failing = mock(BenchmarkProducer.class);
        BenchmarkProducer waiting = mock(BenchmarkProducer.class);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        when(failing.sendAsync(any(), any()))
                .thenAnswer(ignored -> {
                    assertThat(entered.await(1, TimeUnit.SECONDS)).isTrue();
                    return CompletableFuture.failedFuture(new IOException("probe rejected"));
                });
        when(waiting.sendAsync(any(), any()))
                .thenAnswer(ignored -> {
                    entered.countDown();
                    awaitIgnoringInterrupts(release);
                    return CompletableFuture.completedFuture(null);
                });
        LocalWorker worker = worker(new Scenario(List.of(failing, waiting)), Duration.ofSeconds(2));
        try {
            worker.createProducers(List.of("first", "second"));
            assertThatThrownBy(worker::probeProducers).hasRootCauseMessage("probe rejected");
            assertThat(release.getCount()).isEqualTo(1);
        } finally {
            release.countDown();
            worker.close();
        }
    }

    @Test
    void boundsAReadinessProbeWhoseSendCallBlocks() throws Exception {
        BenchmarkProducer producer = mock(BenchmarkProducer.class);
        CountDownLatch release = new CountDownLatch(1);
        when(producer.sendAsync(any(), any()))
                .thenAnswer(ignored -> {
                    awaitIgnoringInterrupts(release);
                    return CompletableFuture.completedFuture(null);
                });
        LocalWorker worker =
                new LocalWorker(
                        new PrometheusMeterRegistry(PrometheusConfig.DEFAULT),
                        Duration.ofSeconds(2),
                        Duration.ofMillis(150));
        initialize(worker, new Scenario(List.of(producer)));
        try {
            worker.createProducers(List.of("topic"));
            assertThatThrownBy(worker::probeProducers)
                    .hasRootCauseInstanceOf(java.util.concurrent.TimeoutException.class);
        } finally {
            release.countDown();
            worker.close();
        }
    }

    @Test
    void attemptsEveryCloseAndPreservesFailures() throws Exception {
        BenchmarkProducer first = mock(BenchmarkProducer.class);
        BenchmarkProducer second = mock(BenchmarkProducer.class);
        BenchmarkConsumer consumer = mock(BenchmarkConsumer.class);
        doThrow(new IOException("first close")).when(first).close();
        doThrow(new IOException("second close")).when(second).close();
        doThrow(new IOException("consumer close")).when(consumer).close();
        Scenario scenario = new Scenario(List.of(first, second));
        scenario.consumers = List.of(consumer);
        scenario.closeFailure = new IOException("driver close");
        try (LocalWorker worker = worker(scenario, Duration.ofSeconds(2))) {
            worker.createProducers(List.of("first", "second"));
            worker.createConsumers(assignmentForConsumer());
            Throwable failure = catchThrowable(worker::stopAll);
            assertThat(messages(failure))
                    .contains("first close", "second close", "consumer close", "driver close");
            verify(first).close();
            verify(second).close();
            verify(consumer).close();
            assertThat(scenario.closeCount.get()).isEqualTo(1);
            worker.stopAll();
        }
    }

    @Test
    void allowsResourceAndDriverClosesTheirOwnGracePeriods() throws Exception {
        BenchmarkConsumer consumer = mock(BenchmarkConsumer.class);
        CountDownLatch consumerEntered = new CountDownLatch(1);
        CountDownLatch consumerRelease = new CountDownLatch(1);
        CountDownLatch driverEntered = new CountDownLatch(1);
        CountDownLatch driverRelease = new CountDownLatch(1);
        doAnswer(
                        ignored -> {
                            consumerEntered.countDown();
                            consumerRelease.await();
                            return null;
                        })
                .when(consumer)
                .close();
        Scenario scenario = new Scenario(List.of());
        scenario.consumers = List.of(consumer);
        scenario.onClose =
                () -> {
                    driverEntered.countDown();
                    awaitIgnoringInterrupts(driverRelease);
                };
        LocalWorker worker =
                new LocalWorker(
                        new WorkerStats(new PrometheusMeterRegistry(PrometheusConfig.DEFAULT)),
                        Duration.ofMillis(100),
                        Duration.ofSeconds(2),
                        Duration.ofSeconds(2),
                        Duration.ofSeconds(2));
        initialize(worker, scenario);
        try {
            worker.createConsumers(assignmentForConsumer());
            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread stopper = thread(worker::stopAll, failure);
            assertThat(consumerEntered.await(2, TimeUnit.SECONDS)).isTrue();
            stopper.join(250);
            assertThat(stopper.isAlive()).isTrue();
            consumerRelease.countDown();
            assertThat(driverEntered.await(2, TimeUnit.SECONDS)).isTrue();
            stopper.join(250);
            assertThat(stopper.isAlive()).isTrue();
            driverRelease.countDown();
            stopper.join(3000);
            assertThat(stopper.isAlive()).isFalse();
            assertThat(failure.get()).isNull();
            verify(consumer).close();
            assertThat(scenario.closeCount.get()).isEqualTo(1);
        } finally {
            consumerRelease.countDown();
            driverRelease.countDown();
            worker.close();
        }
    }

    @Test
    void appliesResourceCloseDeadlineIndependentlyOfTaskDeadline() throws Exception {
        BenchmarkConsumer consumer = mock(BenchmarkConsumer.class);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch exited = new CountDownLatch(1);
        doAnswer(
                        ignored -> {
                            entered.countDown();
                            try {
                                awaitIgnoringInterrupts(release);
                            } finally {
                                exited.countDown();
                            }
                            return null;
                        })
                .when(consumer)
                .close();
        Scenario scenario = new Scenario(List.of());
        scenario.consumers = List.of(consumer);
        LocalWorker worker =
                new LocalWorker(
                        new WorkerStats(new PrometheusMeterRegistry(PrometheusConfig.DEFAULT)),
                        Duration.ofSeconds(2),
                        Duration.ofSeconds(2),
                        Duration.ofSeconds(2),
                        Duration.ofMillis(200));
        initialize(worker, scenario);
        try {
            worker.createConsumers(assignmentForConsumer());
            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread stopper = thread(worker::stopAll, failure);
            assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
            stopper.join(1200);
            assertThat(stopper.isAlive()).isFalse();
            assertThat(messages(failure.get()))
                    .anyMatch(message -> message != null && message.contains("close timed out"));
            assertThat(scenario.closeCount.get()).isEqualTo(1);
            assertThat(worker.canReuseAfterFailure()).isFalse();
        } finally {
            release.countDown();
            assertThat(exited.await(2, TimeUnit.SECONDS)).isTrue();
            worker.close();
        }
    }

    @Test
    void timesOutBlockingProducerAndConsumerClosesButStillClosesOtherResources() throws Exception {
        BenchmarkProducer blockedProducer = mock(BenchmarkProducer.class);
        BenchmarkProducer healthyProducer = mock(BenchmarkProducer.class);
        BenchmarkConsumer blockedConsumer = mock(BenchmarkConsumer.class);
        BenchmarkConsumer healthyConsumer = mock(BenchmarkConsumer.class);
        CountDownLatch entered = new CountDownLatch(2);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch exited = new CountDownLatch(2);
        doAnswer(
                        ignored -> {
                            entered.countDown();
                            try {
                                awaitIgnoringInterrupts(release);
                            } finally {
                                exited.countDown();
                            }
                            return null;
                        })
                .when(blockedProducer)
                .close();
        doAnswer(
                        ignored -> {
                            entered.countDown();
                            try {
                                awaitIgnoringInterrupts(release);
                            } finally {
                                exited.countDown();
                            }
                            return null;
                        })
                .when(blockedConsumer)
                .close();
        Scenario scenario = new Scenario(List.of(blockedProducer, healthyProducer));
        scenario.consumers = List.of(blockedConsumer, healthyConsumer);
        LocalWorker worker = worker(scenario, Duration.ofMillis(500));
        try {
            worker.createProducers(List.of("first", "second"));
            worker.createConsumers(assignmentForConsumer());
            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread stopper = thread(worker::stopAll, failure);
            assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
            stopper.join(5000);
            assertThat(stopper.isAlive()).isFalse();
            assertThat(
                            messages(failure.get()).stream()
                                    .filter(m -> m != null && m.contains("close timed out")))
                    .hasSize(2);
            verify(healthyProducer).close();
            verify(healthyConsumer).close();
            assertThat(scenario.closeCount.get()).isEqualTo(1);
            assertThat(worker.canReuseAfterFailure()).isFalse();
        } finally {
            release.countDown();
            assertThat(exited.await(2, TimeUnit.SECONDS)).isTrue();
            worker.close();
        }
    }

    @Test
    @Timeout(5)
    void timesOutAStalledStatisticsResetAndRejectsReuse() throws Exception {
        WorkerStats stats = mock(WorkerStats.class);
        when(stats.getMeterRegistry())
                .thenReturn(new PrometheusMeterRegistry(PrometheusConfig.DEFAULT));
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch exited = new CountDownLatch(1);
        doAnswer(
                        ignored -> {
                            entered.countDown();
                            try {
                                awaitIgnoringInterrupts(release);
                            } finally {
                                exited.countDown();
                            }
                            return null;
                        })
                .when(stats)
                .reset();
        LocalWorker worker =
                new LocalWorker(
                        stats, Duration.ofMillis(500), Duration.ofSeconds(2), Duration.ofMillis(500));
        initialize(worker, new Scenario(List.of()));
        try {
            assertThatThrownBy(worker::stopAll).hasRootCauseMessage("Statistics reset timed out");
            assertThat(entered.getCount()).isZero();
            assertThat(worker.canReuseAfterFailure()).isFalse();
        } finally {
            release.countDown();
            assertThat(exited.await(2, TimeUnit.SECONDS)).isTrue();
            worker.close();
        }
    }

    @Test
    void rejectsNonPositiveLifecycleTimeouts() {
        WorkerStats stats = mock(WorkerStats.class);
        Duration ok = Duration.ofSeconds(1);
        List<Duration[]> invalid =
                List.of(
                        new Duration[] {Duration.ZERO, ok, ok, ok},
                        new Duration[] {ok, ok, ok, Duration.ZERO},
                        new Duration[] {ok, Duration.ZERO, ok, ok},
                        new Duration[] {ok, ok, Duration.ZERO, ok});
        for (Duration[] timeouts : invalid) {
            assertThatThrownBy(
                            () -> new LocalWorker(stats, timeouts[0], timeouts[1], timeouts[2], timeouts[3]))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Lifecycle timeouts must be positive");
        }
    }

    @Test
    void rejectsDriverConfigurationsWithoutADriverClass() throws Exception {
        Path missing = Files.writeString(directory.resolve("missing.yaml"), "name: test\n");
        Path empty = Files.writeString(directory.resolve("empty.yaml"), "driverClass: ''\n");
        Path unknown =
                Files.writeString(directory.resolve("unknown.yaml"), "driverClass: no.such.Driver\n");
        try (LocalWorker worker =
                new LocalWorker(
                        new PrometheusMeterRegistry(PrometheusConfig.DEFAULT),
                        Duration.ofSeconds(2),
                        Duration.ofSeconds(2))) {
            assertThatThrownBy(() -> worker.initializeDriver(missing))
                    .hasMessageContaining("Driver configuration must specify a driverClass");
            worker.stopAll();
            assertThatThrownBy(() -> worker.initializeDriver(empty))
                    .hasMessageContaining("Driver configuration must specify a driverClass");
            worker.stopAll();
            assertThatThrownBy(() -> worker.initializeDriver(unknown))
                    .hasMessageContaining("no.such.Driver is not on the classpath");
            worker.stopAll();
            assertThat(worker.canReuseAfterFailure()).isTrue();
        }
    }

    @Test
    void rejectsAnEmptyDriverConfigurationFile() throws Exception {
        Path blank = Files.writeString(directory.resolve("blank.yaml"), "");
        try (LocalWorker worker =
                new LocalWorker(
                        new PrometheusMeterRegistry(PrometheusConfig.DEFAULT),
                        Duration.ofSeconds(2),
                        Duration.ofSeconds(2))) {
            assertThatThrownBy(() -> worker.initializeDriver(blank)).isInstanceOf(Exception.class);
            worker.stopAll();
            assertThat(worker.canReuseAfterFailure()).isTrue();
        }
    }

    @Test
    void logsTheWholeDriverConfigurationWithCredentialsMasked() throws Exception {
        JsonNode tree =
                new ObjectMapper(new YAMLFactory())
                        .readTree(
                                """
                                name: Example
                                driverClass: com.example.Driver
                                client:
                                  serviceUrl: pulsar://admin:url-secret@broker:6650
                                  username: bench
                                  password: file-secret
                                producerConfig: |
                                  acks=all
                                  sasl.jaas.config=props-secret
                                """);

        assertThat(LocalWorker.configurationForLog(tree))
                .doesNotContain("file-secret", "url-secret", "props-secret")
                .contains("\"password\" : \"[REDACTED]\"")
                .contains("\"username\" : \"bench\"")
                .contains("pulsar://admin:[REDACTED]@broker:6650")
                .contains("acks=all")
                .contains("com.example.Driver");
    }

    @Test
    void rejectsADriverClassThatIsNotABenchmarkDriverBeforeInstantiatingIt() throws Exception {
        Path notADriver =
                Files.writeString(
                        directory.resolve("not-a-driver.yaml"),
                        "driverClass: " + NotADriver.class.getName() + "\n");
        NotADriver.instances.set(0);
        try (LocalWorker worker =
                new LocalWorker(
                        new PrometheusMeterRegistry(PrometheusConfig.DEFAULT),
                        Duration.ofSeconds(2),
                        Duration.ofSeconds(2))) {
            assertThatThrownBy(() -> worker.initializeDriver(notADriver))
                    .hasMessageContaining(
                            NotADriver.class.getName()
                                    + " configured as a "
                                    + BenchmarkDriver.class.getName()
                                    + " does not implement it");
            worker.stopAll();
            assertThat(NotADriver.instances).hasValue(0);
            assertThat(worker.canReuseAfterFailure()).isTrue();
        }
    }

    /** Counts instances so the test can prove the worker never constructs it. */
    static final class NotADriver {
        static final AtomicInteger instances = new AtomicInteger();

        NotADriver() {
            instances.incrementAndGet();
        }
    }

    @Test
    void rejectsInitializationWhileADriverIsActiveOrAfterClose() throws Exception {
        LocalWorker worker = worker(new Scenario(List.of()), Duration.ofSeconds(2));
        Scenario second = new Scenario(List.of());
        assertThat(worker.canReuseAfterFailure()).isFalse();
        assertThatThrownBy(() -> initialize(worker, second))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Stop the previous driver");
        worker.close();

        assertThat(worker.canReuseAfterFailure()).isFalse();
        Scenario afterClose = new Scenario(List.of());
        assertThatThrownBy(() -> initialize(worker, afterClose))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("closed");
    }

    // SEM-RATE-07, SEM-VER-05, SEM-VER-08: DELIVERY_DRAIN stops sends; unstamped messages ignored;
    // delivery counters track delivered, duplicated, and outOfOrder
    @Test
    void countsDroppedDuplicatedAndReorderedMessagesExactly() throws Exception {
        Scenario scenario = new Scenario(List.of());
        scenario.consumers = List.of(mock(BenchmarkConsumer.class));
        AtomicReference<LocalWorker> running = new AtomicReference<>();
        AtomicInteger calls = new AtomicInteger();
        AtomicReference<byte[]> held = new AtomicReference<>();
        // Of every ten sends: #3 is dropped, #5 delivered twice, #7 delivered after #8
        BenchmarkProducer producer = mock(BenchmarkProducer.class);
        when(producer.sendAsync(any(), any())).thenAnswer(invocation -> {
            byte[] payload = invocation.getArgument(1);
            int call = calls.getAndIncrement();
            ConsumerCallback consumer = scenario.callback;
            switch (call % 10) {
                case 3 -> {
                    // dropped: never delivered
                }
                case 5 -> {
                    consumer.messageReceived(payload, System.currentTimeMillis());
                    consumer.messageReceived(ByteBuffer.wrap(payload), System.currentTimeMillis());
                }
                case 7 -> held.set(payload);
                case 8 -> {
                    consumer.messageReceived(payload, System.currentTimeMillis());
                    consumer.messageReceived(held.getAndSet(null), System.currentTimeMillis());
                }
                default -> consumer.messageReceived(payload, System.currentTimeMillis());
            }
            if (call == 100) {
                // Ends the load from the producer thread, so exactly 101 messages are sent
                running.get().setPhase(RunPhase.DELIVERY_DRAIN);
            }
            return CompletableFuture.completedFuture(null);
        });
        scenario.createProducers = () -> CompletableFuture.completedFuture(List.of(producer));
        PrometheusMeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        try (LocalWorker worker = new LocalWorker(registry, Duration.ofSeconds(2), Duration.ofSeconds(2))) {
            initialize(worker, scenario);
            running.set(worker);
            ConsumerAssignment consumers = assignmentForConsumer();
            consumers.verifyDelivery = true;
            worker.createConsumers(consumers);
            // The readiness probe is not stamped, so it is received but not verified
            scenario.callback.messageReceived(new byte[10], System.currentTimeMillis());
            worker.createProducers(List.of("topic"));
            worker.startLoad(verifiedAssignment(new byte[32]));
            waitUntil(() -> worker.getCountersStats().verifiedSent() == 101);

            CountersStats stats = worker.getCountersStats();
            assertThat(stats.delivered()).isEqualTo(91);
            assertThat(stats.duplicated()).isEqualTo(10);
            assertThat(stats.outOfOrder()).isEqualTo(10);
            assertThat(stats.messagesReceived()).isEqualTo(1 + 91 + 10);
            assertThat(calls.get()).isEqualTo(101);
            assertThat(registry.scrape()).contains("delivery_duplicated_total", "delivery_out_of_order_total");
        }
    }

    @Test
    void leavesPayloadsUnchangedWithoutVerifyDelivery() throws Exception {
        byte[] template = new byte[32];
        List<byte[]> sent = new CopyOnWriteArrayList<>();
        BenchmarkProducer producer = mock(BenchmarkProducer.class);
        when(producer.sendAsync(any(), any())).thenAnswer(invocation -> {
            sent.add(invocation.getArgument(1));
            return CompletableFuture.completedFuture(null);
        });
        try (LocalWorker worker = worker(new Scenario(List.of(producer)), Duration.ofSeconds(2))) {
            worker.createProducers(List.of("topic"));
            worker.startLoad(new ProducerWorkAssignment(List.of(template), 10_000, KeyDistributorType.NO_KEY));
            waitUntil(() -> sent.size() >= 3);
            assertThat(sent).allSatisfy(payload -> assertThat(payload).isEqualTo(template));
            assertThat(worker.getCountersStats().verifiedSent()).isZero();
        }
    }

    // SEM-VER-01: verifyDelivery rejects payloads shorter than 20 bytes before starting load
    @Test
    void rejectsPayloadsTooShortForTheDeliveryStamp() throws Exception {
        BenchmarkProducer producer = mock(BenchmarkProducer.class);
        try (LocalWorker worker = worker(new Scenario(List.of(producer)), Duration.ofSeconds(2))) {
            worker.createProducers(List.of("topic"));
            ProducerWorkAssignment assignment = verifiedAssignment(new byte[DeliveryStamp.LENGTH - 1]);
            assertThatThrownBy(() -> worker.startLoad(assignment))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("at least 20 bytes");
            verify(producer, times(0)).sendAsync(any(), any());
        }
    }

    // SEM-MSG-04: sends pre-generated omb_h* headers when the driver supports them
    @Test
    void sendsGeneratedHeadersWhenTheDriverSupportsThem() throws Exception {
        List<Map<String, byte[]>> sent = new CopyOnWriteArrayList<>();
        BenchmarkProducer producer = mock(BenchmarkProducer.class);
        when(producer.sendAsync(any(), any(), any())).thenAnswer(invocation -> {
            sent.add(invocation.getArgument(2));
            return CompletableFuture.completedFuture(null);
        });
        Scenario scenario = new Scenario(List.of(producer));
        scenario.supportsHeaders = true;
        try (LocalWorker worker = worker(scenario, Duration.ofSeconds(2))) {
            worker.createProducers(List.of("topic"));
            worker.startLoad(headersAssignment());
            waitUntil(() -> sent.size() >= 3);
            assertThat(sent).allSatisfy(headers -> assertThat(headers)
                    .containsOnlyKeys("omb_h0", "omb_h1")
                    .allSatisfy((name, value) -> assertThat(value).hasSize(8)));
            verify(producer, times(0)).sendAsync(any(), any());
        }
    }

    // SEM-ERR-02: refuses headers when capabilities.headers is false
    @Test
    void rejectsHeadersBeforeLoadWhenTheDriverDoesNotSupportThem() throws Exception {
        BenchmarkProducer producer = mock(BenchmarkProducer.class);
        try (LocalWorker worker = worker(new Scenario(List.of(producer)), Duration.ofSeconds(2))) {
            worker.createProducers(List.of("topic"));
            ProducerWorkAssignment assignment = headersAssignment();
            assertThatThrownBy(() -> worker.startLoad(assignment))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("does not support message headers");
            verify(producer, times(0)).sendAsync(any(), any());
            verify(producer, times(0)).sendAsync(any(), any(), any());
        }
    }

    @Test
    void reportsPartitionTelemetryWhenTheWorkloadAndDriverEnableIt() throws Exception {
        BenchmarkProducer producer = mock(BenchmarkProducer.class);
        when(producer.sendAsyncWithResult(any(), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(new SendResult(3)));
        Scenario scenario = new Scenario(List.of(producer));
        scenario.consumers = List.of(mock(BenchmarkConsumer.class));
        scenario.supportsPartitionTelemetry = true;
        try (LocalWorker worker = worker(scenario, Duration.ofSeconds(2))) {
            worker.createProducers(List.of("topic"));
            worker.createConsumers(telemetryConsumerAssignment());
            scenario.callback.partitionsChanged(new RebalanceEvent(RebalanceEvent.Kind.ASSIGNED, 5L, List.of(1)));
            scenario.callback.messageReceived(new byte[8], System.currentTimeMillis(), 1);
            worker.startLoad(telemetryAssignment());
            waitUntil(() -> worker.getCountersStats().messagesSent() > 0);

            PeriodStats stats = worker.getPeriodStats();
            assertThat(stats.partitions())
                    .extracting(PartitionPeriod::topic, PartitionPeriod::partition)
                    .containsExactlyInAnyOrder(tuple("topic", 1), tuple("topic", 3));
            assertThat(stats.partitions()).filteredOn(p -> p.partition() == 1).singleElement().satisfies(p -> {
                assertThat(p.messagesReceived()).isEqualTo(1);
                assertThat(p.endToEndLatency().getTotalCount()).isEqualTo(1);
            });
            assertThat(stats.partitions()).filteredOn(p -> p.partition() == 3).singleElement().satisfies(p -> {
                assertThat(p.messagesSent()).isPositive();
                assertThat(p.publishLatency().getTotalCount()).isPositive();
            });
            assertThat(stats.rebalances())
                    .singleElement()
                    .satisfies(r -> {
                        assertThat(r.topic()).isEqualTo("topic");
                        assertThat(r.kind()).isEqualTo(RebalanceKind.ASSIGNED);
                        assertThat(r.partitions()).containsExactly(1);
                    });
            verify(producer, times(0)).sendAsync(any(), any());
        }
    }

    // SEM-ERR-02: refuses partitionTelemetry when capabilities.partitionTelemetry is false
    @Test
    void rejectsPartitionTelemetryWhenTheDriverDoesNotSupportIt() throws Exception {
        BenchmarkProducer producer = mock(BenchmarkProducer.class);
        try (LocalWorker worker = worker(new Scenario(List.of(producer)), Duration.ofSeconds(2))) {
            worker.createProducers(List.of("topic"));
            ConsumerAssignment consumers = telemetryConsumerAssignment();
            assertThatThrownBy(() -> worker.createConsumers(consumers))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("does not support partition telemetry");
            ProducerWorkAssignment assignment = telemetryAssignment();
            assertThatThrownBy(() -> worker.startLoad(assignment))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("does not support partition telemetry");
            verify(producer, times(0)).sendAsyncWithResult(any(), any(), any());
        }
    }

    // SEM-ERR-02: refuses sharedSubscriptions when capabilities.sharedSubscriptions is false
    @Test
    void rejectsSharedSubscriptionsWhenTheDriverDoesNotSupportThem() throws Exception {
        AtomicInteger consumerCreations = new AtomicInteger();
        Scenario scenario = new Scenario(List.of());
        scenario.supportsSharedSubscriptions = false;
        scenario.createConsumers =
                () -> {
                    consumerCreations.incrementAndGet();
                    return CompletableFuture.completedFuture(List.of());
                };
        try (LocalWorker worker = worker(scenario, Duration.ofSeconds(2))) {
            ConsumerAssignment single = assignmentForConsumer();
            worker.createConsumers(single);
            assertThat(consumerCreations.get()).isEqualTo(1);

            ConsumerAssignment distributedShared = assignmentForConsumer();
            distributedShared.sharedSubscriptions = true;
            assertThatThrownBy(() -> worker.createConsumers(distributedShared))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("does not support shared subscriptions");

            ConsumerAssignment localDuplicates = new ConsumerAssignment();
            localDuplicates.topicsSubscriptions.add(new TopicSubscription("topic", "subscription"));
            localDuplicates.topicsSubscriptions.add(new TopicSubscription("topic", "subscription"));
            assertThatThrownBy(() -> worker.createConsumers(localDuplicates))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("does not support shared subscriptions");

            assertThat(consumerCreations.get()).isEqualTo(1);
        }
    }

    // PROTO-HTTP-03, SEM-ERR-06: GET /info pre-init, post-init, and post-stop lifecycle and matching
    // capabilities
    @Test
    void reportsPreInitPostInitAndRetainedInfoAcrossStopAll() throws Exception {
        try (LocalWorker worker = new LocalWorker()) {
            DriverInfo preInit = worker.info().orElseThrow();
            assertThat(preInit.protocolVersion()).isEqualTo(DriverInfo.CURRENT_PROTOCOL_VERSION);
            assertThat(preInit.sdk().language()).isEqualTo("java");
            assertThat(preInit.sdk().version()).isNotBlank();
            assertThat(preInit.runtime()).isEqualTo("java");
            assertThat(preInit.client()).isNull();
            assertThat(preInit.capabilities()).isNull();

            Scenario scenario = new Scenario(List.of());
            scenario.supportsHeaders = true;
            scenario.supportsPartitionTelemetry = false;
            scenario.supportsSharedSubscriptions = false;
            initialize(worker, scenario);

            DriverInfo postInit = worker.info().orElseThrow();
            assertThat(postInit.protocolVersion()).isEqualTo(DriverInfo.CURRENT_PROTOCOL_VERSION);
            assertThat(postInit.sdk()).isEqualTo(preInit.sdk());
            assertThat(postInit.runtime()).isEqualTo("java");
            assertThat(postInit.client()).isNull();
            assertThat(postInit.capabilities()).isEqualTo(new DriverCapabilities(true, false, false));

            worker.stopAll();
            assertThat(worker.info()).contains(postInit);

            Path invalidConfig = directory.resolve("invalid-driver.yaml");
            Files.writeString(invalidConfig, "name: missing-class\n");
            assertThatThrownBy(() -> worker.initializeDriver(invalidConfig))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(worker.info()).contains(preInit);
        }
    }

    @Test
    void reportsDriverClientLibraryInPostInitInfo() throws Exception {
        try (LocalWorker worker = new LocalWorker()) {
            Scenario scenario = new Scenario(List.of());
            scenario.clientLibrary = "kafka-clients 4.0.0";
            initialize(worker, scenario);

            assertThat(worker.info().orElseThrow().client()).isEqualTo("kafka-clients 4.0.0");
        }
    }

    @Test
    void startsADriverThatCannotNameItsClientLibrary() throws Exception {
        try (LocalWorker worker = new LocalWorker()) {
            Scenario scenario = new Scenario(List.of());
            scenario.clientLibraryFailure = new NoClassDefFoundError("com/example/Version");
            initialize(worker, scenario);

            DriverInfo info = worker.info().orElseThrow();
            assertThat(info.client()).isNull();
            assertThat(info.capabilities()).isNotNull();
        }
    }

    private static ProducerWorkAssignment telemetryAssignment() {
        return new ProducerWorkAssignment(
                PayloadTemplates.of(List.of(new byte[32]), null),
                10_000,
                KeyDistributorType.NO_KEY,
                null,
                false,
                null,
                true);
    }

    private static ConsumerAssignment telemetryConsumerAssignment() {
        ConsumerAssignment assignment = assignmentForConsumer();
        assignment.partitionTelemetry = true;
        return assignment;
    }

    private static ProducerWorkAssignment headersAssignment() {
        return new ProducerWorkAssignment(
                PayloadTemplates.of(List.of(new byte[32]), null),
                10_000,
                KeyDistributorType.NO_KEY,
                null,
                false,
                new MessageHeaders(2, 8));
    }

    private static ProducerWorkAssignment verifiedAssignment(byte[] template) {
        return new ProducerWorkAssignment(
                PayloadTemplates.of(List.of(template), null), 100_000, KeyDistributorType.NO_KEY, null, true);
    }

    private LocalWorker worker(Scenario scenario, Duration timeout) throws Exception {
        LocalWorker worker =
                new LocalWorker(
                        new PrometheusMeterRegistry(PrometheusConfig.DEFAULT), timeout, Duration.ofSeconds(2));
        initialize(worker, scenario);
        return worker;
    }

    private void initialize(LocalWorker worker, Scenario scenario) throws Exception {
        Path config = directory.resolve("driver-" + FixtureDriver.nextId.incrementAndGet() + ".yaml");
        Files.writeString(config, "driverClass: " + FixtureDriver.class.getName() + "\n");
        FixtureDriver.fixtures.put(config.toAbsolutePath(), scenario);
        worker.initializeDriver(config);
    }

    private static ProducerWorkAssignment assignment() {
        return new ProducerWorkAssignment(List.of(new byte[8]), 0.001, KeyDistributorType.NO_KEY);
    }

    private static ConsumerAssignment assignmentForConsumer() {
        ConsumerAssignment assignment = new ConsumerAssignment();
        assignment.topicsSubscriptions.add(new TopicSubscription("topic", "subscription"));
        return assignment;
    }

    private static Thread thread(ThrowingRunnable action, AtomicReference<Throwable> failure) {
        return Thread.ofVirtual()
                .start(() -> {
                    try {
                        action.run();
                    } catch (Throwable t) {
                        failure.set(t);
                    }
                });
    }

    @SuppressWarnings("java:S2925") // bounded polling helper; Awaitility is not available
    private static void waitUntil(Check condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (!condition.get()) {
            if (System.nanoTime() >= deadline) {
                throw new AssertionError("Condition was not met before the deadline");
            }
            Thread.sleep(5);
        }
    }

    private static void awaitIgnoringInterrupts(CountDownLatch latch) {
        boolean interrupted = false;
        while (true) {
            try {
                latch.await();
                break;
            } catch (InterruptedException _) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private static List<String> messages(Throwable failure) {
        List<String> messages = new ArrayList<>();
        collectMessages(failure, messages);
        return messages;
    }

    private static void collectMessages(Throwable failure, List<String> messages) {
        if (failure == null) {
            return;
        }
        messages.add(failure.getMessage());
        collectMessages(failure.getCause(), messages);
        for (Throwable suppressed : failure.getSuppressed()) {
            collectMessages(suppressed, messages);
        }
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    @FunctionalInterface
    private interface Check {
        boolean get() throws Exception;
    }

    private static final class Scenario {
        private Supplier<CompletableFuture<List<BenchmarkProducer>>> createProducers;
        private List<BenchmarkConsumer> consumers = List.of();
        private Supplier<CompletableFuture<List<BenchmarkConsumer>>> createConsumers =
                () -> CompletableFuture.completedFuture(consumers);
        private final AtomicInteger producerCreationStarted = new AtomicInteger();
        private final AtomicInteger closeCount = new AtomicInteger();
        private volatile ConsumerCallback callback;
        private Runnable onClose = () -> {};
        private Exception closeFailure;
        private boolean supportsHeaders;
        private boolean supportsPartitionTelemetry;
        private boolean supportsSharedSubscriptions = true;
        private String clientLibrary;
        private Error clientLibraryFailure;

        private Scenario(List<BenchmarkProducer> producers) {
            createProducers = () -> CompletableFuture.completedFuture(producers);
        }
    }

    public static final class FixtureDriver implements BenchmarkDriver {
        private static final Map<Path, Scenario> fixtures = new ConcurrentHashMap<>();
        private static final AtomicInteger nextId = new AtomicInteger();
        private Scenario scenario;

        @Override
        public void initialize(Path configurationFile, MeterRegistry registry) {
            scenario = fixtures.get(configurationFile.toAbsolutePath());
        }

        @Override
        public String getTopicNamePrefix() {
            return "fixture";
        }

        @Override
        public java.util.Optional<String> clientLibrary() {
            if (scenario.clientLibraryFailure != null) {
                throw scenario.clientLibraryFailure;
            }
            return java.util.Optional.ofNullable(scenario.clientLibrary);
        }

        @Override
        public boolean supportsHeaders() {
            return scenario.supportsHeaders;
        }

        @Override
        public boolean supportsPartitionTelemetry() {
            return scenario.supportsPartitionTelemetry;
        }

        @Override
        public boolean supportsSharedSubscriptions() {
            return scenario.supportsSharedSubscriptions;
        }

        @Override
        public CompletableFuture<Void> createTopic(String topic, int partitions) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<BenchmarkProducer> createProducer(String topic) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CompletableFuture<List<BenchmarkProducer>> createProducers(
                List<ProducerInfo> producers) {
            scenario.producerCreationStarted.incrementAndGet();
            return scenario.createProducers.get();
        }

        @Override
        public CompletableFuture<BenchmarkConsumer> createConsumer(
                String topic, String subscription, ConsumerCallback callback) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CompletableFuture<List<BenchmarkConsumer>> createConsumers(
                List<ConsumerInfo> consumers) {
            if (!consumers.isEmpty()) {
                scenario.callback = consumers.getFirst().consumerCallback();
            }
            return scenario.createConsumers.get();
        }

        @Override
        public void close() throws Exception {
            scenario.closeCount.incrementAndGet();
            scenario.onClose.run();
            if (scenario.closeFailure != null) {
                throw scenario.closeFailure;
            }
        }
    }
}
