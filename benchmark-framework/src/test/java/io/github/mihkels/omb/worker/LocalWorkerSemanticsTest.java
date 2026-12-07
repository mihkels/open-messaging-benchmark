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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.mihkels.omb.driver.BenchmarkConsumer;
import io.github.mihkels.omb.driver.BenchmarkDriver;
import io.github.mihkels.omb.driver.BenchmarkProducer;
import io.github.mihkels.omb.driver.ConsumerCallback;
import io.github.mihkels.omb.driver.RebalanceEvent;
import io.github.mihkels.omb.driver.SendResult;
import io.github.mihkels.omb.utils.distributor.KeyDistributorType;
import io.github.mihkels.omb.utils.payload.PayloadTemplates;
import io.github.mihkels.omb.worker.commands.ConsumerAssignment;
import io.github.mihkels.omb.worker.commands.CountersStats;
import io.github.mihkels.omb.worker.commands.CumulativeLatencies;
import io.github.mihkels.omb.worker.commands.PeriodStats;
import io.github.mihkels.omb.worker.commands.ProducerWorkAssignment;
import io.github.mihkels.omb.worker.commands.RunPhase;
import io.github.mihkels.omb.worker.commands.TopicSubscription;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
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

class LocalWorkerSemanticsTest {
    @TempDir Path directory;

    @AfterEach
    void clearFixtures() {
        FixtureDriver.fixtures.clear();
    }

    // SEM-RATE-06: adjustPublishRate clamps rates < 1.0 to 1.0; startLoad allows < 1.0
    @Test
    @Timeout(20)
    void semRate06AdjustPublishRateClampsBelowOneWhileStartLoadRejectsNonPositive() throws Exception {
        BenchmarkProducer producer = mock(BenchmarkProducer.class);
        List<Long> sendTimesNs = new CopyOnWriteArrayList<>();
        when(producer.sendAsync(any(), any()))
                .thenAnswer(ignored -> {
                    sendTimesNs.add(System.nanoTime());
                    return CompletableFuture.completedFuture(null);
                });
        try (LocalWorker worker = worker(new Scenario(List.of(producer)), Duration.ofSeconds(2))) {
            worker.createProducers(List.of("topic"));

            // startLoad does not clamp <= 0 to 1.0
            assertThatThrownBy(() ->
                            worker.startLoad(
                                    new ProducerWorkAssignment(List.of(new byte[8]), 0.0, KeyDistributorType.NO_KEY)))
                    .isInstanceOf(IllegalArgumentException.class);

            worker.startLoad(
                    new ProducerWorkAssignment(List.of(new byte[8]), 1_000.0, KeyDistributorType.NO_KEY));
            waitUntil(() -> !sendTimesNs.isEmpty());

            // adjustPublishRate clamps rates < 1.0 (even <= 0) to 1.0 instead of rejecting or spacing >
            // 1s; each input is measured from a fast schedule so the 1.0/s spacing is observable
            for (double rate : new double[] {-5.0, 0.0, 0.2}) {
                worker.adjustPublishRate(1_000.0);
                int base = sendTimesNs.size();
                waitUntil(() -> sendTimesNs.size() >= base + 2);

                long adjustNs = System.nanoTime();
                worker.adjustPublishRate(rate);
                // Sends before this point may still use the fast schedule, so the count window starts here
                long adjustedNs = System.nanoTime();
                // Slot 0 of the 1.0/s schedule fires immediately; slot 1 fires at ~1s (vs 5s if 0.2)
                waitUntil(() -> sendTimesNs.stream().anyMatch(t -> t - adjustNs >= 900_000_000L));
                waitUntil(() -> System.nanoTime() - adjustedNs >= 700_000_000L);
                // At most an in-flight fast send, the kept slot and slot 0 precede slot 1
                assertThat(
                                sendTimesNs.stream().filter(t -> t >= adjustedNs && t - adjustedNs < 700_000_000L))
                        .as("sends within 700 ms after adjustPublishRate(%s) returned", rate)
                        .hasSizeLessThanOrEqualTo(3);
                long secondSlotElapsedNs =
                        sendTimesNs.stream().filter(t -> t - adjustNs >= 900_000_000L).findFirst().orElseThrow()
                                - adjustNs;
                assertThat(secondSlotElapsedNs).isLessThan(TimeUnit.SECONDS.toNanos(3));
            }
        }
    }

    // SEM-VER-04: verifiedSent never increments on submission or failed stamped sends
    @Test
    @Timeout(10)
    void semVer04VerifiedSentDoesNotIncrementOnPendingOrFailedStampedSends() throws Exception {
        BenchmarkProducer producer = mock(BenchmarkProducer.class);
        CompletableFuture<Void> pending = new CompletableFuture<>();
        CountDownLatch submitted = new CountDownLatch(1);
        when(producer.sendAsync(any(), any()))
                .thenAnswer(ignored -> {
                    submitted.countDown();
                    return pending;
                })
                .thenReturn(CompletableFuture.failedFuture(new IOException("send failed")));
        try (LocalWorker worker = worker(new Scenario(List.of(producer)), Duration.ofSeconds(2))) {
            worker.createProducers(List.of("topic"));
            worker.startLoad(
                    new ProducerWorkAssignment(
                            PayloadTemplates.of(List.of(new byte[32]), null),
                            0.001,
                            KeyDistributorType.NO_KEY,
                            null,
                            true));
            assertThat(submitted.await(1, TimeUnit.SECONDS)).isTrue();
            verify(producer, times(1)).sendAsync(any(), any());
            // Submitted but not yet acknowledged: verifiedSent must stay 0
            assertThat(worker.getCountersStats().verifiedSent()).isZero();

            pending.completeExceptionally(new IOException("ack failed"));
            waitUntil(() -> worker.getCountersStats().messageSendErrors() >= 1);
            assertThat(worker.getCountersStats().verifiedSent()).isZero();
            assertThat(worker.getCountersStats().messagesSent()).isZero();
        }
    }

    // SEM-MSG-07: probeProducers waits for all probes, uses key="key" and 10 zero bytes, and
    // increments only totalMessagesSent
    @Test
    @Timeout(10)
    void semMsg07ProbeProducersSuccessIncrementsOnlyTotalMessagesSentAndUsesProbeKeyAndPayload()
            throws Exception {
        BenchmarkProducer first = mock(BenchmarkProducer.class);
        BenchmarkProducer second = mock(BenchmarkProducer.class);
        List<Optional<String>> firstKeys = new CopyOnWriteArrayList<>();
        List<byte[]> firstPayloads = new CopyOnWriteArrayList<>();
        List<Optional<String>> secondKeys = new CopyOnWriteArrayList<>();
        List<byte[]> secondPayloads = new CopyOnWriteArrayList<>();
        CompletableFuture<Void> secondAck = new CompletableFuture<>();

        when(first.sendAsync(any(), any()))
                .thenAnswer(invocation -> {
                    firstKeys.add(invocation.getArgument(0));
                    firstPayloads.add(invocation.getArgument(1));
                    return CompletableFuture.completedFuture(null);
                });
        when(second.sendAsync(any(), any()))
                .thenAnswer(invocation -> {
                    secondKeys.add(invocation.getArgument(0));
                    secondPayloads.add(invocation.getArgument(1));
                    return secondAck;
                });

        try (LocalWorker worker = worker(new Scenario(List.of(first, second)), Duration.ofSeconds(2))) {
            worker.createProducers(List.of("t1", "t2"));
            AtomicReference<Throwable> probeFailure = new AtomicReference<>();
            Thread prober = thread(worker::probeProducers, probeFailure);
            waitUntil(() -> !secondPayloads.isEmpty());
            // probeProducers waits until every probe acknowledges
            prober.join(100);
            assertThat(prober.isAlive()).isTrue();
            secondAck.complete(null);
            prober.join(2_000);
            assertThat(prober.isAlive()).isFalse();
            assertThat(probeFailure.get()).isNull();

            assertThat(firstKeys).containsExactly(Optional.of("key"));
            assertThat(secondKeys).containsExactly(Optional.of("key"));
            assertThat(firstPayloads)
                    .singleElement()
                    .satisfies(p -> assertThat(p).containsExactly(new byte[10]));
            assertThat(secondPayloads)
                    .singleElement()
                    .satisfies(p -> assertThat(p).containsExactly(new byte[10]));

            CountersStats counters = worker.getCountersStats();
            assertThat(counters.messagesSent()).isEqualTo(2);
            assertThat(counters.messageSendErrors()).isZero();
            assertThat(counters.verifiedSent()).isZero();

            PeriodStats period = worker.getPeriodStats();
            assertThat(period.totalMessagesSent()).isEqualTo(2);
            assertThat(period.messagesSent()).isZero();
            assertThat(period.bytesSent()).isZero();
            assertThat(period.publishLatency().getTotalCount()).isZero();
            assertThat(period.publishDelayLatency().getTotalCount()).isZero();
            assertThat(period.publishScheduleLatency().getTotalCount()).isZero();
            assertThat(period.endToEndLatency().getTotalCount()).isZero();

            CumulativeLatencies cumulative = worker.getCumulativeLatencies();
            assertThat(cumulative.publishLatency.getTotalCount()).isZero();
            assertThat(cumulative.publishDelayLatency.getTotalCount()).isZero();
            assertThat(cumulative.publishScheduleLatency.getTotalCount()).isZero();
            assertThat(cumulative.endToEndLatency.getTotalCount()).isZero();
        }
    }

    // SEM-MSG-09: second startLoad before stopAll fails; next driver lifecycle can startLoad
    @Test
    @Timeout(10)
    void semMsg09SecondStartLoadBeforeStopAllFailsAndResetsOnNewLifecycle() throws Exception {
        BenchmarkProducer first = mock(BenchmarkProducer.class);
        BenchmarkProducer second = mock(BenchmarkProducer.class);
        when(first.sendAsync(any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        when(second.sendAsync(any(), any())).thenReturn(CompletableFuture.completedFuture(null));

        try (LocalWorker worker = worker(new Scenario(List.of(first, second)), Duration.ofSeconds(2))) {
            worker.createProducers(List.of("t1", "t2"));
            ProducerWorkAssignment load =
                    new ProducerWorkAssignment(List.of(new byte[8]), 10_000, KeyDistributorType.NO_KEY);
            worker.startLoad(load);
            waitUntil(() -> worker.getCountersStats().messagesSent() >= 2);
            verify(first, timeout(1_000).atLeastOnce()).sendAsync(any(), any());
            verify(second, timeout(1_000).atLeastOnce()).sendAsync(any(), any());

            assertThatThrownBy(() -> worker.startLoad(load))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("Load has already started");

            worker.stopAll();
            BenchmarkProducer nextRunProducer = mock(BenchmarkProducer.class);
            when(nextRunProducer.sendAsync(any(), any()))
                    .thenReturn(CompletableFuture.completedFuture(null));
            initialize(worker, new Scenario(List.of(nextRunProducer)));
            worker.createProducers(List.of("t1"));
            worker.startLoad(load);
            waitUntil(() -> worker.getCountersStats().messagesSent() >= 1);
        }
    }

    // SEM-STAT-04: resetStats preserves counters while clearing histograms, partitions, and errors
    @Test
    @Timeout(10)
    void semStat04ResetStatsPreservesCountersWhileClearingHistogramsPartitionsAndErrors()
            throws Exception {
        BenchmarkProducer producer = mock(BenchmarkProducer.class);
        AtomicInteger sends = new AtomicInteger();
        AtomicReference<LocalWorker> running = new AtomicReference<>();
        when(producer.sendAsyncWithResult(any(), any(), any()))
                .thenAnswer(invocation -> {
                    int n = sends.getAndIncrement();
                    if (n == 0) {
                        return CompletableFuture.completedFuture(new SendResult(2));
                    }
                    running.get().setPhase(RunPhase.DELIVERY_DRAIN);
                    return CompletableFuture.failedFuture(new IOException("send failed"));
                });
        Scenario scenario = new Scenario(List.of(producer));
        scenario.supportsPartitionTelemetry = true;
        scenario.consumers = List.of(mock(BenchmarkConsumer.class));

        try (LocalWorker worker = worker(scenario, Duration.ofSeconds(2))) {
            running.set(worker);
            worker.createProducers(List.of("topic"));
            ConsumerAssignment consumers = telemetryConsumerAssignment();
            consumers.verifyDelivery = true;
            worker.createConsumers(consumers);

            // Deliver 1 NEW + 1 DUPLICATE on partition 2, plus a rebalance event
            byte[] msg = new DeliveryStamp(77L).stamp(new byte[32]);
            scenario.callback.partitionsChanged(
                    new RebalanceEvent(RebalanceEvent.Kind.ASSIGNED, 1L, List.of(2)));
            scenario.callback.messageReceived(msg, System.currentTimeMillis(), 2);
            scenario.callback.messageReceived(msg, System.currentTimeMillis(), 2);

            worker.startLoad(
                    new ProducerWorkAssignment(
                            PayloadTemplates.of(List.of(new byte[32]), null),
                            10_000,
                            KeyDistributorType.NO_KEY,
                            null,
                            true,
                            null,
                            true));
            waitUntil(() -> worker.getCountersStats().messageSendErrors() == 1);

            CountersStats beforeCounters = worker.getCountersStats();
            assertThat(beforeCounters).isEqualTo(new CountersStats(1, 1, 2, 1, 1, 1, 0));

            worker.resetStats();

            PeriodStats period = worker.getPeriodStats();
            assertThat(period.messagesSent()).isEqualTo(1);
            assertThat(period.messageSendErrors()).isEqualTo(1);
            assertThat(period.bytesSent()).isEqualTo(32);
            assertThat(period.messagesReceived()).isEqualTo(2);
            assertThat(period.bytesReceived()).isEqualTo(64);
            assertThat(period.totalMessagesSent()).isEqualTo(1);
            assertThat(period.totalMessageSendErrors()).isEqualTo(1);
            assertThat(period.totalMessagesReceived()).isEqualTo(2);
            assertThat(period.publishLatency().getTotalCount()).isZero();
            assertThat(period.publishDelayLatency().getTotalCount()).isZero();
            assertThat(period.publishScheduleLatency().getTotalCount()).isZero();
            assertThat(period.endToEndLatency().getTotalCount()).isZero();
            assertThat(period.partitions()).isEmpty();
            assertThat(period.rebalances()).isEmpty();
            assertThat(period.droppedRebalances()).isZero();
            assertThat(period.sendErrorReasons()).isEmpty();

            CumulativeLatencies cumulative = worker.getCumulativeLatencies();
            assertThat(cumulative.publishLatency.getTotalCount()).isZero();
            assertThat(cumulative.publishDelayLatency.getTotalCount()).isZero();
            assertThat(cumulative.publishScheduleLatency.getTotalCount()).isZero();
            assertThat(cumulative.endToEndLatency.getTotalCount()).isZero();

            assertThat(worker.getCountersStats()).isEqualTo(beforeCounters);
        }
    }

    // SEM-STAT-05: stopAll resets counters only on clean cleanup and succeeds when uninitialized
    @Test
    @Timeout(10)
    void semStat05StopAllResetsCountersOnlyOnCleanCleanupAndSucceedsWhenUninitialized()
            throws Exception {
        // Uninitialized stopAll succeeds cleanly
        try (LocalWorker uninitialized =
                new LocalWorker(
                        new PrometheusMeterRegistry(PrometheusConfig.DEFAULT),
                        Duration.ofSeconds(2),
                        Duration.ofSeconds(2))) {
            uninitialized.stopAll();
            assertThat(uninitialized.canReuseAfterFailure()).isTrue();
        }

        // Clean stopAll resets all counters, histograms, partitions, and error reasons
        PrometheusMeterRegistry cleanRegistry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        WorkerStats cleanStats = new WorkerStats(cleanRegistry);
        try (LocalWorker worker =
                new LocalWorker(
                        cleanStats, Duration.ofSeconds(2), Duration.ofSeconds(2), Duration.ofSeconds(2))) {
            BenchmarkProducer producer = mock(BenchmarkProducer.class);
            when(producer.sendAsync(any(), any()))
                    .thenReturn(CompletableFuture.completedFuture(null))
                    .thenReturn(CompletableFuture.failedFuture(new IOException("transient")));
            Scenario scenario = new Scenario(List.of(producer));
            scenario.consumers = List.of(mock(BenchmarkConsumer.class));
            initialize(worker, scenario);
            worker.createProducers(List.of("topic"));
            worker.createConsumers(assignmentForConsumer());
            scenario.callback.messageReceived(new byte[16], System.currentTimeMillis());
            worker.startLoad(
                    new ProducerWorkAssignment(List.of(new byte[16]), 10_000, KeyDistributorType.NO_KEY));
            waitUntil(() -> worker.getCountersStats().messageSendErrors() >= 1);

            worker.stopAll();
            assertThat(worker.canReuseAfterFailure()).isTrue();
            assertThat(cleanStats.toCountersStats()).isEqualTo(new CountersStats());
            PeriodStats postStopPeriod = cleanStats.toPeriodStats();
            assertThat(postStopPeriod.messagesSent()).isZero();
            assertThat(postStopPeriod.messageSendErrors()).isZero();
            assertThat(postStopPeriod.messagesReceived()).isZero();
            assertThat(postStopPeriod.sendErrorReasons()).isEmpty();
            assertThat(postStopPeriod.publishLatency().getTotalCount()).isZero();
            assertThat(cleanStats.toCumulativeLatencies().publishLatency.getTotalCount()).isZero();

            // Next initialized run starts from zero
            initialize(worker, new Scenario(List.of()));
            assertThat(worker.getCountersStats()).isEqualTo(new CountersStats());
            assertThat(worker.getPeriodStats().messagesSent()).isZero();
        } finally {
            cleanRegistry.close();
        }

        // Failed stopAll leaves stats intact instead of resetting
        PrometheusMeterRegistry failedRegistry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        WorkerStats failedStats = new WorkerStats(failedRegistry);
        try (LocalWorker worker =
                new LocalWorker(
                        failedStats, Duration.ofSeconds(2), Duration.ofSeconds(2), Duration.ofSeconds(2))) {
            BenchmarkProducer failingCloseProducer = mock(BenchmarkProducer.class);
            when(failingCloseProducer.sendAsync(any(), any()))
                    .thenReturn(CompletableFuture.failedFuture(new IOException("send failed")));
            doThrow(new IOException("close failed")).when(failingCloseProducer).close();
            initialize(worker, new Scenario(List.of(failingCloseProducer)));
            worker.createProducers(List.of("topic"));
            worker.startLoad(
                    new ProducerWorkAssignment(List.of(new byte[16]), 10_000, KeyDistributorType.NO_KEY));
            waitUntil(() -> worker.getCountersStats().messageSendErrors() >= 1);

            assertThatThrownBy(worker::stopAll)
                    .satisfies(
                            t -> assertThat(messages(t)).anyMatch(m -> m != null && m.contains("close failed")));
            assertThat(worker.canReuseAfterFailure()).isFalse();
            assertThat(failedStats.toCountersStats().messageSendErrors()).isPositive();
            assertThat(failedStats.toPeriodStats().sendErrorReasons()).isNotEmpty();
        } finally {
            failedRegistry.close();
        }
    }

    // SEM-STAT-06: latched faults from producer tasks or consumer callbacks surface on all stats
    // and reset calls, and on stopAll unless already reported
    @Test
    @Timeout(10)
    void semStat06LatchedFaultSurfacesOnAllStatsAndResetEndpointsAndFromConsumerCallbacks()
            throws Exception {
        // Producer synchronous throw latches onto run and fails periodStats, cumulativeLatencies,
        // countersStats, and resetStats; stopAll does not re-report an already-reported fault
        BenchmarkProducer broken = mock(BenchmarkProducer.class);
        when(broken.sendAsync(any(), any())).thenThrow(new IllegalStateException("producer boom"));
        try (LocalWorker worker = worker(new Scenario(List.of(broken)), Duration.ofSeconds(2))) {
            worker.createProducers(List.of("topic"));
            worker.startLoad(assignment());
            waitUntil(() -> {
                try {
                    worker.getPeriodStats();
                    return false;
                } catch (IllegalStateException e) {
                    return e.getMessage().contains("Producer or callback task failed");
                }
            });

            assertThatThrownBy(worker::getPeriodStats)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("Producer or callback task failed")
                    .hasCauseInstanceOf(IllegalStateException.class);
            assertThatThrownBy(worker::getCumulativeLatencies)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("Producer or callback task failed");
            assertThatThrownBy(worker::getCountersStats)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("Producer or callback task failed");
            assertThatThrownBy(worker::resetStats)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("Producer or callback task failed");
            worker.stopAll();
            assertThat(worker.canReuseAfterFailure()).isTrue();
        }

        // ConsumerCallback fault propagates to latch, fails all stats/reset endpoints, and surfaces on
        // stopAll only when no earlier request already reported it
        PrometheusMeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        try {
            WorkerStats spyStats = spy(new WorkerStats(registry));
            doThrow(new RuntimeException("callback boom"))
                    .when(spyStats)
                    .recordMessageReceived(anyLong(), anyLong());

            Scenario firstScenario = new Scenario(List.of());
            firstScenario.consumers = List.of(mock(BenchmarkConsumer.class));
            try (LocalWorker worker =
                    new LocalWorker(
                            spyStats, Duration.ofSeconds(2), Duration.ofSeconds(2), Duration.ofSeconds(2))) {
                initialize(worker, firstScenario);
                worker.createConsumers(assignmentForConsumer());
                assertThatThrownBy(() ->
                                firstScenario.callback.messageReceived(new byte[8], System.currentTimeMillis()))
                        .hasMessage("callback boom");

                // Unreported fault surfaces on stopAll
                assertThatThrownBy(worker::stopAll)
                        .isInstanceOf(IllegalStateException.class)
                        .satisfies(t ->
                                assertThat(messages(t)).anyMatch(m -> m != null && m.contains("callback boom")));
            }

            Scenario secondScenario = new Scenario(List.of());
            secondScenario.consumers = List.of(mock(BenchmarkConsumer.class));
            secondScenario.closeFailure = new IOException("cleanup boom");
            try (LocalWorker worker =
                    new LocalWorker(
                            spyStats, Duration.ofSeconds(2), Duration.ofSeconds(2), Duration.ofSeconds(2))) {
                initialize(worker, secondScenario);
                worker.createConsumers(assignmentForConsumer());
                assertThatThrownBy(() ->
                                secondScenario.callback.messageReceived(new byte[8], System.currentTimeMillis()))
                        .hasMessage("callback boom");

                assertThatThrownBy(worker::getPeriodStats)
                        .isInstanceOf(IllegalStateException.class)
                        .hasRootCauseMessage("callback boom");
                assertThatThrownBy(worker::getCumulativeLatencies)
                        .isInstanceOf(IllegalStateException.class)
                        .hasRootCauseMessage("callback boom");
                assertThatThrownBy(worker::getCountersStats)
                        .isInstanceOf(IllegalStateException.class)
                        .hasRootCauseMessage("callback boom");
                assertThatThrownBy(worker::resetStats)
                        .isInstanceOf(IllegalStateException.class)
                        .hasRootCauseMessage("callback boom");

                // Cleanup failure still fails stopAll even after the latched fault was already reported
                assertThatThrownBy(worker::stopAll)
                        .satisfies(t -> {
                            List<String> msgs = messages(t);
                            assertThat(msgs).anyMatch(m -> m != null && m.contains("cleanup boom"));
                            assertThat(msgs).noneMatch(m -> m != null && m.contains("callback boom"));
                        });
            }
        } finally {
            registry.close();
        }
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

    private static ConsumerAssignment telemetryConsumerAssignment() {
        ConsumerAssignment assignment = assignmentForConsumer();
        assignment.partitionTelemetry = true;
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
        private final Supplier<CompletableFuture<List<BenchmarkProducer>>> createProducers;
        private List<BenchmarkConsumer> consumers = List.of();
        private volatile ConsumerCallback callback;
        private Exception closeFailure;
        private boolean supportsPartitionTelemetry;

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
        public boolean supportsPartitionTelemetry() {
            return scenario.supportsPartitionTelemetry;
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
            return CompletableFuture.completedFuture(scenario.consumers);
        }

        @Override
        public void close() throws Exception {
            if (scenario.closeFailure != null) {
                throw scenario.closeFailure;
            }
        }
    }
}
