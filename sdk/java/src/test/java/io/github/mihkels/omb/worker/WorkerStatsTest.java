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

import io.github.mihkels.omb.driver.RebalanceEvent;
import io.github.mihkels.omb.worker.commands.CountersStats;
import io.github.mihkels.omb.worker.commands.PeriodStats;
import io.github.mihkels.omb.worker.commands.RunPhase;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class WorkerStatsTest {

    // SEM-LAT-11: PeriodStats.load samples interval CPU and GC fractions
    @Test
    void periodStatsCarryThisJvmsCpuAndGcLoad() {
        PrometheusMeterRegistry registry = new PrometheusMeterRegistry(key -> null);
        try {
            WorkerStats stats = new WorkerStats(registry);
            stats.toPeriodStats();
            // HotSpot reports both readings, so every later snapshot has a load between 0 and 1
            assertThat(stats.toPeriodStats().load())
                    .satisfies(load -> {
                        assertThat(load.cpu()).isBetween(0.0, 1.0);
                        assertThat(load.gc()).isBetween(0.0, 1.0);
                    });
        } finally {
            registry.close();
        }
    }

    @Test
    void phaseGaugeMarksOnlyTheCurrentPhase() {
        PrometheusMeterRegistry registry = new PrometheusMeterRegistry(key -> null);
        try {
            WorkerStats stats = new WorkerStats(registry);
            assertThat(registry.get("benchmark_phase").gauges())
                    .allSatisfy(gauge -> assertThat(gauge.value()).isZero());
            stats.setPhase(RunPhase.BACKLOG_BUILD);
            assertThat(registry.get("benchmark_phase").tag("phase", "backlog_build").gauge().value())
                    .isEqualTo(1);
            assertThat(registry.get("benchmark_phase").tag("phase", "measure").gauge().value()).isZero();
        } finally {
            registry.close();
        }
    }

    // SEM-LAT-01, SEM-LAT-02, SEM-LAT-03, SEM-LAT-04, SEM-LAT-08, SEM-STAT-01: microsecond
    // truncation, publish/delay/schedule latencies, and interval reset on GET /period-stats
    @Test
    void stalledScheduleAppearsInCorrectedTailButNotServiceTime() {
        PrometheusMeterRegistry registry = new PrometheusMeterRegistry(key -> null);
        try {
            WorkerStats stats = new WorkerStats(registry);
            RunCallbacks callbacks =
                    new RunCallbacks(
                            stats,
                            failure -> {
                                throw new AssertionError(failure);
                            });
            AtomicLong clock = new AtomicLong();
            for (int i = 0; i < 100; i++) {
                long intended = clock.get();
                clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(i < 98 ? 0 : 100));
                long sent = clock.get();
                assertThat(callbacks.beginSend()).isTrue();
                clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(1));
                callbacks.completeSend(128, intended, sent, clock::get, null);
            }

            var period = stats.toPeriodStats();
            assertThat(period.publishLatency().getValueAtPercentile(99)).isEqualTo(1_000);
            assertThat(period.publishDelayLatency().getValueAtPercentile(99))
                    .isEqualTo(period.publishDelayLatency().highestEquivalentValue(100_000));
            assertThat(period.publishScheduleLatency().getValueAtPercentile(99))
                    .isEqualTo(period.publishScheduleLatency().highestEquivalentValue(101_000));
            assertThat(period.publishScheduleLatency().getTotalCount()).isEqualTo(100);
            assertThat(stats.toPeriodStats().publishScheduleLatency().getTotalCount()).isZero();
            var cumulative = stats.toCumulativeLatencies();
            assertThat(cumulative.publishScheduleLatency).isEqualTo(period.publishScheduleLatency());
            assertThat(stats.toCumulativeLatencies().publishScheduleLatency.getTotalCount()).isZero();
            var timer = registry.get("produce_schedule_latency").timer();
            assertThat(timer.count()).isEqualTo(100);
            assertThat(timer.max(TimeUnit.MICROSECONDS)).isEqualTo(101_000);
            assertThat(registry.scrape()).contains("produce_schedule_latency_seconds_count 100");
        } finally {
            registry.close();
        }
    }

    @Test
    void noScheduleLagEqualsServiceTimeAndResetClearsCorrectedLatency() {
        PrometheusMeterRegistry registry = new PrometheusMeterRegistry(key -> null);
        try {
            WorkerStats stats = new WorkerStats(registry);
            stats.recordProducerSuccess(128, 1_000_000, 1_000_000, 2_000_000);
            var period = stats.toPeriodStats();
            assertThat(period.publishScheduleLatency()).isEqualTo(period.publishLatency());
            var cumulative = stats.toCumulativeLatencies();
            assertThat(cumulative.publishScheduleLatency).isEqualTo(cumulative.publishLatency);

            stats.recordProducerSuccess(128, 0, 0, TimeUnit.SECONDS.toNanos(90));
            assertThat(stats.toPeriodStats().publishScheduleLatency().getValueAtPercentile(99))
                    .isBetween(60_000_000L, 60_000_511L);
            stats.resetLatencies();
            assertThat(stats.toPeriodStats().publishScheduleLatency().getTotalCount()).isZero();
            assertThat(stats.toCumulativeLatencies().publishScheduleLatency.getTotalCount()).isZero();
        } finally {
            registry.close();
        }
    }

    // SEM-STAT-03: sendErrorReasons retained across periods until reset
    @Test
    void keepsTheLastSendErrorReasonUntilReset() {
        PrometheusMeterRegistry registry = new PrometheusMeterRegistry(key -> null);
        try {
            WorkerStats stats = new WorkerStats(registry);
            assertThat(stats.toPeriodStats().sendErrorReasons()).isEmpty();

            stats.recordProducerFailure(new IllegalStateException("first"));
            stats.recordProducerFailure(new CompletionException(new IOException("broker down")));

            assertThat(stats.toPeriodStats().sendErrorReasons())
                    .isEqualTo(Map.of("local", "java.io.IOException: broker down"));
            // Still reported in the next period, even without new failures
            assertThat(stats.toPeriodStats().sendErrorReasons()).hasSize(1);

            stats.reset();
            assertThat(stats.toPeriodStats().sendErrorReasons()).isEmpty();

            // The reset after warm-up also forgets a warm-up failure
            stats.recordProducerFailure(new IOException("warm-up"));
            stats.resetLatencies();
            assertThat(stats.toPeriodStats().sendErrorReasons()).isEmpty();
        } finally {
            registry.close();
        }
    }

    // SEM-STAT-02: monotonic run totals in CountersStats and PeriodStats
    @Test
    void resetClearsErrorTotalsForTheNextRun() {
        PrometheusMeterRegistry registry = new PrometheusMeterRegistry(key -> null);
        try {
            WorkerStats stats = new WorkerStats(registry);
            stats.recordMessageSent();
            stats.recordMessageReceived(128, 1);
            stats.recordProducerFailure(new IllegalStateException("broker down"));
            stats.recordProducerFailure(new IllegalStateException("broker down"));

            assertThat(stats.toCountersStats()).isEqualTo(new CountersStats(1, 2, 1));
            assertThat(stats.toPeriodStats().totalMessageSendErrors()).isEqualTo(2);
            stats.recordProducerFailure(new IllegalStateException("broker down"));

            stats.reset();

            assertThat(stats.toCountersStats()).isEqualTo(new CountersStats());
            var period = stats.toPeriodStats();
            assertThat(period.messageSendErrors()).isZero();
            assertThat(period.totalMessageSendErrors()).isZero();
            assertThat(registry.get("message_send_errors").counter().count()).isEqualTo(3);

            stats.recordProducerFailure(new IllegalStateException("broker down"));
            assertThat(stats.toCountersStats().messageSendErrors()).isEqualTo(1);
        } finally {
            registry.close();
        }
    }

    // SEM-LAT-06: 4-digit precision, 60s publish / 12h e2e clamp, no latency on failed send
    @Test
    void semLat06HistogramsUse4DigitsClampAt60sAnd12hAndSkipLatencyOnFailedSend() {
        PrometheusMeterRegistry registry = new PrometheusMeterRegistry(key -> null);
        try {
            WorkerStats stats = new WorkerStats(registry);

            // Failed sends increment error counters and record zero samples in all four histograms
            stats.recordProducerFailure(new IOException("broker down"));
            PeriodStats afterFailurePeriod = stats.toPeriodStats();
            assertThat(afterFailurePeriod.messageSendErrors()).isEqualTo(1);
            assertThat(afterFailurePeriod.totalMessageSendErrors()).isEqualTo(1);
            assertThat(afterFailurePeriod.messagesSent()).isZero();
            assertThat(afterFailurePeriod.publishLatency().getTotalCount()).isZero();
            assertThat(afterFailurePeriod.publishDelayLatency().getTotalCount()).isZero();
            assertThat(afterFailurePeriod.publishScheduleLatency().getTotalCount()).isZero();
            assertThat(afterFailurePeriod.endToEndLatency().getTotalCount()).isZero();
            var afterFailureCumulative = stats.toCumulativeLatencies();
            assertThat(afterFailureCumulative.publishLatency.getTotalCount()).isZero();
            assertThat(afterFailureCumulative.publishDelayLatency.getTotalCount()).isZero();
            assertThat(afterFailureCumulative.publishScheduleLatency.getTotalCount()).isZero();
            assertThat(afterFailureCumulative.endToEndLatency.getTotalCount()).isZero();

            // Record values exceeding 60 s (publish*) and 12 h (endToEnd)
            long sixtySecondsMicros = 60_000_000L;
            long twelveHoursMicros = 43_200_000_000L;
            long intendedNs = 0L;
            long sendNs = TimeUnit.SECONDS.toNanos(90);
            long ackNs = TimeUnit.SECONDS.toNanos(180);
            stats.recordProducerSuccess(64, intendedNs, sendNs, ackNs);
            stats.recordMessageReceived(64, TimeUnit.HOURS.toMicros(24));

            PeriodStats period = stats.toPeriodStats();
            assertThat(period.publishLatency().getNumberOfSignificantValueDigits()).isEqualTo(4);
            assertThat(period.publishDelayLatency().getNumberOfSignificantValueDigits()).isEqualTo(4);
            assertThat(period.publishScheduleLatency().getNumberOfSignificantValueDigits()).isEqualTo(4);
            assertThat(period.endToEndLatency().getNumberOfSignificantValueDigits()).isEqualTo(4);

            assertThat(period.publishLatency().getMaxValue())
                    .isEqualTo(period.publishLatency().highestEquivalentValue(sixtySecondsMicros));
            assertThat(period.publishDelayLatency().getMaxValue())
                    .isEqualTo(period.publishDelayLatency().highestEquivalentValue(sixtySecondsMicros));
            assertThat(period.publishScheduleLatency().getMaxValue())
                    .isEqualTo(period.publishScheduleLatency().highestEquivalentValue(sixtySecondsMicros));
            assertThat(period.endToEndLatency().getMaxValue())
                    .isEqualTo(period.endToEndLatency().highestEquivalentValue(twelveHoursMicros));
        } finally {
            registry.close();
        }
    }

    // SEM-LAT-09: cumulative read does not clear interval view and period read does not clear
    // cumulative view
    @Test
    void semLat09CumulativeLatenciesDoNotClearIntervalViewsAndViceVersa() {
        PrometheusMeterRegistry registry = new PrometheusMeterRegistry(key -> null);
        try {
            WorkerStats stats = new WorkerStats(registry);

            // Record into all four histograms, then read cumulative BEFORE interval
            stats.recordProducerSuccess(
                    128, 0, TimeUnit.MICROSECONDS.toNanos(100), TimeUnit.MICROSECONDS.toNanos(400));
            stats.recordMessageReceived(128, 700);

            var cumulativeFirst = stats.toCumulativeLatencies();
            assertThat(cumulativeFirst.publishLatency.getTotalCount()).isEqualTo(1);
            assertThat(cumulativeFirst.publishDelayLatency.getTotalCount()).isEqualTo(1);
            assertThat(cumulativeFirst.publishScheduleLatency.getTotalCount()).isEqualTo(1);
            assertThat(cumulativeFirst.endToEndLatency.getTotalCount()).isEqualTo(1);

            // Second cumulative read is empty, while interval view still retains all samples
            var cumulativeEmpty = stats.toCumulativeLatencies();
            assertThat(cumulativeEmpty.publishLatency.getTotalCount()).isZero();
            assertThat(cumulativeEmpty.endToEndLatency.getTotalCount()).isZero();

            PeriodStats intervalAfterCumulative = stats.toPeriodStats();
            assertThat(intervalAfterCumulative.publishLatency().getTotalCount()).isEqualTo(1);
            assertThat(intervalAfterCumulative.publishDelayLatency().getTotalCount()).isEqualTo(1);
            assertThat(intervalAfterCumulative.publishScheduleLatency().getTotalCount()).isEqualTo(1);
            assertThat(intervalAfterCumulative.endToEndLatency().getTotalCount()).isEqualTo(1);
            assertThat(stats.toPeriodStats().publishLatency().getTotalCount()).isZero();

            // Reverse order: reading interval must not clear cumulative
            stats.recordProducerSuccess(
                    64, 0, TimeUnit.MICROSECONDS.toNanos(50), TimeUnit.MICROSECONDS.toNanos(250));
            stats.recordMessageReceived(64, 500);
            PeriodStats intervalFirst = stats.toPeriodStats();
            assertThat(intervalFirst.publishLatency().getTotalCount()).isEqualTo(1);
            assertThat(intervalFirst.endToEndLatency().getTotalCount()).isEqualTo(1);

            var cumulativeAfterInterval = stats.toCumulativeLatencies();
            assertThat(cumulativeAfterInterval.publishLatency.getTotalCount()).isEqualTo(1);
            assertThat(cumulativeAfterInterval.publishDelayLatency.getTotalCount()).isEqualTo(1);
            assertThat(cumulativeAfterInterval.publishScheduleLatency.getTotalCount()).isEqualTo(1);
            assertThat(cumulativeAfterInterval.endToEndLatency.getTotalCount()).isEqualTo(1);
        } finally {
            registry.close();
        }
    }

    // SEM-STAT-04: resetLatencies preserves all message, byte, total, and delivery counters
    @Test
    void semStat04ResetLatenciesPreservesAllMessageAndDeliveryCounters() {
        PrometheusMeterRegistry registry = new PrometheusMeterRegistry(key -> null);
        try {
            WorkerStats stats = new WorkerStats(registry);
            stats.recordProducerSuccess(100, 0, 1_000, 2_000);
            stats.recordVerifiedSend();
            stats.recordProducerFailure(new IOException("send error"));
            stats.recordMessageReceived(200, 5_000);
            stats.recordDelivery(DeliveryVerifier.Outcome.NEW);
            stats.recordDelivery(DeliveryVerifier.Outcome.DUPLICATE);
            stats.recordDelivery(DeliveryVerifier.Outcome.NEW_OUT_OF_ORDER);
            stats.recordPartitionPublish("topic", 0, 1_000);
            stats.recordPartitionReceive("topic", 0, 5_000);
            stats.recordRebalance(
                    "topic", new RebalanceEvent(RebalanceEvent.Kind.ASSIGNED, 1L, List.of(0)));

            stats.resetLatencies();

            PeriodStats period = stats.toPeriodStats();
            assertThat(period.messagesSent()).isEqualTo(1);
            assertThat(period.messageSendErrors()).isEqualTo(1);
            assertThat(period.bytesSent()).isEqualTo(100);
            assertThat(period.messagesReceived()).isEqualTo(1);
            assertThat(period.bytesReceived()).isEqualTo(200);
            assertThat(period.totalMessagesSent()).isEqualTo(1);
            assertThat(period.totalMessageSendErrors()).isEqualTo(1);
            assertThat(period.totalMessagesReceived()).isEqualTo(1);
            assertThat(period.publishLatency().getTotalCount()).isZero();
            assertThat(period.publishDelayLatency().getTotalCount()).isZero();
            assertThat(period.publishScheduleLatency().getTotalCount()).isZero();
            assertThat(period.endToEndLatency().getTotalCount()).isZero();
            assertThat(period.partitions()).isEmpty();
            assertThat(period.rebalances()).isEmpty();
            assertThat(period.droppedRebalances()).isZero();
            assertThat(period.sendErrorReasons()).isEmpty();

            var cumulative = stats.toCumulativeLatencies();
            assertThat(cumulative.publishLatency.getTotalCount()).isZero();
            assertThat(cumulative.publishDelayLatency.getTotalCount()).isZero();
            assertThat(cumulative.publishScheduleLatency.getTotalCount()).isZero();
            assertThat(cumulative.endToEndLatency.getTotalCount()).isZero();

            assertThat(stats.toCountersStats()).isEqualTo(new CountersStats(1, 1, 1, 1, 2, 1, 1));
        } finally {
            registry.close();
        }
    }
}
