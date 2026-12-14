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
package io.github.mihkels.omb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.assertj.core.api.Assertions.within;

import io.github.mihkels.omb.Finding.Severity;
import io.github.mihkels.omb.worker.WorkerClock;
import io.github.mihkels.omb.worker.commands.RunPhase;
import io.github.mihkels.omb.worker.commands.WorkerLoad;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

class RunChecksTest {
    private static final int PERIODS = 12;

    @Test
    void healthyRunHasNoFindings() {
        assertThat(new RunChecks().evaluate(workload(), healthy())).isEmpty();
    }

    @Test
    void flagsRateShortfallForFixedRateWorkloads() {
        TestResult result = healthy();
        result.summary = summary(600, 1_000_000, 0);

        Finding finding = only(new RunChecks().evaluate(workload(), result));

        assertThat(finding.check()).isEqualTo("rateShortfall");
        assertThat(finding.severity()).isEqualTo(Severity.INVALID);
        assertThat(finding.value()).isEqualTo(0.4, within(1e-9));
        assertThat(finding.limit()).isEqualTo(0.05);
    }

    @Test
    void flagsRetriedRunWithEarlierFailures() {
        TestResult result = healthy();
        result.attempts = 3;
        result.failedAttempts = List.of("worker timed out", "connection refused");

        Finding finding = only(new RunChecks().evaluate(workload(), result));

        assertThat(finding.check()).isEqualTo("retried");
        assertThat(finding.severity()).isEqualTo(Severity.WARNING);
        assertThat(finding.message()).contains("3 attempts", "worker timed out; connection refused");
        assertThat(Validity.of(List.of(finding)).status()).isEqualTo(Validity.Status.WARNING);
    }

    @Test
    void verdictIsTheWorstFindingSeverity() {
        Finding info = new Finding("tailSamples", Severity.INFO, "few", null, null);
        Finding warning = new Finding("shortWindow", Severity.WARNING, "short", null, null);
        Finding invalid = new Finding("rateShortfall", Severity.INVALID, "slow", null, null);

        assertThat(Validity.of(new RunChecks().evaluate(workload(), healthy())).status())
                .isEqualTo(Validity.Status.VALID);
        assertThat(Validity.of(List.of(info)).status()).isEqualTo(Validity.Status.VALID);
        assertThat(Validity.of(List.of(info, warning)).status()).isEqualTo(Validity.Status.WARNING);
        assertThat(Validity.of(List.of(invalid, warning)).findings()).containsExactly(invalid, warning);
        assertThat(Validity.of(List.of(warning, invalid, info)).status())
                .isEqualTo(Validity.Status.INVALID);
    }

    @Test
    void skipsRateShortfallWithoutFixedRate() {
        Workload workload = workload();
        workload.producerRate = 0;
        TestResult result = healthy();
        result.summary = summary(600, 1_000_000, 0);

        assertThat(new RunChecks().evaluate(workload, result)).isEmpty();
    }

    @Test
    void flagsBacklogGrowingThroughTheMeasuredWindow() {
        TestResult result = healthy();
        for (int i = 0; i < result.backlog.size(); i++) {
            result.backlog.set(i, i * 5_000L);
        }

        Finding finding = only(new RunChecks().evaluate(workload(), result));

        assertThat(finding.check()).isEqualTo("backlogGrowth");
        assertThat(finding.value()).isEqualTo(50.0); // 50k messages at 1000 msg/s; warm-up excluded
    }

    @Test
    void measuresBacklogGrowthPerSubscription() {
        TestResult result = healthy();
        for (int i = 0; i < result.backlog.size(); i++) {
            result.backlog.set(i, i * 1_200L); // 12k copies over the measured window
        }
        Workload threeSubscriptions = workload();
        threeSubscriptions.subscriptionsPerTopic = 3;

        // 12k copies across 3 subscriptions at 1000 msg/s is 4 s of lag, under the 10 s limit
        assertThat(new RunChecks().evaluate(threeSubscriptions, result)).isEmpty();

        Finding finding = only(new RunChecks().evaluate(workload(), result));
        assertThat(finding.check()).isEqualTo("backlogGrowth");
        assertThat(finding.value()).isEqualTo(12.0);
    }

    @Test
    void skipsBacklogGrowthForPauseAndBacklogWorkloads() {
        TestResult result = healthy();
        for (int i = 0; i < result.backlog.size(); i++) {
            result.backlog.set(i, i * 5_000L);
        }
        Workload paused = workload();
        paused.consumerPause = new Workload.ConsumerPause(1, 1);
        Workload backlog = workload();
        backlog.consumerBacklogSizeGB = 1;

        assertThat(new RunChecks().evaluate(paused, result)).isEmpty();
        assertThat(new RunChecks().evaluate(backlog, result)).isEmpty();
    }

    @Test
    void flagsShortMeasuredWindow() {
        Workload workload = workload();
        workload.testDurationMinutes = 2;

        Finding finding = only(new RunChecks().evaluate(workload, healthy()));

        assertThat(finding.check()).isEqualTo("shortWindow");
        assertThat(finding.value()).isEqualTo(2.0);
        assertThat(finding.limit()).isEqualTo(5.0);
    }

    @Test
    void flagsTooFewSamplesForTheLowestUnreliablePercentile() {
        TestResult result = healthy();
        result.summary = summary(1000, 5_000, 0);

        Finding finding = only(new RunChecks().evaluate(workload(), result));

        assertThat(finding.check()).isEqualTo("tailSamples");
        assertThat(finding.severity()).isEqualTo(Severity.WARNING);
        assertThat(finding.message()).contains("p99.9");
        assertThat(finding.limit()).isEqualTo(10_000.0);
    }

    @Test
    void tooFewSamplesForP9999AloneIsInfo() {
        TestResult result = healthy();
        result.summary = summary(1000, 50_000, 0);

        Finding finding = only(new RunChecks().evaluate(workload(), result));

        assertThat(finding.severity()).isEqualTo(Severity.INFO);
        assertThat(finding.message()).contains("p99.99");
    }

    @Test
    void flagsSendErrorsWithTheReasonOfEachWorker() {
        TestResult result = healthy();
        result.summary = summary(1000, 1_000_000, 3);
        result.sendErrorReasons.put("worker-2", "TimeoutException: expired");
        result.sendErrorReasons.put("worker-1", "broker unavailable");

        Finding finding = only(new RunChecks().evaluate(workload(), result));

        assertThat(finding.check()).isEqualTo("sendErrors");
        assertThat(finding.value()).isEqualTo(3.0);
        assertThat(finding.message())
                .contains("3 sends failed")
                .contains(
                        "worker worker-1: broker unavailable; worker worker-2: TimeoutException: expired");
    }

    @Test
    void flagsGrowingPublishDelay() {
        TestResult result = healthy();
        for (int i = 0; i < result.publishDelayLatencyAvg.size(); i++) {
            result.publishDelayLatencyAvg.set(i, i * 10_000.0); // +10 ms per period
        }

        Finding finding = only(new RunChecks().evaluate(workload(), result));

        assertThat(finding.check()).isEqualTo("publishDelayGrowth");
        assertThat(finding.value()).isEqualTo(60.0);
    }

    @Test
    void flagsRunThatFellBehindScheduleAndCaughtUpAsInvalid() {
        // Saturated run from #590: rate above target after replaying a 6 s backlog
        TestResult result = healthy();
        result.summary = summary(1_680_000, 1_000_000_000, 0);
        result.aggregatedPublishDelayLatency99pct = 6_000_000; // µs

        Workload workload = workload();
        workload.producerRate = 1_600_000;
        List<Finding> findings = new RunChecks().evaluate(workload, result);
        Finding finding = only(findings);

        assertThat(finding.check()).isEqualTo("publishDelay");
        assertThat(finding.severity()).isEqualTo(Severity.INVALID);
        assertThat(finding.value()).isEqualTo(6000.0);
        assertThat(finding.limit()).isEqualTo(100.0);
        assertThat(finding.message()).contains("6000.0 ms", "fell behind");
        assertThat(Validity.of(findings).status()).isEqualTo(Validity.Status.INVALID);
    }

    @Test
    void acceptsSmallPublishDelayAndSkipsRateDiscovery() {
        TestResult result = healthy();
        result.aggregatedPublishDelayLatency99pct = 900; // 0.9 ms, a healthy run
        assertThat(new RunChecks().evaluate(workload(), result)).isEmpty();

        result.aggregatedPublishDelayLatency99pct = 6_000_000;
        Workload discovery = workload();
        discovery.producerRate = 0;
        assertThat(new RunChecks().evaluate(discovery, result)).isEmpty();

        // Staged workloads also set producerRate to 0 but keep a schedule
        Workload staged = workload();
        staged.producerRate = 0;
        staged.stages = List.of(new Workload.Stage(15, 1000));
        assertThat(new RunChecks().evaluate(staged, result))
                .extracting(Finding::check)
                .containsExactly("publishDelay");

        RunChecks checks = new RunChecks();
        checks.disabled = List.of("publishDelay");
        assertThat(checks.evaluate(workload(), result)).isEmpty();

        checks = new RunChecks();
        checks.maxPublishDelayMs = 10_000;
        assertThat(checks.evaluate(workload(), result)).isEmpty();
    }

    @Test
    void flagsClockOffsetSpreadAboveTheFractionOfP50EndToEnd() {
        TestResult result = healthy();
        result.aggregatedEndToEndLatency50pct = 5;
        result.metadata =
                metadata(
                        new WorkerClock("p", "producer", 0, 0.4, 0.5),
                        new WorkerClock("c", "consumer", 2, 0.4, 0.0));

        List<Finding> findings = new RunChecks().evaluate(workload(), result);
        Finding finding = only(findings);

        assertThat(Validity.of(findings).status()).isEqualTo(Validity.Status.WARNING);
        assertThat(finding.check()).isEqualTo("clockOffset");
        assertThat(finding.severity()).isEqualTo(Severity.WARNING);
        assertThat(finding.message()).startsWith("End-to-end latency is unreliable");
        assertThat(finding.value()).isEqualTo(2.0);
        assertThat(finding.limit()).isCloseTo(0.5, within(1e-9));
    }

    @Test
    void smallClockOffsetOrLocalRunIsNotFlagged() {
        TestResult result = healthy();
        result.aggregatedEndToEndLatency50pct = 5;
        result.metadata =
                metadata(
                        new WorkerClock("p", "producer", 0, 0.4, 0.0),
                        new WorkerClock("c", "consumer", 0.3, 0.4, 0.0));
        assertThat(new RunChecks().evaluate(workload(), result)).isEmpty();

        result.metadata = metadata(new WorkerClock("local", "local", 0, 0, 0.0));
        assertThat(new RunChecks().evaluate(workload(), result)).isEmpty();
    }

    @Test
    void flagsClockOffsetWhenNegativeSkewZeroesP50EndToEndLatency() {
        TestResult result = healthy();
        result.aggregatedEndToEndLatency50pct = 0;
        result.metadata =
                metadata(
                        new WorkerClock("p", "producer", 5.0, 0.4, 0.0),
                        new WorkerClock("c", "consumer", 0.0, 0.4, 0.0));

        Finding finding = only(new RunChecks().evaluate(workload(), result));

        assertThat(finding.check()).isEqualTo("clockOffset");
        assertThat(finding.severity()).isEqualTo(Severity.WARNING);
        assertThat(finding.value()).isEqualTo(5.0);
        assertThat(finding.limit()).isZero();
        assertThat(finding.message()).contains("5.000 ms").contains("0 ms");
    }

    @Test
    void zeroP50IsNotFlaggedWithoutBothClockSpreadAndConsumedMessages() {
        TestResult noSpread = healthy();
        noSpread.aggregatedEndToEndLatency50pct = 0;
        noSpread.metadata =
                metadata(
                        new WorkerClock("p", "producer", 2.0, 0.4, 0.0),
                        new WorkerClock("c", "consumer", 2.0, 0.4, 0.0));
        assertThat(new RunChecks().evaluate(workload(), noSpread)).isEmpty();

        TestResult local = healthy();
        local.aggregatedEndToEndLatency50pct = 0;
        local.metadata = metadata(new WorkerClock("local", "local", 0, 0, 0.0));
        assertThat(new RunChecks().evaluate(workload(), local)).isEmpty();

        TestResult noConsumers = healthy();
        noConsumers.aggregatedEndToEndLatency50pct = 0;
        noConsumers.summary = new ResultSummary(1000, 0, 1, 1_000_000, 0, 20, 1000);
        noConsumers.consumeRate.clear();
        noConsumers.metadata =
                metadata(
                        new WorkerClock("p", "producer", 5.0, 0.4, 0.0),
                        new WorkerClock("c", "consumer", 0.0, 0.4, 0.0));
        assertThat(new RunChecks().evaluate(workload(), noConsumers)).isEmpty();
    }

    @Test
    void clockOffsetsRoundTripAndOldResultsReadWithNone() throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        ResultMetadata metadata = metadata(new WorkerClock("p", "producer", 1.5, 0.4, null));

        String json = mapper.writeValueAsString(metadata);

        assertThat(json).contains("\"clockOffsets\"").doesNotContain("driftMs");
        assertThat(mapper.readValue(json, ResultMetadata.class).clockOffsets())
                .isEqualTo(metadata.clockOffsets());
        String old = json.replaceAll(",\"clockOffsets\":\\[.*\\]", "");
        assertThat(old).doesNotContain("clockOffsets");
        assertThat(mapper.readValue(old, ResultMetadata.class).clockOffsets()).isEmpty();
        assertThat(mapper.writeValueAsString(metadata())).doesNotContain("clockOffsets");
    }

    @Test
    void disabledChecksStayQuiet() {
        Workload workload = workload();
        workload.testDurationMinutes = 2;
        TestResult result = healthy();
        result.summary = summary(600, 5_000, 3);
        RunChecks checks = new RunChecks();
        checks.disabled = List.of("rateShortfall", "shortWindow", "tailSamples");

        assertThat(checks.evaluate(workload, result))
                .extracting(Finding::check)
                .containsExactly("sendErrors");
    }

    @Test
    void limitsAreConfigurable() {
        TestResult result = healthy();
        result.summary = summary(900, 1_000_000, 3);
        RunChecks checks = new RunChecks();
        checks.maxRateShortfall = 0.2;
        checks.maxSendErrors = 5;

        assertThat(checks.evaluate(workload(), result)).isEmpty();
    }

    @Test
    void runToRunVarianceFlagsOnlyNoisyMetricsAndCanBeDisabled() {
        var metrics =
                Map.of(
                        "publishRateAvg", RepeatSummary.stats(new double[] {100, 1000, 100}),
                        "aggregatedPublishLatency99pct", RepeatSummary.stats(new double[] {5, 5, 5}),
                        "single", RepeatSummary.stats(new double[] {5}));
        RunChecks checks = new RunChecks();

        Finding finding = only(checks.runToRunVariance(metrics));
        assertThat(finding.check()).isEqualTo("runToRunVariance");
        assertThat(finding.severity()).isEqualTo(Severity.WARNING);
        assertThat(finding.value()).isEqualTo(1.299, within(1e-3));
        assertThat(finding.limit()).isEqualTo(0.1);
        assertThat(RepeatSummary.stats(new double[] {5}).cv()).isNull();

        checks.maxRunToRunCv = 2;
        assertThat(checks.runToRunVariance(metrics)).isEmpty();
        checks.maxRunToRunCv = 0.1;
        checks.disabled = List.of("runToRunVariance");
        assertThat(checks.runToRunVariance(metrics)).isEmpty();
    }

    @Test
    void rejectsUnknownAndNegativeSettings() {
        Workload workload = workload();
        workload.checks = new RunChecks();
        workload.checks.disabled = List.of("nope");
        assertThatThrownBy(workload::validate).hasMessageContaining("Unknown check 'nope'");

        workload.checks = new RunChecks();
        workload.checks.maxRateShortfall = -1;
        assertThatThrownBy(workload::validate).isInstanceOf(IllegalArgumentException.class);

        workload.checks = new RunChecks();
        workload.checks.minTailSamples = -1;
        assertThatThrownBy(workload::validate).isInstanceOf(IllegalArgumentException.class);

        workload.checks = new RunChecks();
        workload.checks.maxRunToRunCv = Double.NaN;
        assertThatThrownBy(workload::validate).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void flagsSaturatedWorkerCpuOrGcInTheMeasuredWindow() {
        TestResult result = healthy();
        result.workerHealth = new ArrayList<>(Collections.nCopies(PERIODS, new WorkerLoad(0.5, 0.01)));
        assertThat(new RunChecks().evaluate(workload(), result)).isEmpty();

        result.workerHealth.set(5, new WorkerLoad(0.93, 0.01));
        Finding cpu = only(new RunChecks().evaluate(workload(), result));
        assertThat(cpu.check()).isEqualTo("generatorSaturation");
        assertThat(cpu.severity()).isEqualTo(Severity.WARNING);
        assertThat(cpu.message()).contains("CPU use reached 93%", "above 85%", "add workers");
        assertThat(cpu.value()).isEqualTo(0.93);
        assertThat(cpu.limit()).isEqualTo(0.85);
        assertThat(Validity.of(List.of(cpu)).status()).isEqualTo(Validity.Status.WARNING);

        result.workerHealth.set(6, new WorkerLoad(0.5, 0.2));
        assertThat(new RunChecks().evaluate(workload(), result))
                .extracting(Finding::value)
                .containsExactly(0.93, 0.2);
    }

    @Test
    void generatorSaturationIgnoresWarmupAndHonoursLimits() {
        TestResult result = healthy();
        result.workerHealth = new ArrayList<>(Collections.nCopies(PERIODS, new WorkerLoad(0.5, 0.01)));
        // The warm-up period is saturated, the measured window is not
        result.workerHealth.set(0, new WorkerLoad(1, 0.5));
        assertThat(new RunChecks().evaluate(workload(), result)).isEmpty();

        result.workerHealth.set(3, new WorkerLoad(0.9, 0.01));
        RunChecks relaxed = new RunChecks();
        relaxed.maxWorkerCpu = 0.95;
        assertThat(relaxed.evaluate(workload(), result)).isEmpty();
        RunChecks disabled = new RunChecks();
        disabled.disabled = List.of("generatorSaturation");
        assertThat(disabled.evaluate(workload(), result)).isEmpty();

        Workload workload = workload();
        workload.checks = new RunChecks();
        workload.checks.maxWorkerGc = -0.1;
        assertThatThrownBy(workload::validate).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void generatorSaturationHandlesNullGcLoad() {
        TestResult result = healthy();
        result.workerHealth = new ArrayList<>(Collections.nCopies(PERIODS, new WorkerLoad(0.5, null)));
        assertThat(new RunChecks().evaluate(workload(), result)).isEmpty();

        result.workerHealth.set(5, new WorkerLoad(0.93, null));
        Finding cpu = only(new RunChecks().evaluate(workload(), result));
        assertThat(cpu.check()).isEqualTo("generatorSaturation");
        assertThat(cpu.value()).isEqualTo(0.93);
    }

    @Test
    void findingsRoundTripWithLowercaseSeverity() throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        TestResult result = new TestResult();
        result.findings =
                List.of(new Finding("sendErrors", Severity.WARNING, "3 sends failed", 3.0, 0.0));
        result.sendErrorReasons.put("worker-1", "boom");

        String json = mapper.writeValueAsString(result);
        TestResult read = mapper.readValue(json, TestResult.class);

        assertThat(json).contains("\"severity\":\"warning\"").doesNotContain("sendErrorReasons");
        assertThat(read.findings).isEqualTo(result.findings);
        assertThat(mapper.writeValueAsString(new TestResult())).doesNotContain("findings");
    }

    @Test
    void lostMessagesAreInvalidAndDuplicatesAWarning() {
        TestResult result = healthy();
        result.delivery = new Delivery(100, 97, 3, 2, 0);

        List<Finding> findings = new RunChecks().evaluate(workload(), result);

        assertThat(findings)
                .extracting(Finding::check, Finding::severity, Finding::value)
                .containsExactly(
                        tuple("delivery", Severity.INVALID, 3.0), tuple("delivery", Severity.WARNING, 2.0));
        assertThat(Validity.of(findings).status()).isEqualTo(Validity.Status.INVALID);
    }

    @Test
    void reorderingIsAWarningOnlyWhenOrderingIsExpected() {
        TestResult result = healthy();
        result.delivery = new Delivery(100, 100, 0, 0, 4);
        Workload ordered = workload();
        ordered.partitionsPerTopic = 1;
        Workload partitioned = workload();
        partitioned.partitionsPerTopic = 8;

        assertThat(only(new RunChecks().evaluate(ordered, result)).severity())
                .isEqualTo(Severity.WARNING);
        Finding expected = only(new RunChecks().evaluate(partitioned, result));
        assertThat(expected.severity()).isEqualTo(Severity.INFO);
        assertThat(expected.message()).contains("expected with several partitions");
    }

    @Test
    void cleanDeliveryAndDisabledCheckHaveNoFindings() {
        TestResult clean = healthy();
        clean.delivery = new Delivery(100, 100, 0, 0, 0);
        TestResult lossy = healthy();
        lossy.delivery = new Delivery(100, 90, 10, 0, 0);
        RunChecks disabled = new RunChecks();
        disabled.disabled = List.of("delivery");

        assertThat(new RunChecks().evaluate(workload(), clean)).isEmpty();
        assertThat(disabled.evaluate(workload(), lossy)).isEmpty();
    }

    @Test
    void runToRunVarianceSeparatesDifferingClientStacksIntoSeparateSeries() {
        TestResult java1 = resultWithStack(1000, "java", "java 0.6.0", null);
        TestResult java2 = resultWithStack(1010, "java", "java 0.6.0", null);
        TestResult rust1 = resultWithStack(5000, "rust", "rust 0.1.0", "librdkafka 2.16.0");
        TestResult rust2 = resultWithStack(5050, "rust", "rust 0.1.0", "librdkafka 2.16.0");
        TestResult legacy = resultWithStack(9000, "rust", null, "librdkafka 2.16.0");

        RunChecks checks = new RunChecks();
        // Cross-stack rate differences (1000 vs 5000 vs 9000) are not variance within any series
        assertThat(checks.runToRunVariance(List.of(java1, java2, rust1, rust2, legacy))).isEmpty();

        // Variance within one stack series is still flagged and names the stack
        TestResult noisyRust = resultWithStack(500, "rust", "rust 0.1.0", "librdkafka 2.16.0");
        List<Finding> findings = checks.runToRunVariance(List.of(java1, java2, rust1, noisyRust));
        assertThat(findings)
                .anySatisfy(finding -> {
                    assertThat(finding.check()).isEqualTo("runToRunVariance");
                    assertThat(finding.message())
                            .startsWith("[rust / rust 0.1.0 / librdkafka 2.16.0] publishRateAvg varies");
                });

        RunChecks disabled = new RunChecks();
        disabled.disabled = List.of("runToRunVariance");
        assertThat(disabled.runToRunVariance(List.of(rust1, noisyRust))).isEmpty();
        assertThat(checks.runToRunVariance(List.of(rust1))).isEmpty();
    }

    private static TestResult resultWithStack(
            double publishRate,
            @org.jspecify.annotations.Nullable String runtime,
            @org.jspecify.annotations.Nullable String sdk,
            @org.jspecify.annotations.Nullable String client) {
        TestResult result = healthy();
        result.summary = summary(publishRate, 1_000_000, 0);
        result.metadata =
                new ResultMetadata(
                        "run",
                        "start",
                        "end",
                        "1.2.3",
                        "abc",
                        "25",
                        "",
                        1,
                        new Workload(),
                        Map.of(),
                        List.of(),
                        runtime,
                        client,
                        sdk);
        return result;
    }

    private static Finding only(List<Finding> findings) {
        assertThat(findings).hasSize(1);
        return findings.get(0);
    }

    private static ResultMetadata metadata(WorkerClock... clocks) {
        return new ResultMetadata(
                "run",
                "start",
                "end",
                "1.2.3",
                "abc",
                "25",
                "",
                2,
                new Workload(),
                Map.of(),
                List.of(clocks),
                null,
                null);
    }

    private static Workload workload() {
        Workload workload = new Workload();
        workload.producerRate = 1000;
        workload.testDurationMinutes = 15;
        workload.subscriptionsPerTopic = 1;
        return workload;
    }

    // One warm-up period with a large backlog, then a steady measured window
    private static TestResult healthy() {
        TestResult result = new TestResult();
        result.phase = new ArrayList<>(List.of(RunPhase.WARMUP));
        result.phase.addAll(Collections.nCopies(PERIODS - 1, RunPhase.MEASURE));
        result.backlog = new ArrayList<>(List.of(90_000L));
        result.backlog.addAll(Collections.nCopies(PERIODS - 1, 20L));
        result.publishDelayLatencyAvg = new ArrayList<>(Collections.nCopies(PERIODS, 150.0));
        result.summary = summary(1000, 1_000_000, 0);
        return result;
    }

    private static ResultSummary summary(double publishRate, long sent, long errors) {
        return new ResultSummary(publishRate, publishRate, 1, sent, errors, 20, 1000);
    }
}
