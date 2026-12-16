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
package io.github.mihkels.omb.conformance;

import io.github.mihkels.omb.conformance.CrossSdkReport.LatencySummary;
import io.github.mihkels.omb.conformance.CrossSdkReport.MetricCheck;
import io.github.mihkels.omb.conformance.CrossSdkReport.ScenarioComparison;
import io.github.mihkels.omb.conformance.CrossSdkReport.ScenarioMetrics;
import io.github.mihkels.omb.conformance.CrossSdkReport.TolerancePolicy;
import io.github.mihkels.omb.conformance.CrossSdkScenario.PhaseSpec;
import io.github.mihkels.omb.conformance.CrossSdkScenario.TopologySpec;
import io.github.mihkels.omb.plugin.PluginBundle;
import io.github.mihkels.omb.utils.payload.PayloadTemplates;
import io.github.mihkels.omb.worker.commands.ConsumerAssignment;
import io.github.mihkels.omb.worker.commands.CountersStats;
import io.github.mihkels.omb.worker.commands.CumulativeLatencies;
import io.github.mihkels.omb.worker.commands.DriverInfo;
import io.github.mihkels.omb.worker.commands.ProducerWorkAssignment;
import io.github.mihkels.omb.worker.commands.RunPhase;
import io.github.mihkels.omb.worker.commands.TopicSubscription;
import io.github.mihkels.omb.worker.commands.TopicsInfo;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.ToDoubleFunction;
import java.util.function.ToLongFunction;
import org.HdrHistogram.Histogram;
import org.jspecify.annotations.Nullable;

/**
 * Compares a candidate {@code descriptorVersion: 2} driver bundle against a Java reference loopback
 * bundle across the 6-scenario cross-SDK matrix using median metrics across repetitions.
 */
public final class CrossSdkComparison {
    public static final int DEFAULT_REPETITIONS = 3;
    private static final Duration STARTUP_TIMEOUT = Duration.ofSeconds(30);
    private static final Duration SETTLE_TIMEOUT = Duration.ofSeconds(10);

    private final ProtocolResponseValidator validator;

    /** Creates a comparison runner using the bundled {@code driver-protocol.yaml} OpenAPI spec. */
    public CrossSdkComparison() {
        this(ProtocolResponseValidator.bundled());
    }

    /**
     * Creates a comparison runner with an explicit OpenAPI response validator.
     *
     * @param validator response validator
     */
    public CrossSdkComparison(ProtocolResponseValidator validator) {
        this.validator = validator;
    }

    /**
     * Execution options for {@link CrossSdkComparison}.
     *
     * @param repetitions number of runs per scenario (median taken across runs)
     * @param reportOnly when {@code true}, reports violations without failing the CLI exit code
     * @param baselineDriverConfig optional driver YAML path overriding the baseline bundle config
     * @param candidateDriverConfig optional driver YAML path overriding the candidate bundle config
     * @param tolerances tolerance policy for rate, counters, and latency percentiles
     * @param scenarios scenarios to execute in order
     */
    public record Options(
            int repetitions,
            boolean reportOnly,
            @Nullable Path baselineDriverConfig,
            @Nullable Path candidateDriverConfig,
            TolerancePolicy tolerances,
            List<CrossSdkScenario> scenarios) {

        public Options {
            if (repetitions < 1) {
                throw new IllegalArgumentException("repetitions must be >= 1, got " + repetitions);
            }
            if (scenarios.isEmpty()) {
                throw new IllegalArgumentException("scenarios must not be empty");
            }
            scenarios = List.copyOf(scenarios);
        }

        /**
         * Returns default options: 3 repetitions, strict mode, default tolerances, all 6 scenarios.
         *
         * @return default comparison options
         */
        public static Options defaults() {
            return new Options(
                    DEFAULT_REPETITIONS,
                    false,
                    null,
                    null,
                    TolerancePolicy.defaults(),
                    List.of(CrossSdkScenario.values()));
        }
    }

    /**
     * Runs the cross-SDK comparison matrix between a baseline bundle and a candidate bundle.
     *
     * @param baselineBundleDir baseline driver bundle directory (Java reference)
     * @param candidateBundleDir candidate driver bundle directory
     * @param options comparison options
     * @return comparison report containing per-repetition data, medians, and check outcomes
     */
    public CrossSdkReport compare(Path baselineBundleDir, Path candidateBundleDir, Options options) {
        PluginBundle baselineBundle = PluginBundle.load(baselineBundleDir);
        PluginBundle candidateBundle = PluginBundle.load(candidateBundleDir);
        String baselineYaml = resolveDriverYaml(baselineBundle, options.baselineDriverConfig());
        String candidateYaml = resolveDriverYaml(candidateBundle, options.candidateDriverConfig());

        AtomicReference<@Nullable DriverInfo> baselineInfo = new AtomicReference<>();
        AtomicReference<@Nullable DriverInfo> candidateInfo = new AtomicReference<>();
        List<ScenarioComparison> results = new ArrayList<>(options.scenarios().size());

        for (CrossSdkScenario scenario : options.scenarios()) {
            results.add(
                    runScenario(
                            scenario,
                            baselineBundle,
                            baselineYaml,
                            baselineInfo,
                            candidateBundle,
                            candidateYaml,
                            candidateInfo,
                            options));
        }

        return new CrossSdkReport(
                options.repetitions(),
                options.reportOnly(),
                baselineBundle.directory(),
                candidateBundle.directory(),
                baselineInfo.get(),
                candidateInfo.get(),
                options.tolerances(),
                results);
    }

    @SuppressWarnings("checkstyle:ParameterNumber")
    private ScenarioComparison runScenario(
            CrossSdkScenario scenario,
            PluginBundle baselineBundle,
            String baselineYaml,
            AtomicReference<@Nullable DriverInfo> baselineInfo,
            PluginBundle candidateBundle,
            String candidateYaml,
            AtomicReference<@Nullable DriverInfo> candidateInfo,
            Options options) {
        List<ScenarioMetrics> baselineRuns = new ArrayList<>(options.repetitions());
        List<ScenarioMetrics> candidateRuns = new ArrayList<>(options.repetitions());
        try {
            // Alternate baseline and candidate repetitions to avoid systematic drift across runs
            for (int rep = 0; rep < options.repetitions(); rep++) {
                baselineRuns.add(runOnce(baselineBundle, baselineYaml, scenario, baselineInfo));
                candidateRuns.add(runOnce(candidateBundle, candidateYaml, scenario, candidateInfo));
            }
            ScenarioMetrics baselineMedian = medianMetrics(baselineRuns);
            ScenarioMetrics candidateMedian = medianMetrics(candidateRuns);
            List<MetricCheck> checks =
                    evaluateChecks(scenario, baselineMedian, candidateMedian, options.tolerances());
            return new ScenarioComparison(
                    scenario, baselineRuns, candidateRuns, baselineMedian, candidateMedian, checks, null);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new ScenarioComparison(
                    scenario, baselineRuns, candidateRuns, null, null, List.of(), describe(e));
        } catch (IOException | RuntimeException e) {
            return new ScenarioComparison(
                    scenario, baselineRuns, candidateRuns, null, null, List.of(), describe(e));
        }
    }

    private ScenarioMetrics runOnce(
            PluginBundle bundle,
            String driverYaml,
            CrossSdkScenario scenario,
            AtomicReference<@Nullable DriverInfo> infoCapture)
            throws IOException, InterruptedException {
        try (DriverChildProcess child = DriverChildProcess.start(bundle, List.of(), STARTUP_TIMEOUT);
                ConformanceDriverClient client =
                        new ConformanceDriverClient(
                                "http://127.0.0.1:" + child.port(), child.token(), validator)) {
            double totalElapsedSeconds = 0.0;
            long windowSent = 0L;
            long windowReceived = 0L;
            long windowVerifiedSent = 0L;
            long windowDelivered = 0L;
            long totalSendErrors = 0L;
            long totalDuplicated = 0L;
            long totalOutOfOrder = 0L;
            boolean verifyDeliveryExact = true;
            List<CumulativeLatencies> latenciesList = new ArrayList<>(scenario.phases().size());

            List<PhaseSpec> phases = scenario.phases();
            for (int i = 0; i < phases.size(); i++) {
                PhaseSpec phase = phases.get(i);
                if (i > 0) {
                    client.stopAll();
                }
                client.initializeDriver(driverYaml);
                if (infoCapture.get() == null) {
                    infoCapture.compareAndSet(null, client.info());
                }
                PhaseMeasurement measurement = runPhase(child, client, phase);
                totalElapsedSeconds += measurement.elapsedSeconds();
                windowSent += measurement.window().messagesSent();
                windowReceived += measurement.window().messagesReceived();
                windowVerifiedSent += measurement.window().verifiedSent();
                windowDelivered += measurement.window().delivered();
                totalSendErrors += measurement.endTotals().messageSendErrors();
                totalDuplicated += measurement.endTotals().duplicated();
                totalOutOfOrder += measurement.endTotals().outOfOrder();
                verifyDeliveryExact = verifyDeliveryExact && measurement.verifyDeliveryExact();
                latenciesList.add(measurement.latencies());
            }
            client.stopAll();

            CumulativeLatencies aggregated = CumulativeLatencies.aggregate(latenciesList);
            double achievedRate = windowSent / Math.max(1e-9, totalElapsedSeconds);
            return new ScenarioMetrics(
                    achievedRate,
                    windowSent,
                    windowReceived,
                    totalSendErrors,
                    windowVerifiedSent,
                    windowDelivered,
                    totalDuplicated,
                    totalOutOfOrder,
                    verifyDeliveryExact,
                    summarize(aggregated.publishLatency),
                    summarize(aggregated.publishScheduleLatency),
                    summarize(aggregated.endToEndLatency));
        }
    }

    private record PhaseMeasurement(
            double elapsedSeconds,
            CountersStats window,
            CountersStats endTotals,
            boolean verifyDeliveryExact,
            CumulativeLatencies latencies) {}

    private PhaseMeasurement runPhase(
            DriverChildProcess child, ConformanceDriverClient client, PhaseSpec phase)
            throws IOException, InterruptedException {
        TopologySpec topology = phase.topology();
        List<String> topics =
                client.createTopics(new TopicsInfo(topology.topics(), topology.partitionsPerTopic()));
        if (topics.size() != topology.topics()) {
            throw new IllegalStateException(
                    "Expected " + topology.topics() + " topics, got " + topics.size());
        }

        ConsumerAssignment consumers = new ConsumerAssignment();
        consumers.verifyDelivery = topology.verifyDelivery();
        consumers.sharedSubscriptions = topology.consumersPerSubscription() > 1;
        List<String> producers = new ArrayList<>(topology.topics() * topology.producersPerTopic());
        for (String topic : topics) {
            for (int s = 0; s < topology.subscriptionsPerTopic(); s++) {
                String subscription = "cross-sdk-" + s + "-" + UUID.randomUUID();
                for (int c = 0; c < topology.consumersPerSubscription(); c++) {
                    consumers.topicsSubscriptions.add(new TopicSubscription(topic, subscription));
                }
            }
            for (int p = 0; p < topology.producersPerTopic(); p++) {
                producers.add(topic);
            }
        }
        client.createConsumers(consumers);
        client.createProducers(producers);
        client.probeProducers();
        awaitCounters(
                client,
                s -> s.messagesReceived() >= (long) producers.size() * topology.subscriptionsPerTopic(),
                "readiness probe deliveries");

        client.startLoad(
                new ProducerWorkAssignment(
                        PayloadTemplates.of(List.of(new byte[topology.payloadSize()]), null),
                        phase.initialRate(),
                        phase.keyDistributorType(),
                        phase.keyDistribution(),
                        topology.verifyDelivery(),
                        phase.headers(),
                        false));

        if (!phase.warmup().isZero() && !phase.warmup().isNegative()) {
            sleepDuration(phase.warmup());
        }
        client.resetStats();
        CountersStats start = client.countersStats();
        long startedNs = System.nanoTime();

        if (!phase.beforeAction().isZero() && !phase.beforeAction().isNegative()) {
            sleepDuration(phase.beforeAction());
        }
        if (!phase.stallDuration().isZero() && !phase.stallDuration().isNegative()) {
            long[] pids = child.processTreePids();
            try {
                DriverChildProcess.signal("STOP", pids);
                sleepDuration(phase.stallDuration());
            } finally {
                DriverChildProcess.signal("CONT", pids);
            }
        }
        if (phase.adjustedRate() > 0.0) {
            client.adjustPublishRate(phase.adjustedRate());
        }
        if (!phase.afterAction().isZero() && !phase.afterAction().isNegative()) {
            sleepDuration(phase.afterAction());
        }

        client.setPhase(RunPhase.DELIVERY_DRAIN);
        double elapsedSeconds = (System.nanoTime() - startedNs) / 1e9;
        CountersStats end =
                awaitDrain(client, topology.subscriptionsPerTopic(), topology.verifyDelivery());
        CumulativeLatencies latencies = client.cumulativeLatencies();
        boolean verifyExact = true;
        if (topology.verifyDelivery()) {
            long expectedVerified = end.messagesSent() - producers.size();
            verifyExact =
                    end.verifiedSent() > 0
                            && end.verifiedSent() == expectedVerified
                            && end.delivered() == end.verifiedSent() * topology.subscriptionsPerTopic()
                            && end.duplicated() == 0
                            && end.outOfOrder() == 0;
        }
        return new PhaseMeasurement(elapsedSeconds, end.minus(start), end, verifyExact, latencies);
    }

    static List<MetricCheck> evaluateChecks(
            CrossSdkScenario scenario,
            ScenarioMetrics baseline,
            ScenarioMetrics candidate,
            TolerancePolicy tolerances) {
        List<MetricCheck> checks = new ArrayList<>();
        checks.add(
                exactZeroCheck(
                        "baseline.messageSendErrors",
                        baseline.messageSendErrors(),
                        "baseline encountered send errors"));
        checks.add(
                exactZeroCheck(
                        "candidate.messageSendErrors",
                        candidate.messageSendErrors(),
                        "candidate encountered send errors"));

        long subs = scenario.subscriptionsPerTopic();
        checks.add(
                deliveryCompletenessCheck(
                        "baseline.deliveryRatio",
                        baseline.messagesSent() * subs,
                        baseline.messagesReceived(),
                        tolerances.deliveryRelativeTolerance()));
        checks.add(
                deliveryCompletenessCheck(
                        "candidate.deliveryRatio",
                        candidate.messagesSent() * subs,
                        candidate.messagesReceived(),
                        tolerances.deliveryRelativeTolerance()));

        if (scenario.verifyDelivery()) {
            checks.add(
                    new MetricCheck(
                            "baseline.verifyDelivery",
                            (double) baseline.verifiedSent() * subs,
                            (double) baseline.delivered(),
                            "exact (dup=0, ooo=0)",
                            baseline.verifyDeliveryExact(),
                            baseline.verifyDeliveryExact()
                                    ? "ok"
                                    : String.format(
                                            Locale.ROOT,
                                            "verifiedSent=%d delivered=%d dup=%d ooo=%d",
                                            baseline.verifiedSent(),
                                            baseline.delivered(),
                                            baseline.duplicated(),
                                            baseline.outOfOrder())));
            checks.add(
                    new MetricCheck(
                            "candidate.verifyDelivery",
                            (double) candidate.verifiedSent() * subs,
                            (double) candidate.delivered(),
                            "exact (dup=0, ooo=0)",
                            candidate.verifyDeliveryExact(),
                            candidate.verifyDeliveryExact()
                                    ? "ok"
                                    : String.format(
                                            Locale.ROOT,
                                            "verifiedSent=%d delivered=%d dup=%d ooo=%d",
                                            candidate.verifiedSent(),
                                            candidate.delivered(),
                                            candidate.duplicated(),
                                            candidate.outOfOrder())));
        }

        checks.add(
                relativeRateCheck(
                        "achievedRate",
                        baseline.achievedRate(),
                        candidate.achievedRate(),
                        tolerances.rateRelativeTolerance()));
        checks.add(
                crossSdkCountCheck(
                        "messagesSent", baseline.messagesSent(), candidate.messagesSent(), tolerances));
        checks.add(
                crossSdkCountCheck(
                        "messagesReceived",
                        baseline.messagesReceived(),
                        candidate.messagesReceived(),
                        tolerances));
        if (scenario.verifyDelivery()) {
            checks.add(
                    crossSdkCountCheck(
                            "verifiedSent", baseline.verifiedSent(), candidate.verifiedSent(), tolerances));
            checks.add(
                    crossSdkCountCheck("delivered", baseline.delivered(), candidate.delivered(), tolerances));
        }

        addLatencyChecks(
                checks,
                "publishLatency",
                baseline.publishLatency(),
                candidate.publishLatency(),
                tolerances);
        addLatencyChecks(
                checks,
                "publishScheduleLatency",
                baseline.publishScheduleLatency(),
                candidate.publishScheduleLatency(),
                tolerances);
        addLatencyChecks(
                checks,
                "endToEndLatency",
                baseline.endToEndLatency(),
                candidate.endToEndLatency(),
                tolerances);
        return checks;
    }

    private static void addLatencyChecks(
            List<MetricCheck> checks,
            String name,
            LatencySummary baseline,
            LatencySummary candidate,
            TolerancePolicy tolerances) {
        checks.add(
                latencyCheck(
                        name + ".p50Us",
                        baseline.p50Micros(),
                        candidate.p50Micros(),
                        tolerances.p50FloorMicros(),
                        tolerances));
        checks.add(
                latencyCheck(
                        name + ".p99Us",
                        baseline.p99Micros(),
                        candidate.p99Micros(),
                        tolerances.p99FloorMicros(),
                        tolerances));
        checks.add(
                latencyCheck(
                        name + ".p999Us",
                        baseline.p999Micros(),
                        candidate.p999Micros(),
                        tolerances.p999FloorMicros(),
                        tolerances));
    }

    private static MetricCheck exactZeroCheck(String metric, long value, String failureDetail) {
        boolean ok = value == 0;
        return new MetricCheck(
                metric, 0.0, (double) value, "== 0", ok, ok ? "ok" : failureDetail + ": " + value);
    }

    private static MetricCheck deliveryCompletenessCheck(
            String metric, long expectedReceived, long actualReceived, double relTolerance) {
        double allowed = Math.max(1.0, relTolerance * expectedReceived);
        double diff = Math.abs((double) actualReceived - expectedReceived);
        boolean ok = expectedReceived > 0 && diff <= allowed;
        String bound = String.format(Locale.ROOT, "+/-%.1f%% (%.1f)", relTolerance * 100.0, allowed);
        String detail =
                ok ? "ok" : String.format(Locale.ROOT, "diff=%.1f exceeds allowed=%.1f", diff, allowed);
        return new MetricCheck(
                metric, (double) expectedReceived, (double) actualReceived, bound, ok, detail);
    }

    private static MetricCheck relativeRateCheck(
            String metric, double baseline, double candidate, double relTolerance) {
        double allowed = Math.max(1.0, relTolerance * Math.abs(baseline));
        double diff = Math.abs(candidate - baseline);
        boolean ok = baseline > 0 && diff <= allowed;
        String bound = String.format(Locale.ROOT, "+/-%.1f%% (%.1f)", relTolerance * 100.0, allowed);
        String detail =
                ok ? "ok" : String.format(Locale.ROOT, "diff=%.2f exceeds allowed=%.2f", diff, allowed);
        return new MetricCheck(metric, baseline, candidate, bound, ok, detail);
    }

    private static MetricCheck crossSdkCountCheck(
            String metric, long baseline, long candidate, TolerancePolicy tolerances) {
        double allowed = tolerances.allowedCrossSdkCountDelta(baseline);
        double diff = Math.abs((double) candidate - baseline);
        boolean ok = baseline > 0 && diff <= allowed;
        String bound =
                String.format(
                        Locale.ROOT, "+/-%.1f%% (%.0f)", tolerances.countRelativeTolerance() * 100.0, allowed);
        String detail =
                ok ? "ok" : String.format(Locale.ROOT, "diff=%.1f exceeds allowed=%.1f", diff, allowed);
        return new MetricCheck(metric, (double) baseline, (double) candidate, bound, ok, detail);
    }

    private static MetricCheck latencyCheck(
            String metric,
            long baselineMicros,
            long candidateMicros,
            long floorMicros,
            TolerancePolicy tolerances) {
        double allowed = tolerances.allowedLatencyDelta(baselineMicros, floorMicros);
        double diff = Math.abs((double) candidateMicros - baselineMicros);
        boolean ok = diff <= allowed;
        String bound = String.format(Locale.ROOT, "+/-%.0fus", allowed);
        String detail =
                ok ? "ok" : String.format(Locale.ROOT, "diff=%.0fus exceeds allowed=%.0fus", diff, allowed);
        return new MetricCheck(
                metric, (double) baselineMicros, (double) candidateMicros, bound, ok, detail);
    }

    static ScenarioMetrics medianMetrics(List<ScenarioMetrics> runs) {
        if (runs.isEmpty()) {
            throw new IllegalArgumentException("runs must not be empty");
        }
        return new ScenarioMetrics(
                medianDouble(runs, ScenarioMetrics::achievedRate),
                medianLong(runs, ScenarioMetrics::messagesSent),
                medianLong(runs, ScenarioMetrics::messagesReceived),
                medianLong(runs, ScenarioMetrics::messageSendErrors),
                medianLong(runs, ScenarioMetrics::verifiedSent),
                medianLong(runs, ScenarioMetrics::delivered),
                medianLong(runs, ScenarioMetrics::duplicated),
                medianLong(runs, ScenarioMetrics::outOfOrder),
                runs.stream().allMatch(ScenarioMetrics::verifyDeliveryExact),
                medianLatency(runs, ScenarioMetrics::publishLatency),
                medianLatency(runs, ScenarioMetrics::publishScheduleLatency),
                medianLatency(runs, ScenarioMetrics::endToEndLatency));
    }

    private static LatencySummary medianLatency(
            List<ScenarioMetrics> runs, Function<ScenarioMetrics, LatencySummary> fn) {
        return new LatencySummary(
                medianLong(runs, m -> fn.apply(m).p50Micros()),
                medianLong(runs, m -> fn.apply(m).p99Micros()),
                medianLong(runs, m -> fn.apply(m).p999Micros()));
    }

    private static double medianDouble(
            List<ScenarioMetrics> runs, ToDoubleFunction<ScenarioMetrics> extractor) {
        double[] values = runs.stream().mapToDouble(extractor).sorted().toArray();
        int mid = values.length / 2;
        if (values.length % 2 == 1) {
            return values[mid];
        }
        return (values[mid - 1] + values[mid]) / 2.0;
    }

    private static long medianLong(
            List<ScenarioMetrics> runs, ToLongFunction<ScenarioMetrics> extractor) {
        long[] values = runs.stream().mapToLong(extractor).sorted().toArray();
        int mid = values.length / 2;
        if (values.length % 2 == 1) {
            return values[mid];
        }
        return Math.round((values[mid - 1] + (double) values[mid]) / 2.0);
    }

    private static LatencySummary summarize(Histogram histogram) {
        if (histogram.getTotalCount() == 0) {
            return new LatencySummary(0L, 0L, 0L);
        }
        return new LatencySummary(
                histogram.getValueAtPercentile(50.0),
                histogram.getValueAtPercentile(99.0),
                histogram.getValueAtPercentile(99.9));
    }

    private static String resolveDriverYaml(PluginBundle bundle, @Nullable Path configPath) {
        if (configPath == null) {
            return ConformanceKit.loopbackYaml(bundle, "mode: sync\n");
        }
        try {
            return Files.readString(configPath);
        } catch (IOException e) {
            throw new IllegalArgumentException(
                    "Cannot read driver configuration file " + configPath + ": " + describe(e), e);
        }
    }

    @SuppressWarnings("java:S2925")
    private static CountersStats awaitDrain(
            ConformanceDriverClient client, int subscriptions, boolean verifyDelivery)
            throws IOException, InterruptedException {
        long deadline = System.nanoTime() + SETTLE_TIMEOUT.toNanos();
        CountersStats previous = null;
        while (System.nanoTime() < deadline) {
            CountersStats current = client.countersStats();
            boolean settled =
                    verifyDelivery
                            ? current.delivered() >= current.verifiedSent() * subscriptions
                                    && current.messagesReceived() >= current.messagesSent() * subscriptions
                            : current.messagesReceived() >= current.messagesSent() * subscriptions;
            if (settled && current.equals(previous)) {
                return current;
            }
            previous = current;
            TimeUnit.MILLISECONDS.sleep(50);
        }
        throw new IllegalStateException(
                "Timed out waiting for delivery drain quiescence; last counters="
                        + Arrays.toString(new Object[] {previous}));
    }

    @SuppressWarnings("java:S2925")
    private static void awaitCounters(
            ConformanceDriverClient client, Predicate<CountersStats> condition, String description)
            throws IOException, InterruptedException {
        long deadline = System.nanoTime() + SETTLE_TIMEOUT.toNanos();
        while (!condition.test(client.countersStats())) {
            if (System.nanoTime() >= deadline) {
                throw new IllegalStateException("Timed out waiting for " + description);
            }
            TimeUnit.MILLISECONDS.sleep(20);
        }
    }

    @SuppressWarnings("java:S2925")
    private static void sleepDuration(Duration duration) throws InterruptedException {
        long millis = duration.toMillis();
        if (millis > 0) {
            Thread.sleep(millis);
        }
    }

    private static String describe(Throwable error) {
        String message = error.getMessage();
        return message == null || message.isBlank() ? error.toString() : message;
    }
}
