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

import io.github.mihkels.omb.worker.commands.DriverInfo;
import io.github.mihkels.omb.worker.jackson.ObjectMappers;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.StringJoiner;
import org.jspecify.annotations.Nullable;

/**
 * Aggregated cross-SDK comparison report produced by {@link CrossSdkComparison}.
 *
 * @param repetitions number of repetitions executed per scenario
 * @param reportOnly whether tolerance violations leave exit status at {@code 0}
 * @param baselineBundle baseline driver bundle directory (Java reference)
 * @param candidateBundle candidate driver bundle directory
 * @param baselineInfo post-init {@code GET /info} metadata of the baseline bundle, if obtained
 * @param candidateInfo post-init {@code GET /info} metadata of the candidate bundle, if obtained
 * @param tolerances tolerance policy applied to median metrics
 * @param scenarios comparison outcomes per scenario
 */
public record CrossSdkReport(
        int repetitions,
        boolean reportOnly,
        Path baselineBundle,
        Path candidateBundle,
        @Nullable DriverInfo baselineInfo,
        @Nullable DriverInfo candidateInfo,
        TolerancePolicy tolerances,
        List<ScenarioComparison> scenarios) {

    public CrossSdkReport {
        scenarios = List.copyOf(scenarios);
    }

    /**
     * Tolerance policy governing cross-SDK comparisons.
     *
     * @param rateRelativeTolerance allowed relative deviation in achieved publish rate across SDKs
     * @param deliveryRelativeTolerance allowed relative deviation between sent*subs and received
     *     within a run
     * @param countRelativeTolerance allowed relative deviation in window counters across SDKs
     * @param countFloor absolute count floor absorbing short-window HTTP drain jitter
     * @param latencyRelativeTolerance allowed relative deviation above the floor for latency
     *     percentiles
     * @param p50FloorMicros absolute floor in microseconds for {@code p50} latency comparisons
     * @param p99FloorMicros absolute floor in microseconds for {@code p99} latency comparisons
     * @param p999FloorMicros absolute floor in microseconds for {@code p99.9} latency comparisons
     */
    @SuppressWarnings("checkstyle:ParameterNumber")
    public record TolerancePolicy(
            double rateRelativeTolerance,
            double deliveryRelativeTolerance,
            double countRelativeTolerance,
            long countFloor,
            double latencyRelativeTolerance,
            long p50FloorMicros,
            long p99FloorMicros,
            long p999FloorMicros) {

        /**
         * Returns the default cross-SDK loopback tolerance policy.
         *
         * @return default tolerances
         */
        public static TolerancePolicy defaults() {
            return new TolerancePolicy(0.02, 0.01, 0.03, 15L, 0.35, 2_000L, 8_000L, 12_000L);
        }

        double allowedLatencyDelta(long baselineMedianMicros, long floorMicros) {
            return Math.max((double) floorMicros, latencyRelativeTolerance * baselineMedianMicros);
        }

        double allowedCrossSdkCountDelta(long baselineMedianCount) {
            return Math.max((double) countFloor, countRelativeTolerance * baselineMedianCount);
        }
    }

    /**
     * Percentile summary in microseconds for one latency histogram.
     *
     * @param p50Micros 50th percentile latency in microseconds
     * @param p99Micros 99th percentile latency in microseconds
     * @param p999Micros 99.9th percentile latency in microseconds
     */
    public record LatencySummary(long p50Micros, long p99Micros, long p999Micros) {}

    /**
     * Counter, rate, and latency metrics captured for one repetition (or median across repetitions).
     *
     * @param achievedRate acknowledged messages per second over the measurement window
     * @param messagesSent messages sent during the measurement window
     * @param messagesReceived messages received during the measurement window
     * @param messageSendErrors total failed sends observed in the run
     * @param verifiedSent verified sends observed during the measurement window
     * @param delivered verified deliveries observed during the measurement window
     * @param duplicated duplicate deliveries observed in the run
     * @param outOfOrder out-of-order deliveries observed in the run
     * @param verifyDeliveryExact whether the full drained run satisfied exact delivery invariants
     * @param publishLatency publish acknowledgement latency summary
     * @param publishScheduleLatency schedule-corrected publish latency summary
     * @param endToEndLatency end-to-end delivery latency summary
     */
    @SuppressWarnings("checkstyle:ParameterNumber")
    public record ScenarioMetrics(
            double achievedRate,
            long messagesSent,
            long messagesReceived,
            long messageSendErrors,
            long verifiedSent,
            long delivered,
            long duplicated,
            long outOfOrder,
            boolean verifyDeliveryExact,
            LatencySummary publishLatency,
            LatencySummary publishScheduleLatency,
            LatencySummary endToEndLatency) {}

    /**
     * Result of evaluating a single metric or invariant inside a scenario.
     *
     * @param metric metric name
     * @param baselineValue baseline median value
     * @param candidateValue candidate median value
     * @param allowedBound human-readable tolerance bound
     * @param passed whether the metric passed
     * @param detail diagnostic detail when failed or concise confirmation
     */
    public record MetricCheck(
            String metric,
            double baselineValue,
            double candidateValue,
            String allowedBound,
            boolean passed,
            String detail) {}

    /**
     * Comparison outcome for one scenario in the cross-SDK workload matrix.
     *
     * @param scenario scenario executed
     * @param baselineRuns individual baseline repetition measurements
     * @param candidateRuns individual candidate repetition measurements
     * @param baselineMedian median baseline metrics across repetitions
     * @param candidateMedian median candidate metrics across repetitions
     * @param checks evaluated metric and invariant checks
     * @param error execution error message if the scenario aborted, otherwise {@code null}
     */
    public record ScenarioComparison(
            CrossSdkScenario scenario,
            List<ScenarioMetrics> baselineRuns,
            List<ScenarioMetrics> candidateRuns,
            @Nullable ScenarioMetrics baselineMedian,
            @Nullable ScenarioMetrics candidateMedian,
            List<MetricCheck> checks,
            @Nullable String error) {

        public ScenarioComparison {
            baselineRuns = List.copyOf(baselineRuns);
            candidateRuns = List.copyOf(candidateRuns);
            checks = List.copyOf(checks);
        }

        /**
         * Whether this scenario executed cleanly and passed all checks.
         *
         * @return {@code true} if no execution error occurred and every check passed
         */
        public boolean passed() {
            return error == null && !checks.isEmpty() && checks.stream().allMatch(MetricCheck::passed);
        }
    }

    /**
     * Whether every scenario passed all tolerance and invariant checks.
     *
     * @return {@code true} if at least one scenario ran and every scenario passed
     */
    public boolean passed() {
        return !scenarios.isEmpty() && scenarios.stream().allMatch(ScenarioComparison::passed);
    }

    /**
     * Returns scenarios that failed execution or tolerance checks.
     *
     * @return failing scenario comparisons
     */
    public List<ScenarioComparison> failedScenarios() {
        return scenarios.stream().filter(s -> !s.passed()).toList();
    }

    /**
     * Serializes this report as pretty-printed JSON.
     *
     * @return JSON representation
     */
    public String toJson() {
        return ObjectMappers.DEFAULT.mapper().writerWithDefaultPrettyPrinter().writeValueAsString(this);
    }

    /**
     * Writes this report as JSON to the given output path, creating parent directories if needed.
     *
     * @param outputPath destination JSON file path
     * @throws IOException if writing fails
     */
    public void writeJson(Path outputPath) throws IOException {
        Path parent = outputPath.toAbsolutePath().normalize().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        Files.writeString(outputPath, toJson() + System.lineSeparator());
    }

    /**
     * Formats a multi-line comparison table across all scenarios and metrics.
     *
     * @return formatted summary string
     */
    public String formatSummary() {
        StringJoiner out = new StringJoiner(System.lineSeparator());
        long passedCount = scenarios.stream().filter(ScenarioComparison::passed).count();
        out.add(
                String.format(
                        Locale.ROOT,
                        "Cross-SDK comparison report [repetitions=%d, reportOnly=%s] passed=%d/%d",
                        repetitions,
                        reportOnly,
                        passedCount,
                        scenarios.size()));
        out.add("  baseline : " + formatDriver(baselineBundle, baselineInfo));
        out.add("  candidate: " + formatDriver(candidateBundle, candidateInfo));
        for (ScenarioComparison sc : scenarios) {
            String status = sc.passed() ? "PASS" : "FAIL";
            out.add("[" + status + "] " + sc.scenario().id() + " (" + sc.scenario().description() + ")");
            if (sc.error() != null) {
                out.add("  ERROR: " + sc.error());
                continue;
            }
            out.add(
                    String.format(
                            Locale.ROOT,
                            "  %-32s %12s %12s %20s %s",
                            "Metric",
                            "Baseline",
                            "Candidate",
                            "Bound",
                            "Status"));
            for (MetricCheck check : sc.checks()) {
                out.add(
                        String.format(
                                Locale.ROOT,
                                "  %-32s %12.1f %12.1f %20s %s%s",
                                check.metric(),
                                check.baselineValue(),
                                check.candidateValue(),
                                check.allowedBound(),
                                check.passed() ? "PASS" : "FAIL",
                                check.passed() ? "" : " (" + check.detail() + ")"));
            }
        }
        return out.toString();
    }

    private static String formatDriver(Path bundle, @Nullable DriverInfo info) {
        if (info == null) {
            return bundle.toString();
        }
        return bundle
                + " (sdk="
                + info.sdk().language()
                + "/"
                + info.sdk().version()
                + ", runtime="
                + info.runtime()
                + ", client="
                + info.client()
                + ")";
    }
}
