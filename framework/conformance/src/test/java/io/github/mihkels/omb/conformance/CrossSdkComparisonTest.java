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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.mihkels.omb.conformance.CrossSdkReport.LatencySummary;
import io.github.mihkels.omb.conformance.CrossSdkReport.MetricCheck;
import io.github.mihkels.omb.conformance.CrossSdkReport.ScenarioComparison;
import io.github.mihkels.omb.conformance.CrossSdkReport.ScenarioMetrics;
import io.github.mihkels.omb.conformance.CrossSdkReport.TolerancePolicy;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * Verifies the cross-SDK comparison suite ({@link CrossSdkComparison}): positive Java-vs-Java
 * parity across all 6 matrix scenarios, negative delay injection rejection, median aggregation, and
 * CLI flags ({@code --compare}, {@code --report-only}, {@code --output}).
 */
class CrossSdkComparisonTest {

    @Test
    void javaLoopbackVsJavaLoopbackPassesAllSixMatrixScenarios(@TempDir Path tempDir)
            throws IOException {
        Path bundle = ConformanceKitTest.resolveLoopbackBundle();
        Path jsonOut = tempDir.resolve("nested/report.json");

        int exit =
                ConformanceMain.execute(
                        "--compare",
                        "--baseline-bundle",
                        bundle.toString(),
                        "--candidate-bundle",
                        bundle.toString(),
                        "--repetitions",
                        "1",
                        "--output",
                        jsonOut.toString());

        assertThat(exit).isZero();
        assertThat(jsonOut).isRegularFile();
        JsonNode root = new ObjectMapper().readTree(Files.readString(jsonOut));
        assertThat(root.path("repetitions").asInt()).isEqualTo(1);
        assertThat(root.path("reportOnly").asBoolean()).isFalse();
        assertThat(root.path("scenarios")).hasSize(CrossSdkScenario.values().length);
        java.util.List<String> scenarioIds = new java.util.ArrayList<>();
        for (JsonNode node : root.path("scenarios")) {
            scenarioIds.add(node.path("scenario").asString());
        }
        assertThat(scenarioIds)
                .containsExactly(
                        java.util.Arrays.stream(CrossSdkScenario.values())
                                .map(CrossSdkScenario::id)
                                .toArray(String[]::new));
    }

    @Test
    void negativeArtificialDelayConfigFailsCrossSdkComparison(@TempDir Path tempDir)
            throws IOException {
        Path bundle = ConformanceKitTest.resolveLoopbackBundle();
        Path baselineConfig = tempDir.resolve("baseline.yaml");
        Path delayedConfig = tempDir.resolve("delayed.yaml");
        Files.writeString(
                baselineConfig,
                """
                driver: loopback
                driverClass: io.github.mihkels.omb.loopback.LoopbackBenchmarkDriver
                mode: sync
                delayMillis: 0
                """);
        Files.writeString(
                delayedConfig,
                """
                driver: loopback
                driverClass: io.github.mihkels.omb.loopback.LoopbackBenchmarkDriver
                mode: sync
                delayMillis: 20
                """);

        CrossSdkComparison.Options options =
                new CrossSdkComparison.Options(
                        1,
                        false,
                        baselineConfig,
                        delayedConfig,
                        TolerancePolicy.defaults(),
                        List.of(CrossSdkScenario.STEADY_LOOPBACK));
        CrossSdkReport report = new ConformanceKit().compare(bundle, bundle, options);

        assertThat(report.passed()).as(report::formatSummary).isFalse();
        assertThat(report.failedScenarios()).hasSize(1);
        ScenarioComparison steady = report.failedScenarios().getFirst();
        assertThat(steady.checks())
                .filteredOn(c -> !c.passed())
                .extracting(MetricCheck::metric)
                .contains(
                        "publishLatency.p50Us",
                        "publishLatency.p99Us",
                        "publishLatency.p999Us",
                        "endToEndLatency.p50Us");
        assertThat(report.formatSummary()).contains("FAIL");

        // CLI strict mode returns 1, while --report-only prints the table and exits 0
        assertThat(
                        ConformanceMain.execute(
                                "--compare",
                                "--baseline-bundle",
                                bundle.toString(),
                                "--candidate-bundle",
                                bundle.toString(),
                                "--repetitions",
                                "1",
                                "--scenarios",
                                "steady-loopback",
                                "--baseline-driver-config",
                                baselineConfig.toString(),
                                "--candidate-driver-config",
                                delayedConfig.toString()))
                .isEqualTo(1);
        assertThat(
                        ConformanceMain.execute(
                                "--compare",
                                "--baseline-bundle",
                                bundle.toString(),
                                "--candidate-bundle",
                                bundle.toString(),
                                "--repetitions",
                                "1",
                                "--report-only",
                                "--scenarios",
                                "steady-loopback",
                                "--baseline-driver-config",
                                baselineConfig.toString(),
                                "--candidate-driver-config",
                                delayedConfig.toString()))
                .isZero();
    }

    @Test
    void computesMediansAcrossOddAndEvenRepetitionsAndRejectsInvalidOptions() {
        ScenarioMetrics low = metrics(1900.0, 1900, 100, 200, 300);
        ScenarioMetrics mid = metrics(2000.0, 2000, 150, 250, 350);
        ScenarioMetrics high = metrics(2500.0, 2500, 900, 5000, 9000);

        ScenarioMetrics oddMedian = CrossSdkComparison.medianMetrics(List.of(high, low, mid));
        assertThat(oddMedian.achievedRate()).isEqualTo(2000.0);
        assertThat(oddMedian.messagesSent()).isEqualTo(2000L);
        assertThat(oddMedian.publishLatency().p50Micros()).isEqualTo(150L);

        ScenarioMetrics evenMedian = CrossSdkComparison.medianMetrics(List.of(low, high));
        assertThat(evenMedian.achievedRate()).isEqualTo(2200.0);
        assertThat(evenMedian.messagesSent()).isEqualTo(2200L);
        assertThat(evenMedian.publishLatency().p50Micros()).isEqualTo(500L);

        assertThatThrownBy(() -> CrossSdkComparison.medianMetrics(List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() ->
                        new CrossSdkComparison.Options(
                                0,
                                false,
                                null,
                                null,
                                TolerancePolicy.defaults(),
                                List.of(CrossSdkScenario.STEADY_LOOPBACK)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() ->
                        new CrossSdkComparison.Options(
                                1, false, null, null, TolerancePolicy.defaults(), List.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void cliRejectsInvalidCompareFlagCombinations(@TempDir Path tempDir) throws IOException {
        Path bundle = ConformanceKitTest.resolveLoopbackBundle();
        assertThat(ConformanceMain.execute("--compare")).isEqualTo(2);
        assertThat(ConformanceMain.execute("--compare", "--baseline-bundle", bundle.toString()))
                .isEqualTo(2);
        assertThat(
                        ConformanceMain.execute(
                                "--compare",
                                "--baseline-bundle",
                                bundle.toString(),
                                "--candidate-bundle",
                                bundle.toString(),
                                "--repetitions",
                                "0"))
                .isEqualTo(2);
        assertThat(
                        ConformanceMain.execute(
                                "--compare",
                                "--bundle",
                                bundle.toString(),
                                "--baseline-bundle",
                                bundle.toString(),
                                "--candidate-bundle",
                                bundle.toString()))
                .isEqualTo(2);
        assertThat(ConformanceMain.execute("--report-only", "--bundle", bundle.toString()))
                .isEqualTo(2);
        assertThat(
                        ConformanceMain.execute(
                                "--compare",
                                "--baseline-bundle",
                                bundle.toString(),
                                "--candidate-bundle",
                                bundle.toString(),
                                "--scenarios",
                                "unknown-scenario"))
                .isEqualTo(2);
        assertThat(
                        ConformanceMain.execute(
                                "--compare",
                                "--baseline-bundle",
                                bundle.toString(),
                                "--candidate-bundle",
                                bundle.toString(),
                                "--scenarios",
                                " , "))
                .isEqualTo(2);
        assertThat(
                        ConformanceMain.execute(
                                "--compare",
                                "--baseline-bundle",
                                bundle.toString(),
                                "--candidate-bundle",
                                bundle.toString(),
                                "--candidate-driver-config",
                                tempDir.resolve("missing.yaml").toString()))
                .isEqualTo(2);
    }

    private static ScenarioMetrics metrics(double rate, long sent, long p50, long p99, long p999) {
        LatencySummary summary = new LatencySummary(p50, p99, p999);
        return new ScenarioMetrics(
                rate, sent, sent, 0, sent, sent, 0, 0, true, summary, summary, summary);
    }
}
