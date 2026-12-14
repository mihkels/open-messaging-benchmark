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
package io.github.mihkels.omb.tool.report;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.mihkels.omb.ClientStack;
import io.github.mihkels.omb.ResultMetadata;
import io.github.mihkels.omb.Workload;
import io.github.mihkels.omb.tool.report.RunContext.SettingDifference;
import io.github.mihkels.omb.utils.distributor.KeyDistribution;
import io.github.mihkels.omb.utils.distributor.KeyDistributorType;
import io.github.mihkels.omb.utils.payload.MessageHeaders;
import io.github.mihkels.omb.utils.payload.PayloadGenerator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;

class RunContextTest {

    @Test
    void comparesEffectiveZipfianSettings() {
        Run baseline = Fixtures.run("baseline-1.json");
        Run candidate = Fixtures.run("baseline-1.json");
        baseline.result().metadata.workload().keyDistributor = KeyDistributorType.ZIPFIAN;
        candidate.result().metadata.workload().keyDistributor = KeyDistributorType.ZIPFIAN;
        candidate.result().metadata.workload().keyDistribution = KeyDistribution.DEFAULT;
        assertThat(RunContext.workloadMismatches(List.of(baseline, candidate))).isEmpty();
        candidate.result().metadata.workload().keyDistribution = new KeyDistribution(2, 1.0);
        assertThat(RunContext.workloadMismatches(List.of(baseline, candidate)))
                .anyMatch(mismatch -> mismatch.contains("keyDistribution differs"));
    }

    @Test
    void runsOfTheSameWorkloadMatch() {
        List<Run> runs =
                RunContext.all(Fixtures.runs("baseline"), Fixtures.runs("candidate-regression"));
        assertThat(runs).hasSize(6);
        assertThat(RunContext.workloadMismatches(runs)).isEmpty();
        assertThat(RunContext.workloadName(runs)).isEqualTo("kafka-1-topic");
    }

    @Test
    void reportsEachMismatchedWorkloadSettingWithItsFiles() {
        List<Run> runs =
                List.of(
                        Fixtures.run("baseline-1.json"),
                        Fixtures.run("baseline-2.json"),
                        Fixtures.run("mismatched-workload.json"));
        assertThat(RunContext.workloadMismatches(runs))
                .containsExactly(
                        "Workload producerRate differs: 10000 (baseline-1.json, baseline-2.json)"
                                + " vs 20000 (mismatched-workload.json)",
                        "Workload messageSize differs: 1024 (baseline-1.json, baseline-2.json)"
                                + " vs 2048 (mismatched-workload.json)");
    }

    @Test
    void reportsMismatchedStagesAndBacklog() {
        Run baseline = Fixtures.run("baseline-1.json");
        Run candidate = Fixtures.run("baseline-2.json");
        baseline.result().metadata.workload().stages = List.of(new Workload.Stage(5, 50_000));
        candidate.result().metadata.workload().stages = List.of(new Workload.Stage(5, 100_000));
        candidate.result().metadata.workload().consumerBacklogSizeGB = 1;
        assertThat(RunContext.workloadMismatches(List.of(baseline, candidate)))
                .anyMatch(mismatch -> mismatch.startsWith("Workload stages differs"))
                .anyMatch(mismatch -> mismatch.startsWith("Workload consumerBacklogSizeGB differs"));
    }

    @Test
    void reportsMismatchedPauseHeadersPayloadsAndVerificationSettings() {
        Run baseline = Fixtures.run("baseline-1.json");
        Run candidate = Fixtures.run("baseline-2.json");
        Workload candidateWorkload = candidate.result().metadata.workload();
        candidateWorkload.consumerPause = new Workload.ConsumerPause(5, 2);
        candidateWorkload.headers = new MessageHeaders(2, 32);
        candidateWorkload.payloadGenerator =
                new PayloadGenerator(PayloadGenerator.Type.COMPRESSIBLE, 0.5, 16);
        candidateWorkload.useRandomizedPayloads = true;
        candidateWorkload.verifyDelivery = true;
        candidateWorkload.partitionTelemetry = true;

        assertThat(RunContext.workloadMismatches(List.of(baseline, candidate)))
                .containsExactly(
                        "Workload consumerPause differs: none (baseline-1.json)"
                                + " vs ConsumerPause[afterMinutes=5, durationMinutes=2] (baseline-2.json)",
                        "Workload headers differs: none (baseline-1.json)"
                                + " vs MessageHeaders[count=2, valueSize=32] (baseline-2.json)",
                        "Workload payloadGenerator differs: none (baseline-1.json)"
                                + " vs PayloadGenerator[type=COMPRESSIBLE, targetCompressionRatio=0.5,"
                                + " poolSize=16] (baseline-2.json)",
                        "Workload useRandomizedPayloads differs: false (baseline-1.json)"
                                + " vs true (baseline-2.json)",
                        "Workload verifyDelivery differs: false (baseline-1.json)"
                                + " vs true (baseline-2.json)",
                        "Workload partitionTelemetry differs: false (baseline-1.json)"
                                + " vs true (baseline-2.json)");
    }

    @Test
    void comparesRandomBytesRatioOnlyWhenRandomizedPayloadsAreEnabled() {
        Run baseline = Fixtures.run("baseline-1.json");
        Run candidate = Fixtures.run("baseline-2.json");
        candidate.result().metadata.workload().randomBytesRatio = 0.5;
        assertThat(RunContext.workloadMismatches(List.of(baseline, candidate))).isEmpty();

        baseline.result().metadata.workload().useRandomizedPayloads = true;
        baseline.result().metadata.workload().randomBytesRatio = 0.25;
        candidate.result().metadata.workload().useRandomizedPayloads = true;
        assertThat(RunContext.workloadMismatches(List.of(baseline, candidate)))
                .containsExactly(
                        "Workload randomBytesRatio differs: 0.25 (baseline-1.json) vs 0.5 (baseline-2.json)");
    }

    @Test
    void defaultsNewIdentitySettingsForOlderVersion2Results() {
        Run older = Fixtures.run("baseline-1.json");
        assertThat(RunContext.workloadIdentity(older))
                .containsEntry("consumerPause", "none")
                .containsEntry("headers", "none")
                .containsEntry("payloadGenerator", "none")
                .containsEntry("useRandomizedPayloads", "false")
                .containsEntry("verifyDelivery", "false")
                .containsEntry("partitionTelemetry", "false")
                .doesNotContainKey("randomBytesRatio");
    }

    @Test
    void reportsMismatchedTopology() {
        Run candidate = Fixtures.run("baseline-2.json");
        candidate.result().metadata.workload().topics = 10;
        assertThat(RunContext.workloadMismatches(List.of(Fixtures.run("baseline-1.json"), candidate)))
                .containsExactly("Workload topics differs: 1 (baseline-1.json) vs 10 (baseline-2.json)");
    }

    @Test
    void comparesSizeDistributionsRegardlessOfKeyOrder() {
        Run baseline = Fixtures.run("baseline-1.json");
        baseline.result().metadata.workload().messageSizeDistribution =
                new LinkedHashMap<>(Map.of("1024", 1));
        baseline.result().metadata.workload().messageSizeDistribution.put("512", 3);
        Run candidate = Fixtures.run("baseline-2.json");
        candidate.result().metadata.workload().messageSizeDistribution =
                new LinkedHashMap<>(Map.of("512", 3));
        candidate.result().metadata.workload().messageSizeDistribution.put("1024", 1);

        assertThat(RunContext.workloadIdentity(baseline))
                .containsEntry("messageSizeDistribution", "{1024=1, 512=3}");
        assertThat(RunContext.workloadMismatches(List.of(baseline, candidate))).isEmpty();
    }

    @Test
    void comparesTheStoredSettingsOfVersion1Files() {
        Run legacy = Fixtures.run("legacy-v1.json");
        assertThat(RunContext.workloadIdentity(legacy))
                .containsExactly(
                        Map.entry("name", "kafka-1-topic"),
                        Map.entry("messageSize", "1024"),
                        Map.entry("partitionsPerTopic", "16"));
        assertThat(RunContext.workloadMismatches(List.of(legacy, Fixtures.run("baseline-1.json"))))
                .isEmpty();
    }

    @Test
    void namesEveryWorkloadOrUnknown() {
        assertThat(RunContext.workloadName(List.of(Fixtures.run("baseline-1.json"), renamed("other"))))
                .isEqualTo("kafka-1-topic, other");
        assertThat(RunContext.workloadName(List.of())).isEqualTo("unknown");
    }

    @Test
    void listsTheEnvironmentSettingsThatDifferBetweenSides() {
        List<SettingDifference> differences =
                RunContext.settingDifferences(
                        Fixtures.runs("baseline"), Fixtures.runs("candidate-regression"));
        assertThat(differences)
                .containsExactly(
                        new SettingDifference("jdk", Set.of("27"), Set.of("27.0.1")),
                        new SettingDifference("driverConfig.producerConfig.acks", Set.of("all"), Set.of("1")));
        assertThat(RunContext.settingDifferences(Fixtures.runs("baseline"), Fixtures.runs("baseline")))
                .isEmpty();
    }

    @Test
    void marksSettingsThatOnlyOneSideHas() {
        List<SettingDifference> differences =
                RunContext.settingDifferences(
                        List.of(Fixtures.run("legacy-v1.json")), List.of(Fixtures.run("baseline-1.json")));
        assertThat(differences)
                .first()
                .isEqualTo(new SettingDifference("workerCount", Set.of("(not set)"), Set.of("2")));
        assertThat(
                        RunContext.settingDifferences(
                                List.of(Fixtures.run("baseline-1.json")), List.of(Fixtures.run("legacy-v1.json"))))
                .first()
                .isEqualTo(new SettingDifference("workerCount", Set.of("2"), Set.of("(not set)")));
    }

    @Test
    void flattensNestedMapsIntoDottedKeys() {
        Map<String, String> flattened = new TreeMap<>();
        RunContext.flatten("driverConfig", Map.of("a", 1, "b", Map.of("c", "x")), flattened);
        assertThat(flattened)
                .containsExactly(Map.entry("driverConfig.a", "1"), Map.entry("driverConfig.b.c", "x"));
    }

    @Test
    void groupsByClientStackAndSurfacesStackSettingDifferences() {
        Run java = withStack("baseline-1.json", "java", "java 0.6.0", null);
        Run legacyJava = withStack("baseline-2.json", "java", null, null);
        Run rust = withStack("candidate-regression-1.json", "rust", "rust 0.1.0", "librdkafka 2.16.0");
        Run legacyV1 = Fixtures.run("legacy-v1.json");

        Map<ClientStack, List<Run>> grouped =
                RunContext.groupByStack(List.of(java, legacyJava, rust, legacyV1));
        assertThat(grouped.keySet())
                .containsExactly(
                        new ClientStack("java", "java", null),
                        new ClientStack("java", null, null),
                        new ClientStack("rust", "rust", "librdkafka"),
                        ClientStack.UNKNOWN);

        Run newerJava = withStack("baseline-1.json", "java", "java 0.7.0", null);
        assertThat(RunContext.groupByStack(List.of(java, newerJava))).hasSize(1);
        assertThat(RunContext.commonStack(List.of(java, java))).isEqualTo(java.clientStack());
        assertThat(RunContext.commonStack(List.of(java, newerJava)))
                .isEqualTo(new ClientStack("java", "java", null));

        List<SettingDifference> diffs = RunContext.settingDifferences(List.of(java), List.of(rust));
        assertThat(diffs)
                .contains(
                        new SettingDifference("workerRuntime", Set.of("java"), Set.of("rust")),
                        new SettingDifference("workerSdk", Set.of("java 0.6.0"), Set.of("rust 0.1.0")),
                        new SettingDifference(
                                "workerClient", Set.of("(not set)"), Set.of("librdkafka 2.16.0")));
    }

    private static Run withStack(
            String fixture,
            @org.jspecify.annotations.Nullable String runtime,
            @org.jspecify.annotations.Nullable String sdk,
            @org.jspecify.annotations.Nullable String client) {
        Run run = Fixtures.run(fixture);
        ResultMetadata m = run.result().metadata;
        run.result().metadata =
                new ResultMetadata(
                        m.runId(),
                        m.startedAtUtc(),
                        m.finishedAtUtc(),
                        m.ombVersion(),
                        m.gitCommit(),
                        m.jdk(),
                        m.jvmOptions(),
                        m.workerCount(),
                        m.workload(),
                        m.driverConfig(),
                        m.clockOffsets(),
                        runtime,
                        client,
                        sdk);
        return run;
    }

    private static Run renamed(String name) {
        Run run = Fixtures.run("legacy-v1.json");
        run.result().workload = name;
        return run;
    }
}
