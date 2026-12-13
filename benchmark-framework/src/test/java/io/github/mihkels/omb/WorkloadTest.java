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

import io.github.mihkels.omb.utils.distributor.KeyDistributorType;
import io.github.mihkels.omb.utils.payload.PayloadGenerator;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import io.github.mihkels.omb.utils.payload.MessageHeaders;

class WorkloadTest {

    @Test
    void acceptsAPlainWorkload() {
        Workload workload = new Workload();
        workload.messageSize = 1024;
        workload.producerRate = 1000;

        workload.validate();

        assertThat(workload.effectiveMessageSize()).isEqualTo(1024);
    }

    @Test
    void verifyDeliveryNeedsProducersSubscriptionsAndMinimumPayloadSize(@TempDir Path dir)
            throws Exception {
        Workload workload = new Workload();
        workload.verifyDelivery = true;
        workload.producersPerTopic = 1;
        workload.messageSize = 1024;

        assertThatThrownBy(workload::validate).hasMessageContaining("verifyDelivery needs");
        workload.subscriptionsPerTopic = 1;
        workload.validate();

        workload.messageSize = 19;
        assertThatThrownBy(workload::validate)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("verifyDelivery needs payloads of at least 20 bytes, got 19");

        workload.messageSize = 20;
        workload.validate();

        workload.messageSize = 0;
        workload.messageSizeDistribution = Map.of("10-10", 1, "100-200", 1);
        assertThatThrownBy(workload::validate)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("verifyDelivery needs payloads of at least 20 bytes, got 10");

        workload.messageSizeDistribution = Map.of("20-40", 1, "100-200", 1);
        workload.validate();

        Path shortFile = dir.resolve("short.yaml");
        Files.writeString(
                shortFile,
                "name: short\n"
                        + WorkloadYaml.COUNTS
                        + "messageSize: 16\nproducerRate: 1000\ntestDurationMinutes: 1\nverifyDelivery: true\n");
        assertThatThrownBy(() -> Benchmark.readWorkloads(List.of(shortFile.toString())))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("verifyDelivery needs payloads of at least 20 bytes, got 16");
    }

    @Test
    void rejectsNegativeRatesWarmupBacklogAndOutOfRangeDrainRatio() {
        Workload valid = new Workload();
        valid.producerRate = 0;
        valid.warmupDurationMinutes = 0;
        valid.consumerBacklogSizeGB = 0;
        valid.backlogDrainRatio = 0.0;
        valid.validate();
        valid.backlogDrainRatio = 1.0;
        valid.validate();

        Workload negativeRate = new Workload();
        negativeRate.producerRate = -1;
        assertThatThrownBy(negativeRate::validate)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("producerRate must not be negative");

        Workload negativeWarmup = new Workload();
        negativeWarmup.warmupDurationMinutes = -1;
        assertThatThrownBy(negativeWarmup::validate)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("warmupDurationMinutes must not be negative");

        Workload negativeBacklog = new Workload();
        negativeBacklog.consumerBacklogSizeGB = -1;
        assertThatThrownBy(negativeBacklog::validate)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("consumerBacklogSizeGB must not be negative");

        for (double invalidRatio : new double[] {-0.01, 1.01, Double.NaN, Double.POSITIVE_INFINITY}) {
            Workload badRatio = new Workload();
            badRatio.backlogDrainRatio = invalidRatio;
            assertThatThrownBy(badRatio::validate)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("backlogDrainRatio must be between 0.0 and 1.0");
        }
    }

    @Test
    void schemaRejectsEmptyStagesOrSizeDistributionWithoutFallbackFields(@TempDir Path dir)
            throws Exception {
        Path emptyStages = dir.resolve("empty-stages.yaml");
        Files.writeString(
                emptyStages, "name: empty-stages\n" + WorkloadYaml.COUNTS + "messageSize: 1024\nstages: []\n");
        assertThatThrownBy(() -> Benchmark.readWorkloads(List.of(emptyStages.toString())))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("required property 'producerRate' not found");

        Path nullStages = dir.resolve("null-stages.yaml");
        Files.writeString(
                nullStages, "name: null-stages\n" + WorkloadYaml.COUNTS + "messageSize: 1024\nstages: null\n");
        assertThatThrownBy(() -> Benchmark.readWorkloads(List.of(nullStages.toString())))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("required property 'producerRate' not found");

        Path emptyDistribution = dir.resolve("empty-dist.yaml");
        Files.writeString(
                emptyDistribution,
                "name: empty-dist\n"
                        + WorkloadYaml.COUNTS
                        + "producerRate: 1000\ntestDurationMinutes: 1\nmessageSizeDistribution: {}\n");
        assertThatThrownBy(() -> Benchmark.readWorkloads(List.of(emptyDistribution.toString())))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("required property 'messageSize' not found");

        Path nullDistribution = dir.resolve("null-dist.yaml");
        Files.writeString(
                nullDistribution,
                "name: null-dist\n"
                        + WorkloadYaml.COUNTS
                        + "producerRate: 1000\ntestDurationMinutes: 1\nmessageSizeDistribution: null\n");
        assertThatThrownBy(() -> Benchmark.readWorkloads(List.of(nullDistribution.toString())))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("required property 'messageSize' not found");
    }

    @Test
    void expectsOrderingOnlyForOnePartitionAndOneConsumer() {
        Workload workload = new Workload();
        workload.partitionsPerTopic = 1;
        workload.consumerPerSubscription = 1;
        assertThat(workload.expectsOrdering()).isTrue();
        workload.consumerPerSubscription = 2;
        assertThat(workload.expectsOrdering()).isFalse();
        workload.consumerPerSubscription = 1;
        workload.partitionsPerTopic = 4;
        assertThat(workload.expectsOrdering()).isFalse();
    }

    @Test
    void rejectsRateDiscoveryWhileBuildingABacklog() {
        Workload workload = new Workload();
        workload.messageSize = 1024;
        workload.consumerBacklogSizeGB = 1;

        assertThatThrownBy(workload::validate)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Cannot probe producer sustainable rate");
    }

    @Test
    void rejectsABacklogWithoutAMessageSize() {
        Workload workload = new Workload();
        workload.producerRate = 1000;
        workload.consumerBacklogSizeGB = 1;

        assertThatThrownBy(workload::validate)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Message size must be positive");
    }

    @Test
    void rejectsRepeatBelowOne() {
        Workload workload = new Workload();
        workload.repeat = 0;
        assertThatThrownBy(workload::validate).hasMessage("repeat must be at least 1");
    }

    @Test
    void rejectsAnEmptyRandomizedPayloadPool() {
        Workload workload = new Workload();
        workload.messageSize = 1024;
        workload.useRandomizedPayloads = true;

        assertThatThrownBy(workload::validate)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Randomized payload pool size must be positive");

        workload.randomizedPayloadPoolSize = 1;
        workload.validate();
    }

    @Test
    void aSizeDistributionDeterminesTheEffectiveMessageSize() {
        Workload workload = new Workload();
        workload.messageSize = 1024;
        workload.messageSizeDistribution = Map.of("0-100", 1, "100-200", 1);

        workload.validate();

        // (50 * 1 + 150 * 1) / 2 = 100
        assertThat(workload.effectiveMessageSize()).isEqualTo(100);
    }

    @Test
    void rejectsAnInvalidSizeDistribution() {
        Workload workload = new Workload();
        workload.messageSizeDistribution = Map.of("not-a-range", 1);

        assertThatThrownBy(workload::validate).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsThroughputRatioThresholdForRateDiscovery() {
        Workload workload = new Workload();
        workload.thresholds = new Thresholds();
        workload.thresholds.minThroughputRatio = 0.9;

        assertThatThrownBy(workload::validate)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("minThroughputRatio requires a positive producerRate");
    }

    @Test
    void loadingAWorkloadFileWithoutANameFailsWithTheMissingKey(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("unnamed.yaml");
        Files.writeString(
                file, WorkloadYaml.COUNTS + "messageSize: 1024\nproducerRate: 1000\ntestDurationMinutes: 1\n");

        List<String> paths = List.of(file.toString());

        assertThatThrownBy(() -> Benchmark.readWorkloads(paths))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid workload " + file + ": required property 'name' not found");
    }

    @Test
    void workloadFilesWithTheSameNameInDifferentDirectoriesAreRejected(@TempDir Path dir)
            throws Exception {
        String yaml = WorkloadYaml.minimal("example");
        Path a = Files.createDirectory(dir.resolve("a")).resolve("max-rate.yaml");
        Path b = Files.createDirectory(dir.resolve("b")).resolve("max-rate.yaml");
        Files.writeString(a, yaml);
        Files.writeString(b, yaml);

        List<String> paths = List.of(a.toString(), b.toString());

        assertThatThrownBy(() -> Benchmark.readWorkloads(paths))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(b.toString());
    }

    @Test
    void workloadFileWithoutExtensionIsKeyedByItsWholeName(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("plain");
        Files.writeString(file, WorkloadYaml.minimal("example"));

        assertThat(Benchmark.readWorkloads(List.of(file.toString()))).containsOnlyKeys("plain");
    }

    @Test
    void loadingANamedWorkloadFileKeysItByFileName(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("named.yaml");
        Files.writeString(file, WorkloadYaml.minimal("example"));

        assertThat(Benchmark.readWorkloads(List.of(file.toString())))
                .containsOnlyKeys("named")
                .extractingByKey("named")
                .satisfies(workload -> assertThat(workload.name).isEqualTo("example"));
    }

    @Test
    void explicitNullsInAWorkloadFileKeepTheFieldDefaults(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("nulls.yaml");
        Files.writeString(
                file,
                WorkloadYaml.minimal("example")
                        + "keyDistributor: null\nstages: null\nmessageSizeDistribution: null\n");

        Workload workload = Benchmark.readWorkloads(List.of(file.toString())).get("nulls");

        assertThat(workload.keyDistributor).isEqualTo(KeyDistributorType.NO_KEY);
        assertThat(workload.stages).isEmpty();
        assertThat(workload.messageSizeDistribution).isEmpty();
    }

    @Test
    void loadsAStagedWorkloadAndMeasuresForTheSumOfItsStages(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("ramp.yaml");
        Files.writeString(
                file,
                """
                name: ramp
                topics: 1
                partitionsPerTopic: 1
                subscriptionsPerTopic: 1
                producersPerTopic: 1
                consumerPerSubscription: 1
                messageSize: 1024
                stages:
                  - durationMinutes: 5
                    targetRate: 50000
                  - durationMinutes: 10
                    targetRate: 150000
                  - durationMinutes: 0
                    targetRate: 200000
                """);

        Workload workload = Benchmark.readWorkloads(List.of(file.toString())).get("ramp");
        workload.validate();

        assertThat(workload.stages)
                .containsExactly(
                        new Workload.Stage(5, 50000),
                        new Workload.Stage(10, 150000),
                        new Workload.Stage(0, 200000));
        assertThat(workload.measuredMinutes()).isEqualTo(15);
    }

    @Test
    void loadsAWorkloadWithAPayloadGenerator(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("compressible.yaml");
        Files.writeString(
                file,
                """
                name: compressible
                topics: 1
                partitionsPerTopic: 1
                subscriptionsPerTopic: 1
                producersPerTopic: 1
                consumerPerSubscription: 1
                messageSize: 1024
                producerRate: 1000
                testDurationMinutes: 1
                payloadGenerator:
                  type: COMPRESSIBLE
                  targetCompressionRatio: 0.45
                  poolSize: 1000
                """);

        Workload workload = Benchmark.readWorkloads(List.of(file.toString())).get("compressible");
        workload.validate();

        assertThat(workload.payloadGenerator)
                .isEqualTo(new PayloadGenerator(PayloadGenerator.Type.COMPRESSIBLE, 0.45, 1000));
    }

    @Test
    void loadsAWorkloadWithHeaders(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("headers.yaml");
        Files.writeString(file, WorkloadYaml.minimal("headers") + "headers:\n  count: 4\n  valueSize: 64\n");

        Workload workload = Benchmark.readWorkloads(List.of(file.toString())).get("headers");

        assertThat(workload.headers).isEqualTo(new MessageHeaders(4, 64));
    }

    @Test
    void loadingHeadersWithoutAValueSizeFails(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("invalid.yaml");
        Files.writeString(file, WorkloadYaml.minimal("invalid") + "headers:\n  count: 4\n");
        List<String> paths = List.of(file.toString());

        assertThatThrownBy(() -> Benchmark.readWorkloads(paths))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("required property 'valueSize' not found");
    }

    @Test
    void loadingAPayloadGeneratorWithAnInvalidRatioFails(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("invalid.yaml");
        Files.writeString(
                file,
                """
                name: invalid
                topics: 1
                partitionsPerTopic: 1
                subscriptionsPerTopic: 1
                producersPerTopic: 1
                consumerPerSubscription: 1
                messageSize: 1024
                producerRate: 1000
                testDurationMinutes: 1
                payloadGenerator:
                  type: COMPRESSIBLE
                  targetCompressionRatio: 1.5
                  poolSize: 10
                """);

        assertThatThrownBy(() -> Benchmark.readWorkloads(List.of(file.toString())))
                .hasStackTraceContaining("payloadGenerator targetCompressionRatio must be in (0, 1]");
    }

    @Test
    void rejectsAPayloadGeneratorMixedWithIncompatibleSettings() {
        assertRejectedGenerator(
                w -> w.payloadFile = "payload/payload-1Kb.data",
                "payloadGenerator and payloadFile are mutually exclusive");
        assertRejectedGenerator(
                w -> w.useRandomizedPayloads = true,
                "payloadGenerator and useRandomizedPayloads are mutually exclusive");
        assertRejectedGenerator(
                w -> w.messageSize = 0, "Message size must be positive with payloadGenerator");
        assertRejectedGenerator(
                w -> w.messageSizeDistribution = Map.of("1KB-1KB", Integer.MAX_VALUE / 2),
                "payloadGenerator poolSize times the distribution weights exceeds the supported total");
    }

    private static void assertRejectedGenerator(
            java.util.function.Consumer<Workload> change, String message) {
        Workload workload = new Workload();
        workload.messageSize = 1024;
        workload.producerRate = 1000;
        workload.payloadGenerator = new PayloadGenerator(PayloadGenerator.Type.COMPRESSIBLE, 0.5, 10);
        workload.validate();
        change.accept(workload);

        assertThatThrownBy(workload::validate)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(message);
    }

    @Test
    void rejectsStagesMixedWithIncompatibleSettings() {
        assertRejectedStages(w -> w.producerRate = 1000, "stages and producerRate are mutually exclusive");
        assertRejectedStages(
                w -> w.testDurationMinutes = 5, "stages and testDurationMinutes are mutually exclusive");
        assertRejectedStages(
                w -> w.consumerBacklogSizeGB = 1, "stages cannot be combined with a consumer backlog");
        assertRejectedStages(
                w -> w.stages = List.of(new Workload.Stage(1, 0)), "Stage targetRate must be positive");
        assertRejectedStages(
                w -> w.stages = List.of(new Workload.Stage(-1, 10), new Workload.Stage(2, 10)),
                "Stage durationMinutes must not be negative");
        assertRejectedStages(
                w -> w.stages = List.of(new Workload.Stage(0, 10)),
                "stages must last at least one minute in total");
    }

    @Test
    void loadsAConsumerPause(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("pause.yaml");
        Files.writeString(
                file,
                """
                name: pause
                topics: 1
                partitionsPerTopic: 1
                subscriptionsPerTopic: 1
                producersPerTopic: 1
                consumerPerSubscription: 1
                messageSize: 1024
                producerRate: 1000
                testDurationMinutes: 10
                consumerPause:
                  afterMinutes: 5
                  durationMinutes: 3
                """);

        Workload workload = Benchmark.readWorkloads(List.of(file.toString())).get("pause");
        workload.validate();

        assertThat(workload.consumerPause).isEqualTo(new Workload.ConsumerPause(5, 3));
    }

    @Test
    void acceptsAConsumerPauseInsideAStagedRun() {
        Workload workload = new Workload();
        workload.messageSize = 1024;
        workload.stages = List.of(new Workload.Stage(2, 1000), new Workload.Stage(2, 3000));
        workload.consumerPause = new Workload.ConsumerPause(1, 2);

        workload.validate();
    }

    @Test
    void rejectsAConsumerPauseWithIncompatibleSettings() {
        assertRejectedPause(
                w -> w.consumerBacklogSizeGB = 1,
                "consumerPause cannot be combined with a consumer backlog");
        assertRejectedPause(
                w -> w.producerRate = 0, "consumerPause requires a fixed producerRate or stages");
        assertRejectedPause(
                w -> w.consumerPause = new Workload.ConsumerPause(-1, 2),
                "consumerPause afterMinutes must not be negative");
        assertRejectedPause(
                w -> w.consumerPause = new Workload.ConsumerPause(1, 0),
                "consumerPause durationMinutes must be positive");
        assertRejectedPause(
                w -> w.consumerPause = new Workload.ConsumerPause(3, 2),
                "consumerPause must end before the measured run ends");
        assertRejectedPause(
                w -> w.testDurationMinutes = 0, "consumerPause must end before the measured run ends");
    }

    private static void assertRejectedPause(
            java.util.function.Consumer<Workload> change, String message) {
        Workload workload = new Workload();
        workload.messageSize = 1024;
        workload.producerRate = 1000;
        workload.testDurationMinutes = 5;
        workload.consumerPause = new Workload.ConsumerPause(1, 2);
        workload.validate();
        change.accept(workload);

        assertThatThrownBy(workload::validate)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(message);
    }

    private static void assertRejectedStages(
            java.util.function.Consumer<Workload> change, String message) {
        Workload workload = new Workload();
        workload.messageSize = 1024;
        workload.stages = List.of(new Workload.Stage(1, 1000));
        workload.validate();
        change.accept(workload);

        assertThatThrownBy(workload::validate)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(message);
    }

    @Test
    void rejectsIncompleteKeyDistributionConfiguration() {
        var mapper = io.github.mihkels.omb.worker.jackson.ObjectMappers.DEFAULT.mapper();
        for (String json :
                new String[] {
                    "{\"keyDistribution\":{\"keys\":10}}",
                    "{\"keyDistribution\":{\"exponent\":0.9}}",
                    "{\"keyDistribution\":{\"keys\":10,\"exponent\":null}}"
                }) {
            assertThatThrownBy(() -> mapper.readValue(json, Workload.class))
                    .hasRootCauseInstanceOf(IllegalArgumentException.class)
                    .hasRootCauseMessage("Zipfian keyDistribution requires keys and exponent");
        }
    }
}
