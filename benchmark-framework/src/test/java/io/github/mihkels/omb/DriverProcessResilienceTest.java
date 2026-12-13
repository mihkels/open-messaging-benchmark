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
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import io.github.mihkels.omb.plugin.PluginFixtures;
import io.github.mihkels.omb.worker.FakeDriverChildProcess;
import io.github.mihkels.omb.worker.ProcessWorker;
import io.github.mihkels.omb.worker.WorkerRejectedException;
import io.github.mihkels.omb.worker.WorkerTimeouts;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.core.JacksonException;

/**
 * Exercises coordinator and supervisor resilience against misbehaving driver child processes over
 * real loopback HTTP with short {@link WorkerTimeouts} and bounded response reads.
 */
@ResourceLock(Resources.SYSTEM_PROPERTIES)
class DriverProcessResilienceTest {
    private static final long MAX_RESPONSE_BYTES = 1024;
    private static final Duration TEST_TIMEOUT = Duration.ofSeconds(15);

    @TempDir static Path sharedDir;
    private static Path pluginsDir;

    @TempDir Path runDir;
    private String oldRequestTimeout;
    private String oldStopTimeout;

    @BeforeAll
    static void createFixtureBundle() throws IOException {
        pluginsDir = sharedDir.resolve("plugins");
        Path bundle = pluginsDir.resolve("fake");
        PluginFixtures.descriptor(bundle, "fake", List.of("fixture.FakeDriver"), "");
        PluginFixtures.writeJar(bundle.resolve("fake.jar"), Map.of());
    }

    @BeforeEach
    void configureShortTimeouts() {
        oldRequestTimeout = System.getProperty(WorkerTimeouts.REQUEST_PROPERTY);
        oldStopTimeout = System.getProperty(WorkerTimeouts.STOP_PROPERTY);
        System.setProperty(WorkerTimeouts.REQUEST_PROPERTY, "1");
        System.setProperty(WorkerTimeouts.STOP_PROPERTY, "1");
    }

    @AfterEach
    void restoreTimeouts() {
        restoreProperty(WorkerTimeouts.REQUEST_PROPERTY, oldRequestTimeout);
        restoreProperty(WorkerTimeouts.STOP_PROPERTY, oldStopTimeout);
    }

    private static void restoreProperty(String key, String previous) {
        if (previous == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, previous);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"period-malformed-base64", "period-truncated-histogram"})
    void failsCleanlyWhenPeriodStatsReturnsMalformedOrTruncatedHistogram(String mode)
            throws Exception {
        assertTimeoutPreemptively(
                TEST_TIMEOUT,
                () -> {
                    Throwable failure = runFaultyDriver(mode, 0, false);
                    assertThat(failure)
                            .isInstanceOf(IllegalStateException.class)
                            .hasMessage("One or more workloads or required cleanup operations failed");
                    if ("period-malformed-base64".equals(mode)) {
                        assertThat(failure).hasRootCauseInstanceOf(JacksonException.class);
                    } else {
                        assertThat(failure).hasStackTraceContaining("HistogramDeserializer");
                    }
                });
    }

    @ParameterizedTest
    @ValueSource(strings = {"cumulative-malformed-base64", "cumulative-truncated-histogram"})
    void failsCleanlyWhenCumulativeLatenciesReturnsMalformedOrTruncatedHistogram(String mode)
            throws Exception {
        assertTimeoutPreemptively(
                TEST_TIMEOUT,
                () -> {
                    Throwable failure = runFaultyDriver(mode, 0, true);
                    assertThat(failure)
                            .isInstanceOf(IllegalStateException.class)
                            .hasMessage("One or more workloads or required cleanup operations failed");
                    if ("cumulative-malformed-base64".equals(mode)) {
                        assertThat(failure).hasRootCauseInstanceOf(JacksonException.class);
                    } else {
                        assertThat(failure).hasStackTraceContaining("HistogramDeserializer");
                    }
                });
    }

    @ParameterizedTest
    @ValueSource(strings = {"period-oversized-content-length", "period-oversized-chunked"})
    void failsCleanlyWhenDriverResponseExceedsReadBound(String mode) throws Exception {
        assertTimeoutPreemptively(
                TEST_TIMEOUT,
                () -> {
                    Throwable failure = runFaultyDriver(mode, 0, false);
                    assertThat(failure)
                            .isInstanceOf(IllegalStateException.class)
                            .hasMessage("One or more workloads or required cleanup operations failed")
                            .hasStackTraceContaining("/period-stats")
                            .hasStackTraceContaining(MAX_RESPONSE_BYTES + " bytes");
                });
    }

    @Test
    void failsWithinConfiguredWorkerTimeoutsWhenPeriodStatsHangs() throws Exception {
        assertTimeoutPreemptively(
                TEST_TIMEOUT,
                () -> {
                    Throwable failure = runFaultyDriver("period-hung", 0, false);
                    assertThat(failure)
                            .isInstanceOf(IllegalStateException.class)
                            .hasMessage("One or more workloads or required cleanup operations failed")
                            .hasRootCauseInstanceOf(TimeoutException.class)
                            .hasStackTraceContaining("/period-stats timed out after 1000 ms");
                });
    }

    @Test
    void failsCleanlyOnNonJsonHtml500ErrorBody() throws Exception {
        assertTimeoutPreemptively(
                TEST_TIMEOUT,
                () -> {
                    Throwable failure = runFaultyDriver("period-html-500", 0, false);
                    assertThat(failure)
                            .isInstanceOf(IllegalStateException.class)
                            .hasMessage("One or more workloads or required cleanup operations failed")
                            .hasStackTraceContaining(
                                    "failed with code 500: <html><body>500 internal driver failure</body></html>");
                });
    }

    @Test
    void failsImmediatelyWithoutRetryingOnNonJsonPlainText400ErrorBody() throws Exception {
        assertTimeoutPreemptively(
                TEST_TIMEOUT,
                () -> {
                    Throwable failure = runFaultyDriver("create-topics-plain-400", 3, false);
                    assertThat(failure)
                            .isInstanceOf(IllegalStateException.class)
                            .hasMessage("One or more workloads or required cleanup operations failed")
                            .hasRootCauseInstanceOf(WorkerRejectedException.class)
                            .hasStackTraceContaining("failed with code 400: plain text bad request");
                });
    }

    private Throwable runFaultyDriver(String mode, int retries, boolean collectShortWindow)
            throws IOException {
        Path driverConfig = runDir.resolve("driver.yaml");
        Files.writeString(driverConfig, "name: fake-driver\ndriverClass: fixture.FakeDriver\n");
        Path output = runDir.resolve("result.json");

        Benchmark.Arguments arguments = new Benchmark.Arguments();
        arguments.drivers = List.of(driverConfig.toString());
        arguments.output = output.toString();
        arguments.retries = retries;

        Workload workload = new Workload();
        workload.name = "resilience";
        workload.topics = 1;
        workload.partitionsPerTopic = 1;
        workload.messageSize = 64;
        workload.producersPerTopic = 1;
        workload.consumerPerSubscription = 1;
        workload.subscriptionsPerTopic = 1;
        workload.producerRate = 10;
        workload.useRandomizedPayloads = true;
        workload.randomizedPayloadPoolSize = 4;
        workload.warmupDurationMinutes = 0;
        workload.testDurationMinutes = 1;

        ProcessWorker worker = FakeDriverChildProcess.newWorker(pluginsDir, mode, MAX_RESPONSE_BYTES);
        Benchmark.GeneratorFactory factory =
                (driverName, selectedWorkload, ownedWorker) -> {
                    WorkloadGenerator generator =
                            new WorkloadGenerator(
                                    driverName,
                                    selectedWorkload,
                                    ownedWorker,
                                    Duration.ofMillis(50),
                                    Duration.ofMillis(50),
                                    Duration.ofSeconds(1));
                    if (!collectShortWindow) {
                        return generator;
                    }
                    return new WorkloadRun() {
                        @Override
                        public TestResult run() throws IOException, InterruptedException {
                            TestResult result = generator.newResult();
                            generator.collect(result, 1, TimeUnit.MILLISECONDS, true);
                            return result;
                        }

                        @Override
                        public boolean isQuiescentAfterClose() {
                            return generator.isQuiescentAfterClose();
                        }

                        @Override
                        public void close() {
                            generator.close();
                        }
                    };
                };

        Throwable failure =
                catchThrowable(() ->
                        Benchmark.runWorkloads(arguments, Map.of("resilience", workload), worker, factory));
        assertThat(failure).isNotNull();
        assertThat(output).doesNotExist();
        assertThat(worker.pid()).isEmpty();
        assertThat(worker.health().ready()).isFalse();
        return failure;
    }
}
