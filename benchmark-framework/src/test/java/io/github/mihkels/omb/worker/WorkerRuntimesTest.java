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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.github.mihkels.omb.worker.commands.DriverCapabilities;
import io.github.mihkels.omb.worker.commands.DriverInfo;
import io.github.mihkels.omb.worker.commands.SdkInfo;
import io.github.mihkels.omb.worker.commands.WorkerHealth;
import io.github.mihkels.omb.worker.commands.WorkerHealth.DriverState;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class WorkerRuntimesTest {
    private static Worker reporting(String id, WorkerHealth health) {
        Worker worker = mock(Worker.class);
        when(worker.id()).thenReturn(id);
        when(worker.health()).thenReturn(health);
        return worker;
    }

    private static Worker reportingInfo(String id, DriverInfo info) {
        Worker worker = mock(Worker.class);
        when(worker.id()).thenReturn(id);
        when(worker.info()).thenReturn(Optional.of(info));
        return worker;
    }

    @Test
    void anInProcessWorkerWithoutInfoFallsBackToJava() {
        assertThat(WorkerRuntimes.of(mock(Worker.class)))
                .isEqualTo(new WorkerRuntimes.Stack("java", null));
    }

    @Test
    void readsRuntimeSdkAndClientFromSingleWorkerInfo() {
        Worker worker =
                reportingInfo(
                        "local-process",
                        new DriverInfo(
                                1,
                                new SdkInfo("java", "0.6.0"),
                                "java",
                                "kafka-clients 4.0.0",
                                new DriverCapabilities(true, true, true)));
        assertThat(WorkerRuntimes.of(worker))
                .isEqualTo(new WorkerRuntimes.Stack("java", "kafka-clients 4.0.0", "java 0.6.0"));
    }

    @Test
    void fallsBackToHealthWhenInfoIsEmptyOnSingleWorker() {
        WorkerHealth health =
                new WorkerHealth(true, DriverState.RUNNING, null, null, null, "rust", "librdkafka 2.16.0");
        Worker worker = reporting("custom", health);
        when(worker.info()).thenReturn(Optional.empty());
        assertThat(WorkerRuntimes.of(worker))
                .isEqualTo(new WorkerRuntimes.Stack("rust", "librdkafka 2.16.0", null));
    }

    @Test
    void listsTheDistinctRuntimesOfRemoteWorkersAndTakesNoneAsJava() throws Exception {
        WorkerHealth running = new WorkerHealth(true, DriverState.RUNNING, null, null);
        Worker failing = mock(Worker.class);
        when(failing.id()).thenReturn("http://w4");
        when(failing.health()).thenThrow(new IllegalStateException("connection refused"));
        try (var ensemble =
                new DistributedWorkersEnsemble(
                        List.of(
                                reporting("http://w1", running.withRuntime("rust")),
                                reporting("http://w2", running),
                                reporting("http://w3", running.withRuntime("rust"))),
                        false)) {
            assertThat(WorkerRuntimes.of(ensemble))
                    .isEqualTo(new WorkerRuntimes.Stack("java,rust", null, null));
        }
        try (var ensemble =
                new DistributedWorkersEnsemble(
                        List.of(reporting("http://w1", running.withRuntime("rust")), failing), false)) {
            assertThat(WorkerRuntimes.of(ensemble).runtime()).isEqualTo("rust,unknown");
        }
    }

    @Test
    void listsTheDistinctClientsThatWorkersReport() throws Exception {
        WorkerHealth java = new WorkerHealth(true, DriverState.RUNNING, null, null, null, "java");
        WorkerHealth kafka =
                new WorkerHealth(true, DriverState.RUNNING, null, null, null, "rust", "librdkafka 2.16.0");
        try (var ensemble =
                new DistributedWorkersEnsemble(
                        List.of(
                                reporting("http://w1", kafka),
                                reporting("http://w2", java),
                                reporting("http://w3", kafka)),
                        false)) {
            assertThat(WorkerRuntimes.of(ensemble))
                    .isEqualTo(new WorkerRuntimes.Stack("java,rust", "librdkafka 2.16.0", null));
        }
    }

    @Test
    void aggregatesInfoAcrossEnsembleAndFallsBackPerWorkerWhenInfoIsEmpty() throws Exception {
        DriverInfo javaInfo =
                new DriverInfo(
                        1,
                        new SdkInfo("java", "0.6.0"),
                        "java",
                        null,
                        new DriverCapabilities(true, true, true));
        DriverInfo rustInfo =
                new DriverInfo(
                        1,
                        new SdkInfo("rust", "0.1.0"),
                        "rust",
                        "librdkafka 2.16.0",
                        new DriverCapabilities(true, false, true));
        Worker olderGo =
                reporting(
                        "http://w3",
                        new WorkerHealth(true, DriverState.RUNNING, null, null, null, "go", "franz-go 1.0"));
        try (var ensemble =
                new DistributedWorkersEnsemble(
                        List.of(
                                reportingInfo("http://w1", rustInfo),
                                reportingInfo("http://w2", javaInfo),
                                olderGo),
                        false)) {
            assertThat(WorkerRuntimes.of(ensemble))
                    .isEqualTo(
                            new WorkerRuntimes.Stack(
                                    "go,java,rust", "franz-go 1.0,librdkafka 2.16.0", "java 0.6.0,rust 0.1.0"));
        }
    }
}
