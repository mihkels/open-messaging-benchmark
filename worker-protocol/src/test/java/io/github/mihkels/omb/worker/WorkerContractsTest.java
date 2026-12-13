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

import io.github.mihkels.omb.worker.commands.ConsumerAssignment;
import io.github.mihkels.omb.worker.commands.CountersStats;
import io.github.mihkels.omb.worker.commands.CumulativeLatencies;
import io.github.mihkels.omb.worker.commands.DriverCapabilities;
import io.github.mihkels.omb.worker.commands.ErrorResponse;
import io.github.mihkels.omb.worker.commands.PeriodStats;
import io.github.mihkels.omb.worker.commands.ProducerWorkAssignment;
import io.github.mihkels.omb.worker.commands.RunContext;
import io.github.mihkels.omb.worker.commands.RunPhase;
import io.github.mihkels.omb.worker.commands.TopicsInfo;
import io.github.mihkels.omb.worker.commands.WorkerHealth;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;

class WorkerContractsTest {

    @Test
    void workerDefaultMethodsMatchContract() {
        Worker worker = minimalWorker();
        worker.setRunContext(new RunContext("r", "w"));
        worker.setPhase(RunPhase.WARMUP);
        assertThat(worker.canReuseAfterFailure()).isFalse();
        assertThat(worker.health()).isEqualTo(WorkerHealth.RUNNING);
        assertThat(worker.info()).isEmpty();
        assertThat(worker.info(4)).isEmpty();
    }

    @Test
    void unsupportedCapabilityFactoriesAndValidationWork() {
        assertThat(UnsupportedCapabilityException.headers().getMessage()).contains("headers");
        assertThat(UnsupportedCapabilityException.partitionTelemetry().getMessage())
                .contains("partition telemetry");
        assertThat(UnsupportedCapabilityException.sharedSubscriptions().getMessage())
                .contains("shared subscriptions");

        DriverCapabilities allSupported = new DriverCapabilities(true, true, true);
        UnsupportedCapabilityException.checkSupported(allSupported, true, true, true);

        assertThatThrownBy(() ->
                        UnsupportedCapabilityException.checkSupported(
                                new DriverCapabilities(false, true, true), true, false, false))
                .isInstanceOf(UnsupportedCapabilityException.class)
                .hasMessageContaining("headers");
        assertThatThrownBy(() ->
                        UnsupportedCapabilityException.checkSupported(
                                new DriverCapabilities(true, false, true), false, true, false))
                .isInstanceOf(UnsupportedCapabilityException.class)
                .hasMessageContaining("partition telemetry");
        assertThatThrownBy(() ->
                        UnsupportedCapabilityException.checkSupported(
                                new DriverCapabilities(true, true, false), false, false, true))
                .isInstanceOf(UnsupportedCapabilityException.class)
                .hasMessageContaining("shared subscriptions");
    }

    @Test
    void workerRejectedExceptionCarriesOptionalKind() {
        var withoutKind = new WorkerRejectedException("bad");
        assertThat(withoutKind.getMessage()).isEqualTo("bad");
        assertThat(withoutKind.kind()).isNull();

        var withKind = new WorkerRejectedException("unsupported", ErrorResponse.Kind.UNSUPPORTED);
        assertThat(withKind.getMessage()).isEqualTo("unsupported");
        assertThat(withKind.kind()).isEqualTo(ErrorResponse.Kind.UNSUPPORTED);

        DriverConfiguration configuration = new DriverConfiguration();
        configuration.name = "kafka";
        configuration.driver = "kafka";
        configuration.driverClass = "com.example.Driver";
        assertThat(configuration.name).isEqualTo("kafka");
        assertThat(configuration.driver).isEqualTo("kafka");
        assertThat(configuration.driverClass).isEqualTo("com.example.Driver");
    }

    private static Worker minimalWorker() {
        return new Worker() {
            @Override
            public void initializeDriver(Path driverConfigFile) {}

            @Override
            public List<String> createTopics(TopicsInfo topicsInfo) {
                return List.of();
            }

            @Override
            public void createProducers(List<String> topics) {}

            @Override
            public void createConsumers(ConsumerAssignment consumerAssignment) {}

            @Override
            public void probeProducers() {}

            @Override
            public void startLoad(ProducerWorkAssignment producerWorkAssignment) {}

            @Override
            public void adjustPublishRate(double publishRate) {}

            @Override
            public void pauseConsumers() {}

            @Override
            public void resumeConsumers() {}

            @Override
            public CountersStats getCountersStats() {
                return new CountersStats();
            }

            @Override
            public PeriodStats getPeriodStats() {
                return new PeriodStats();
            }

            @Override
            public CumulativeLatencies getCumulativeLatencies() {
                return new CumulativeLatencies();
            }

            @Override
            public void resetStats() {}

            @Override
            public void stopAll() {}

            @Override
            public String id() {
                return "stub";
            }

            @Override
            public void close() {}
        };
    }
}
