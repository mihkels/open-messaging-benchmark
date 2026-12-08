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
package io.github.mihkels.omb.worker.commands;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.mihkels.omb.worker.jackson.ObjectMappers;
import java.util.List;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

class ProtocolCommandsTest {

    @Test
    void workerHealthBuildersAndSerialization() {
        WorkerHealth base = new WorkerHealth(false, WorkerHealth.DriverState.EXITED, 42, "boom");
        assertThat(base.clockMicros()).isNull();
        assertThat(base.runtime()).isNull();
        assertThat(base.client()).isNull();
        assertThat(base.withClockMicros(1234L).clockMicros()).isEqualTo(1234L);
        assertThat(base.withRuntime(WorkerHealth.JAVA_RUNTIME).runtime())
                .isEqualTo(WorkerHealth.JAVA_RUNTIME);
        assertThat(base.withoutError().lastError()).isNull();
        assertThat(WorkerHealth.RUNNING.driver()).isEqualTo(WorkerHealth.DriverState.RUNNING);

        WorkerHealth full =
                new WorkerHealth(
                        true,
                        WorkerHealth.DriverState.INITIALIZING,
                        null,
                        null,
                        999L,
                        "rust",
                        "librdkafka 2.16.0");
        ObjectMapper mapper = ObjectMappers.DEFAULT.mapper();
        String json = mapper.writeValueAsString(full);
        assertThat(mapper.readValue(json, WorkerHealth.class)).isEqualTo(full);
    }

    @Test
    void runContextRequiresRunId() {
        RunContext context = new RunContext("run-1", null);
        assertThat(context.runId()).isEqualTo("run-1");
        assertThat(context.workload()).isNull();

        assertThatThrownBy(() -> new RunContext(null, "w"))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("runId");
    }

    @Test
    void errorResponseValidatesKindAndMessage() {
        ErrorResponse response = new ErrorResponse(ErrorResponse.Kind.UNSUPPORTED, "not supported");
        assertThat(response.kind().wireValue()).isEqualTo("unsupported");

        assertThatThrownBy(() -> new ErrorResponse(null, "msg"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ErrorResponse(ErrorResponse.Kind.INTERNAL, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ErrorResponse(ErrorResponse.Kind.INVALID_REQUEST, "   "))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void consumerAssignmentDetectsSharedSubscriptions() {
        ConsumerAssignment distinct = new ConsumerAssignment();
        distinct.topicsSubscriptions =
                List.of(new TopicSubscription("t1", "s1"), new TopicSubscription("t1", "s2"));
        assertThat(distinct.hasSharedSubscriptions()).isFalse();

        ConsumerAssignment duplicated = new ConsumerAssignment();
        duplicated.topicsSubscriptions =
                List.of(new TopicSubscription("t1", "s1"), new TopicSubscription("t1", "s1"));
        assertThat(duplicated.hasSharedSubscriptions()).isTrue();

        ConsumerAssignment flagged = new ConsumerAssignment();
        flagged.sharedSubscriptions = true;
        assertThat(flagged.hasSharedSubscriptions()).isTrue();
    }

    @Test
    void topicSubscriptionAndTopicsInfoHoldFields() {
        TopicSubscription subscription = new TopicSubscription("orders", "sub-1");
        assertThat(subscription.toString()).contains("orders", "sub-1");

        TopicsInfo info = new TopicsInfo(3, 12);
        assertThat(info.numberOfTopics).isEqualTo(3);
        assertThat(info.numberOfPartitionsPerTopic).isEqualTo(12);
    }

    @Test
    void rebalanceRecordNormalizesPartitionsAndTagsMetadata() {
        RebalanceRecord record = new RebalanceRecord(null, 500L, null, "t", RebalanceKind.LOST, null);
        assertThat(record.partitions()).isEmpty();
        assertThat(record.withWorker("w-1").worker()).isEqualTo("w-1");
        assertThat(record.withPeriod(4).period()).isEqualTo(4);
    }

    @Test
    void driverInfoValidatesFieldsProtocolVersionsAndOptionalMetadata() {
        SdkInfo sdk = new SdkInfo("java", "0.7.0");
        DriverInfo preInit = new DriverInfo(DriverInfo.CURRENT_PROTOCOL_VERSION, sdk, "java");
        assertThat(preInit.client()).isNull();
        assertThat(preInit.capabilities()).isNull();
        assertThat(preInit.isProtocolSupported()).isTrue();
        assertThat(DriverInfo.supportsProtocolVersion(DriverInfo.MIN_SUPPORTED_PROTOCOL_VERSION))
                .isTrue();
        assertThat(DriverInfo.supportsProtocolVersion(0)).isFalse();
        assertThat(DriverInfo.supportsProtocolVersion(DriverInfo.CURRENT_PROTOCOL_VERSION + 1))
                .isFalse();

        DriverCapabilities capabilities = new DriverCapabilities(true, false, true);
        DriverInfo postInit =
                new DriverInfo(
                        DriverInfo.CURRENT_PROTOCOL_VERSION, sdk, "java", "kafka-clients 4.0.0", capabilities);
        ObjectMapper mapper = ObjectMappers.DEFAULT.mapper();

        JsonNode preJson = mapper.readTree(mapper.writeValueAsString(preInit));
        assertThat(preJson.has("client")).isFalse();
        assertThat(preJson.has("capabilities")).isFalse();
        assertThat(preJson.has("protocolSupported")).isFalse();
        assertThat(mapper.readValue(preJson.toString(), DriverInfo.class)).isEqualTo(preInit);

        String postJson = mapper.writeValueAsString(postInit);
        assertThat(mapper.readValue(postJson, DriverInfo.class)).isEqualTo(postInit);

        assertThatThrownBy(() -> new SdkInfo(null, "0.7.0"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SdkInfo("  ", "0.7.0"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SdkInfo("java", null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SdkInfo("java", "  "))
                .isInstanceOf(IllegalArgumentException.class);

        assertThatThrownBy(() -> new DriverInfo(0, sdk, "java"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new DriverInfo(1, null, "java"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new DriverInfo(1, sdk, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new DriverInfo(1, sdk, "  "))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new DriverInfo(1, sdk, "java", "  ", capabilities))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void driverCapabilitiesRequiresAllBooleanFieldsInJson() {
        ObjectMapper mapper = ObjectMappers.DEFAULT.mapper();
        DriverCapabilities allTrue =
                mapper.readValue(
                        """
                        {"headers":true,"partitionTelemetry":true,"sharedSubscriptions":true}
                        """,
                        DriverCapabilities.class);
        assertThat(allTrue).isEqualTo(new DriverCapabilities(true, true, true));

        DriverCapabilities allFalse =
                mapper.readValue(
                        """
                        {"headers":false,"partitionTelemetry":false,"sharedSubscriptions":false}
                        """,
                        DriverCapabilities.class);
        assertThat(allFalse).isEqualTo(new DriverCapabilities(false, false, false));

        for (String incomplete :
                List.of(
                        """
                        {"partitionTelemetry":true,"sharedSubscriptions":true}
                        """,
                        """
                        {"headers":true,"sharedSubscriptions":true}
                        """,
                        """
                        {"headers":true,"partitionTelemetry":true}
                        """)) {
            assertThatThrownBy(() -> mapper.readValue(incomplete, DriverCapabilities.class))
                    .isInstanceOf(Exception.class);
        }
    }
}
