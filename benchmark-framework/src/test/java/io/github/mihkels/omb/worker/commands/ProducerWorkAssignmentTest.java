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

import io.github.mihkels.omb.utils.distributor.KeyDistribution;
import io.github.mihkels.omb.utils.distributor.KeyDistributorType;
import io.github.mihkels.omb.utils.payload.MessageHeaders;
import io.github.mihkels.omb.utils.payload.PayloadTemplates;
import io.github.mihkels.omb.worker.jackson.ObjectMappers;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

class ProducerWorkAssignmentTest {

    @Test
    void roundTripsGoldenFixtures() throws Exception {
        ObjectMapper mapper = ObjectMappers.DEFAULT.mapper();
        for (String name :
                List.of(
                        "producer-work-assignment.json",
                        "producer-work-assignment-uniform.json",
                        "producer-work-assignment-zero-weight.json")) {
            try (InputStream input =
                    ProducerWorkAssignmentTest.class.getResourceAsStream("/golden/driver-protocol/" + name)) {
                String expected = new String(input.readAllBytes(), StandardCharsets.UTF_8);
                ProducerWorkAssignment assignment =
                        mapper.readValue(expected, ProducerWorkAssignment.class);
                assertThat(mapper.readTree(mapper.writeValueAsString(assignment)))
                        .isEqualTo(mapper.readTree(expected));
            }
        }
    }

    @Test
    void copiesPayloadWeightsAndPreservesThemWhenChangingPublishRate() {
        int[] weights = {1, 3};
        ProducerWorkAssignment assignment =
                new ProducerWorkAssignment(
                        List.of(new byte[] {1}, new byte[] {2}), 10, KeyDistributorType.NO_KEY, weights);
        weights[0] = 9;

        assertThat(assignment.payloadWeights()).containsExactly(1, 3);
        assertThat(assignment.payloads().size()).isEqualTo(2);

        int[] returnedWeights = assignment.payloadWeights();
        returnedWeights[0] = 8;
        assertThat(assignment.withPublishRate(20).payloadWeights()).containsExactly(1, 3);
    }

    @Test
    void requiresOneWeightPerPayload() {
        List<byte[]> payloads = List.of(new byte[] {1});
        int[] weights = {1, 2};
        assertThatThrownBy(
                        () -> new ProducerWorkAssignment(payloads, 10, KeyDistributorType.NO_KEY, weights))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void equalityAndHashCodeUsePayloadAndWeightContents() {
        ProducerWorkAssignment assignment =
                new ProducerWorkAssignment(
                        List.of(new byte[] {1}, new byte[] {2}),
                        10,
                        KeyDistributorType.NO_KEY,
                        new int[] {1, 3});
        ProducerWorkAssignment same =
                new ProducerWorkAssignment(
                        List.of(new byte[] {1}, new byte[] {2}),
                        10,
                        KeyDistributorType.NO_KEY,
                        new int[] {1, 3});

        assertThat(assignment)
                .isEqualTo(same)
                .hasSameHashCodeAs(same)
                .isNotEqualTo("other")
                .isNotEqualTo(
                        new ProducerWorkAssignment(
                                List.of(new byte[] {1}, new byte[] {9}),
                                10,
                                KeyDistributorType.NO_KEY,
                                new int[] {1, 3}))
                .isNotEqualTo(
                        new ProducerWorkAssignment(
                                List.of(new byte[] {1}, new byte[] {2}),
                                10,
                                KeyDistributorType.NO_KEY,
                                new int[] {3, 1}))
                .isNotEqualTo(assignment.withPublishRate(20))
                .isNotEqualTo(
                        new ProducerWorkAssignment(
                                List.of(new byte[] {1}, new byte[] {2}),
                                10,
                                KeyDistributorType.RANDOM_NANO,
                                new int[] {1, 3}));
    }

    @Test
    void withPublishRateSharesThePayloadsWithoutCopying() {
        ProducerWorkAssignment assignment =
                new ProducerWorkAssignment(List.of(new byte[] {1}), 10, KeyDistributorType.NO_KEY);

        ProducerWorkAssignment changed = assignment.withPublishRate(20);

        assertThat(changed.publishRate()).isEqualTo(20);
        assertThat(changed.payloads()).isSameAs(assignment.payloads());
        assertThat(changed.payloadData().getFirst()).isSameAs(assignment.payloadData().getFirst());
    }

    @Test
    void toStringDescribesPayloadSizesInsteadOfArrayIdentities() {
        ProducerWorkAssignment assignment =
                new ProducerWorkAssignment(
                        List.of(new byte[] {1, 2, 3}), 10, KeyDistributorType.NO_KEY, new int[] {7});

        assertThat(assignment)
                .hasToString(
                        "ProducerWorkAssignment[payloads=1 templates, sizes [3], weights [7], publishRate=10.0, "
                                + "keyDistributorType=NO_KEY, keyDistribution=null, verifyDelivery=false, "
                                + "headers=null, partitionTelemetry=false]");
    }

    @Test
    void keepsTheWireFormat() {
        ProducerWorkAssignment weighted =
                new ProducerWorkAssignment(
                        List.of(new byte[] {0, 1, -1}, new byte[] {2, 3}),
                        123.5,
                        KeyDistributorType.NO_KEY,
                        new int[] {3, 1});
        ProducerWorkAssignment uniform =
                new ProducerWorkAssignment(List.of(new byte[] {7}), 10, KeyDistributorType.RANDOM_NANO);
        ObjectMapper mapper = ObjectMappers.DEFAULT.mapper();

        String weightedJson =
                "{\"payloadData\":[\"AAH/\",\"AgM=\"],\"publishRate\":123.5,"
                        + "\"keyDistributorType\":\"NO_KEY\",\"payloadWeights\":[3,1]}";
        String uniformJson =
                "{\"payloadData\":[\"Bw==\"],\"publishRate\":10.0,"
                        + "\"keyDistributorType\":\"RANDOM_NANO\",\"payloadWeights\":null}";
        assertThat(mapper.writeValueAsString(weighted)).isEqualTo(weightedJson);
        assertThat(mapper.writeValueAsString(uniform)).isEqualTo(uniformJson);
        assertThat(mapper.readValue(weightedJson, ProducerWorkAssignment.class)).isEqualTo(weighted);
        assertThat(mapper.readValue(uniformJson, ProducerWorkAssignment.class)).isEqualTo(uniform);
    }

    @Test
    void preservesZipfianParametersOnWireAndRateChange() {
        var config = new KeyDistribution(37, 1.2);
        var assignment =
                new ProducerWorkAssignment(
                        io.github.mihkels.omb.utils.payload.PayloadTemplates.of(List.of(new byte[] {1}), null),
                        10,
                        KeyDistributorType.ZIPFIAN,
                        config);
        ObjectMapper mapper = ObjectMappers.DEFAULT.mapper();
        String json = mapper.writeValueAsString(assignment);
        assertThat(json).contains("\"keyDistribution\":{\"keys\":37,\"exponent\":1.2}");
        assertThat(mapper.readValue(json, ProducerWorkAssignment.class)).isEqualTo(assignment);
        assertThat(assignment.withPublishRate(20).keyDistribution()).isEqualTo(config);
    }

    @Test
    void carriesHeadersOnWireAndRateChange() {
        var headers = new MessageHeaders(4, 64);
        var assignment =
                new ProducerWorkAssignment(
                        PayloadTemplates.of(List.of(new byte[] {1}), null),
                        10,
                        KeyDistributorType.NO_KEY,
                        null,
                        false,
                        headers);
        ObjectMapper mapper = ObjectMappers.DEFAULT.mapper();
        String json = mapper.writeValueAsString(assignment);
        assertThat(json).contains("\"headers\":{\"count\":4,\"valueSize\":64}");
        assertThat(mapper.readValue(json, ProducerWorkAssignment.class)).isEqualTo(assignment);
        assertThat(assignment.withPublishRate(20).headers()).isEqualTo(headers);
    }

    @Test
    void carriesVerifyDeliveryOnWireAndRateChange() {
        var assignment =
                new ProducerWorkAssignment(
                        io.github.mihkels.omb.utils.payload.PayloadTemplates.of(List.of(new byte[] {1}), null),
                        10,
                        KeyDistributorType.NO_KEY,
                        null,
                        true);
        ObjectMapper mapper = ObjectMappers.DEFAULT.mapper();
        String json = mapper.writeValueAsString(assignment);
        assertThat(json).endsWith(",\"verifyDelivery\":true}");
        assertThat(mapper.readValue(json, ProducerWorkAssignment.class)).isEqualTo(assignment);
        assertThat(assignment.withPublishRate(20).verifyDelivery()).isTrue();
    }

    @Test
    void readsCountersWithoutDeliveryFieldsFromOlderWorkers() {
        ObjectMapper mapper = ObjectMappers.DEFAULT.mapper();
        CountersStats old =
                mapper.readValue(
                        "{\"messagesSent\":3,\"messageSendErrors\":1,\"messagesReceived\":2}",
                        CountersStats.class);
        CountersStats verified = new CountersStats(3, 1, 2, 3, 2, 1, 1);

        assertThat(old).isEqualTo(new CountersStats(3, 1, 2));
        assertThat(mapper.readValue(mapper.writeValueAsString(verified), CountersStats.class))
                .isEqualTo(verified);
        assertThat(old.plus(verified)).isEqualTo(new CountersStats(6, 2, 4, 3, 2, 1, 1));
    }
}
