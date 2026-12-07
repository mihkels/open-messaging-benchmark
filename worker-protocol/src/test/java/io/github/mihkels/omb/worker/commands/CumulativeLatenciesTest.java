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

import io.github.mihkels.omb.worker.jackson.ObjectMappers;
import java.io.InputStream;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

class CumulativeLatenciesTest {

    @Test
    void roundTripsGoldenFixture() throws Exception {
        ObjectMapper mapper = ObjectMappers.DEFAULT.mapper();
        try (InputStream input =
                CumulativeLatenciesTest.class.getResourceAsStream(
                        "/golden/driver-protocol/cumulative-latencies.json")) {
            String expected = new String(input.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
            CumulativeLatencies latencies = mapper.readValue(expected, CumulativeLatencies.class);
            assertThat(latencies.publishLatency.getTotalCount()).isEqualTo(1);
            assertThat(latencies.publishDelayLatency.getTotalCount()).isEqualTo(1);
            assertThat(latencies.publishScheduleLatency.getTotalCount()).isEqualTo(1);
            assertThat(latencies.endToEndLatency.getTotalCount()).isEqualTo(1);
            assertThat(mapper.readTree(mapper.writeValueAsString(latencies)))
                    .isEqualTo(mapper.readTree(expected));
        }
    }

    @Test
    void combinesCorrectedHistogramsWithoutChangingInputs() {
        CumulativeLatencies one = new CumulativeLatencies();
        CumulativeLatencies two = new CumulativeLatencies();
        one.publishScheduleLatency.recordValue(1_200);
        two.publishScheduleLatency.recordValue(100_000);
        CumulativeLatencies result = one.plus(two);
        assertThat(result.publishScheduleLatency.getTotalCount()).isEqualTo(2);
        assertThat(result.publishScheduleLatency.getValueAtPercentile(99))
                .isEqualTo(result.publishScheduleLatency.highestEquivalentValue(100_000));
        result.publishScheduleLatency.reset();
        assertThat(one.publishScheduleLatency.getTotalCount()).isEqualTo(1);
        assertThat(two.publishScheduleLatency.getTotalCount()).isEqualTo(1);
    }

    @Test
    void zeroPlus() {
        CumulativeLatencies one = new CumulativeLatencies();
        CumulativeLatencies two = new CumulativeLatencies();
        CumulativeLatencies result = one.plus(two);
        assertThat(result)
                .satisfies(r -> {
                    assertThat(r.publishLatency).isEqualTo(two.publishLatency);
                    assertThat(r.publishDelayLatency).isEqualTo(two.publishDelayLatency);
                    assertThat(r.endToEndLatency).isEqualTo(two.endToEndLatency);
                });
    }
}
