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

class CountersStatsTest {

    @Test
    void roundTripsGoldenFixture() throws Exception {
        ObjectMapper mapper = ObjectMappers.DEFAULT.mapper();
        try (InputStream input =
                CountersStatsTest.class.getResourceAsStream(
                        "/golden/driver-protocol/counters-stats.json")) {
            String expected = new String(input.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
            CountersStats stats = mapper.readValue(expected, CountersStats.class);
            assertThat(stats).isEqualTo(new CountersStats(5000, 3, 4990, 4995, 4985, 2, 1));
            assertThat(mapper.readTree(mapper.writeValueAsString(stats)))
                    .isEqualTo(mapper.readTree(expected));
        }
    }

    @Test
    void plus() {
        CountersStats one = new CountersStats(1, 10, 100);
        CountersStats two = new CountersStats(2, 20, 200);

        CountersStats result = one.plus(two);
        assertThat(result)
                .satisfies(r -> {
                    assertThat(r.messagesSent()).isEqualTo(3);
                    assertThat(r.messageSendErrors()).isEqualTo(30);
                    assertThat(r.messagesReceived()).isEqualTo(300);
                });
    }

    @Test
    void zeroPlus() {
        CountersStats zero = new CountersStats();
        CountersStats two = new CountersStats(2, 20, 200);

        CountersStats result = zero.plus(two);
        assertThat(result)
                .satisfies(r -> {
                    assertThat(r.messagesSent()).isEqualTo(2);
                    assertThat(r.messageSendErrors()).isEqualTo(20);
                    assertThat(r.messagesReceived()).isEqualTo(200);
                });
    }

    @Test
    void minusComputesDelta() {
        CountersStats earlier = new CountersStats(10, 1, 8, 9, 7, 1, 0);
        CountersStats later = new CountersStats(25, 3, 21, 24, 20, 2, 1);

        assertThat(later.minus(earlier)).isEqualTo(new CountersStats(15, 2, 13, 15, 13, 1, 1));
    }
}
