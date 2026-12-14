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
package io.github.mihkels.omb.utils.distributor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.mihkels.omb.worker.jackson.ObjectMappers;
import org.junit.jupiter.api.Test;

class KeyDistributionTest {

    @Test
    void defaultsWhenNullAndPreservesProvidedInstance() {
        KeyDistribution custom = new KeyDistribution(128, 0.75);
        assertThat(KeyDistribution.orDefault(null)).isEqualTo(KeyDistribution.DEFAULT);
        assertThat(KeyDistribution.orDefault(custom)).isSameAs(custom);
    }

    @Test
    void rejectsInvalidParameters() {
        assertThatThrownBy(() -> new KeyDistribution(0, 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new KeyDistribution(KeyDistribution.MAX_KEYS + 1, 1))
                .isInstanceOf(IllegalArgumentException.class);
        for (double exponent : new double[] {-1, Double.NaN, Double.POSITIVE_INFINITY}) {
            assertThatThrownBy(() -> new KeyDistribution(10, exponent))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void roundTripsJsonAndRejectsIncompleteJson() {
        var mapper = ObjectMappers.DEFAULT.mapper();
        KeyDistribution valid = new KeyDistribution(256, 1.1);
        String json = mapper.writeValueAsString(valid);
        assertThat(mapper.readValue(json, KeyDistribution.class)).isEqualTo(valid);

        for (String invalidJson :
                new String[] {"{\"keys\":10}", "{\"exponent\":0.9}", "{\"keys\":10,\"exponent\":null}"}) {
            assertThatThrownBy(() -> mapper.readValue(invalidJson, KeyDistribution.class))
                    .hasRootCauseInstanceOf(IllegalArgumentException.class)
                    .hasRootCauseMessage("Zipfian keyDistribution requires keys and exponent");
        }
    }
}
