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
package io.github.mihkels.omb.conformance;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class ProtocolResponseValidatorTest {
    private final ProtocolResponseValidator validator = ProtocolResponseValidator.bundled();

    @Test
    void acceptsValidDriverInfoAndErrorResponsesAndEmptyBodies() {
        String preInit =
                """
                {"protocolVersion":1,"sdk":{"language":"java","version":"0.6.0"},"runtime":"java"}
                """;
        assertThat(validator.validateResponse("/info", "GET", 200, preInit)).isEmpty();
        assertThat(validator.validateResponse("/initialize-driver", "POST", 200, "")).isEmpty();
        assertThat(
                        validator.validateResponse(
                                "/start-load",
                                "POST",
                                400,
                                "{\"kind\":\"invalid_request\",\"message\":\"bad input\"}"))
                .isEmpty();
    }

    @Test
    void rejectsSchemaViolationsNonEmptyEmptyBodiesAndUnknownOperations() {
        assertThat(
                        validator.validateResponse(
                                "/info", "GET", 200, "{\"protocolVersion\":0,\"sdk\":{\"language\":\"java\"}}"))
                .isNotEmpty();
        assertThat(validator.validateResponse("/initialize-driver", "POST", 200, "unexpected"))
                .isNotEmpty();
        assertThat(validator.validateResponse("/unknown", "GET", 200, "{}")).isNotEmpty();
        assertThat(validator.validateResponse("/info", "GET", 500, "{}")).isNotEmpty();
        assertThat(validator.validateResponse("/counters-stats", "GET", 200, "{not-json")).isNotEmpty();
        assertThat(validator.validateSchemaJson("UnknownSchema", "{}")).isNotEmpty();
    }
}
