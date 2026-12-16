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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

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

    @Test
    void checksResponseMediaTypeAgainstTheOperation() {
        String counters =
                "{\"messagesSent\":0,\"messageSendErrors\":0,\"messagesReceived\":0,"
                        + "\"verifiedSent\":0,\"delivered\":0,\"duplicated\":0,\"outOfOrder\":0}";
        assertThat(
                        validator.validateResponse(
                                "/counters-stats", "GET", 200, "application/json; charset=UTF-8", counters))
                .isEmpty();
        assertThat(validator.validateResponse("/counters-stats", "GET", 200, "text/plain", counters))
                .singleElement()
                .asString()
                .contains("Content-Type 'text/plain'");
        assertThat(validator.validateResponse("/counters-stats", "GET", 200, null, counters))
                .isNotEmpty();
        assertThat(validator.validateResponse("/info", "GET", 401, "text/plain; charset=utf-8", "no"))
                .isEmpty();
        assertThat(validator.validateResponse("/initialize-driver", "POST", 200, null, "")).isEmpty();
        assertThat(validator.validateResponse("/metrics", "GET", 200, "application/json", ""))
                .singleElement()
                .asString()
                .contains("Content-Type 'application/json'");
        assertThat(validator.operations())
                .contains(
                        new ProtocolResponseValidator.Operation("GET", "/metrics"),
                        new ProtocolResponseValidator.Operation("POST", "/stop-all"));
    }

    @Test
    void reportsInvalidJsonForNamedSchemas() {
        assertThat(validator.validateSchemaJson("DriverInfo", "{not-json"))
                .singleElement()
                .asString()
                .startsWith("Invalid JSON for DriverInfo");
    }

    @Test
    void validatesInlineResponseSchemasFromASpecificationFile(@TempDir Path tempDir)
            throws IOException {
        Path spec = tempDir.resolve("spec.yaml");
        Files.writeString(
                spec,
                """
                openapi: 3.1.0
                paths:
                  /inline:
                    get:
                      responses:
                        '200':
                          content:
                            application/json:
                              schema:
                                type: object
                                required: [count]
                                properties:
                                  count:
                                    type: integer
                                  error:
                                    $ref: '#/components/schemas/Error'
                  /mixed:
                    get:
                      responses:
                        '200':
                          content:
                            text/plain:
                              schema:
                                type: string
                            application/json:
                              schema:
                                type: object
                                required: [count]
                  /refplus:
                    get:
                      responses:
                        '200':
                          content:
                            application/json:
                              schema:
                                $ref: '#/components/schemas/Error'
                                required: [code]
                  /never:
                    get:
                      responses:
                        '200':
                          content:
                            application/json:
                              schema: false
                components:
                  schemas:
                    Error:
                      type: object
                      required: [message]
                      properties:
                        message:
                          type: string
                """);
        ProtocolResponseValidator custom = ProtocolResponseValidator.fromPath(spec);

        assertThat(custom.validateResponse("/inline", "GET", 200, "{\"count\":1}")).isEmpty();
        assertThat(custom.validateResponse("/inline", "GET", 200, "{\"count\":\"x\"}"))
                .singleElement()
                .asString()
                .startsWith("GET /inline: ");
        assertThat(custom.validateResponse("/inline", "GET", 200, "{\"count\":1,\"error\":{}}"))
                .isNotEmpty();
        assertThat(custom.validateResponse("/inline", "GET", 200, "{oops")).isNotEmpty();
        assertThat(custom.validateResponse("/mixed", "GET", 200, "text/plain", "ready")).isEmpty();
        assertThat(custom.validateResponse("/refplus", "GET", 200, "{\"message\":\"m\"}")).isNotEmpty();
        assertThat(custom.validateResponse("/refplus", "GET", 200, "{\"message\":\"m\",\"code\":1}"))
                .isEmpty();
        assertThat(custom.validateResponse("/never", "GET", 200, "{}")).isNotEmpty();
        assertThat(custom.validateResponse("/mixed", "GET", 200, "application/json", "{}"))
                .isNotEmpty();
    }

    @Test
    void fromPathFailsForAMissingFile(@TempDir Path tempDir) {
        assertThatThrownBy(
                        () -> ProtocolResponseValidator.fromPath(tempDir.resolve("missing.yaml")))
                .isInstanceOf(IOException.class);
    }
}
