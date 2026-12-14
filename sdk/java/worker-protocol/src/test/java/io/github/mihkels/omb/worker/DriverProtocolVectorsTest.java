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

import io.github.mihkels.omb.worker.jackson.ObjectMappers;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.HdrHistogram.Histogram;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * Validates that every language-neutral vector file under {@code golden/driver-protocol/vectors/}
 * parses cleanly, follows the shared envelope shape, and cites real clause IDs defined in the
 * protocol reference docs.
 */
class DriverProtocolVectorsTest {
    private static final ObjectMapper JSON = ObjectMappers.DEFAULT.mapper();
    private static final Pattern CLAUSE_PATTERN =
            Pattern.compile("\\b(?:SEM|PROTO)-[A-Z]+-[0-9]+\\b");
    private static final List<String> EXPECTED_VECTORS =
            List.of(
                    "rate-limiter-slots.json",
                    "delivery-stamp.json",
                    "delivery-verifier.json",
                    "histogram-clamps.json",
                    "zipfian-weights.json",
                    "header-keys.json",
                    "payload-weights.json",
                    "topic-names.json");

    private static Path resolveRepoFile(String relativePath) {
        Path fromModule = Path.of("..", "..", "..").resolve(relativePath);
        return Files.exists(fromModule) ? fromModule : Path.of(relativePath);
    }

    private static Path resolveVectorsDir() {
        Path fromModule = Path.of("src", "test", "resources", "golden", "driver-protocol", "vectors");
        return Files.exists(fromModule)
                ? fromModule
                : Path.of(
                        "sdk",
                        "java",
                        "worker-protocol",
                        "src",
                        "test",
                        "resources",
                        "golden",
                        "driver-protocol",
                        "vectors");
    }

    private static Set<String> definedClauses() throws IOException {
        Set<String> clauses = new HashSet<>();
        for (String doc :
                List.of(
                        "docs/reference/driver-protocol.md", "docs/reference/driver-protocol-semantics.md")) {
            String markdown = Files.readString(resolveRepoFile(doc));
            Matcher matcher = CLAUSE_PATTERN.matcher(markdown);
            while (matcher.find()) {
                clauses.add(matcher.group());
            }
        }
        return clauses;
    }

    @Test
    void allExpectedVectorFilesExistAndDeclareValidClauses() throws IOException {
        Path dir = resolveVectorsDir();
        assertThat(dir).isDirectory();
        Set<String> knownClauses = definedClauses();
        assertThat(knownClauses).isNotEmpty();

        List<Path> files;
        try (Stream<Path> stream = Files.list(dir)) {
            files = stream.filter(p -> p.getFileName().toString().endsWith(".json")).sorted().toList();
        }
        assertThat(files.stream().map(p -> p.getFileName().toString()).toList())
                .containsExactlyInAnyOrderElementsOf(EXPECTED_VECTORS);

        for (Path file : files) {
            JsonNode root = JSON.readTree(file);
            assertThat(root.isObject()).as("%s must be a JSON object", file).isTrue();
            JsonNode clauseIds = root.get("clauseIds");
            assertThat(clauseIds).as("%s clauseIds", file).isNotNull();
            assertThat(clauseIds.isArray() && !clauseIds.isEmpty())
                    .as("%s clauseIds must be non-empty array", file)
                    .isTrue();
            for (JsonNode clause : clauseIds) {
                assertThat(clause.isString()).isTrue();
                assertThat(knownClauses)
                        .as("clause %s declared in %s", clause.asString(), file.getFileName())
                        .contains(clause.asString());
            }
            JsonNode description = root.get("description");
            assertThat(description != null && description.isString() && !description.asString().isBlank())
                    .as("%s description must be non-blank", file)
                    .isTrue();
            JsonNode cases = root.get("cases");
            assertThat(cases != null && cases.isArray() && !cases.isEmpty())
                    .as("%s cases must be non-empty array", file)
                    .isTrue();
        }
    }

    @Test
    void histogramClampVectorsDecodeAsCompressedHdrHistogramV2() throws Exception {
        Path file = resolveVectorsDir().resolve("histogram-clamps.json");
        JsonNode root = JSON.readTree(file);
        for (JsonNode testCase : root.path("cases")) {
            String base64 = testCase.path("expectedHdrHistogramV2Base64").asString();
            byte[] bytes = Base64.getDecoder().decode(base64);
            Histogram decoded =
                    Histogram.decodeFromCompressedByteBuffer(ByteBuffer.wrap(bytes), Long.MIN_VALUE);
            assertThat(decoded.getTotalCount())
                    .as("decoded totalCount for %s", testCase.path("name").asString())
                    .isEqualTo(testCase.path("expectedTotalCount").asLong());
            assertThat(decoded.getMinValue())
                    .as("decoded minValue for %s", testCase.path("name").asString())
                    .isEqualTo(testCase.path("expectedMinValue").asLong());
            assertThat(decoded.getMaxValue())
                    .as("decoded maxValue for %s", testCase.path("name").asString())
                    .isEqualTo(testCase.path("expectedMaxValue").asLong());
            assertThat(decoded.getNumberOfSignificantValueDigits())
                    .isEqualTo(testCase.path("significantDigits").asInt());
        }
    }
}
