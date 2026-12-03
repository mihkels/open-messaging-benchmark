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

import com.networknt.schema.Error;
import com.networknt.schema.Schema;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import io.github.mihkels.omb.worker.commands.ConsumerAssignment;
import io.github.mihkels.omb.worker.commands.CountersStats;
import io.github.mihkels.omb.worker.commands.CumulativeLatencies;
import io.github.mihkels.omb.worker.commands.PeriodStats;
import io.github.mihkels.omb.worker.commands.ProducerWorkAssignment;
import io.github.mihkels.omb.worker.commands.RunPhase;
import io.github.mihkels.omb.worker.commands.TopicsInfo;
import io.github.mihkels.omb.worker.jackson.ObjectMappers;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;
import tools.jackson.dataformat.yaml.YAMLMapper;

/**
 * Checks that docs/reference/driver-protocol.yaml is valid OpenAPI 3.1, documents every child
 * endpoint, and matches both the golden JSON fixtures and the Java protocol records.
 */
class DriverProtocolSpecTest {
    private static final Path SPEC_PATH = Path.of("..", "docs", "reference", "driver-protocol.yaml");
    private static final String GOLDEN_DIR = "/golden/driver-protocol/";
    private static final String DRAFT_2020_12 = "https://json-schema.org/draft/2020-12/schema";
    private static final Set<String> HTTP_METHODS =
            Set.of("get", "put", "post", "delete", "options", "head", "patch", "trace");
    private static final ObjectMapper YAML = YAMLMapper.builder().build();
    private static final ObjectMapper JSON = ObjectMappers.DEFAULT.mapper();
    private static final SchemaRegistry REGISTRY =
            SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12);

    private static JsonNode spec;
    private static JsonNode schemas;

    @BeforeAll
    static void loadSpec() throws IOException {
        try (InputStream input = Files.newInputStream(SPEC_PATH)) {
            spec = YAML.readTree(input);
        }
        schemas = spec.path("components").path("schemas");
    }

    @Test
    void specDocumentsOpenApiVersionAndEveryChildEndpoint() {
        assertThat(validateOpenApiStructure(spec)).isEmpty();

        Map<String, String> expectedEndpoints =
                Map.ofEntries(
                        Map.entry("/info", "get"),
                        Map.entry("/initialize-driver", "post"),
                        Map.entry("/set-phase", "post"),
                        Map.entry("/create-topics", "post"),
                        Map.entry("/create-producers", "post"),
                        Map.entry("/probe-producers", "post"),
                        Map.entry("/create-consumers", "post"),
                        Map.entry("/pause-consumers", "post"),
                        Map.entry("/resume-consumers", "post"),
                        Map.entry("/start-load", "post"),
                        Map.entry("/adjust-publish-rate", "post"),
                        Map.entry("/stop-all", "post"),
                        Map.entry("/period-stats", "get"),
                        Map.entry("/cumulative-latencies", "get"),
                        Map.entry("/counters-stats", "get"),
                        Map.entry("/reset-stats", "post"),
                        Map.entry("/metrics", "get"));

        JsonNode paths = spec.path("paths");
        assertThat(paths.propertyNames())
                .containsExactlyInAnyOrderElementsOf(expectedEndpoints.keySet());
        expectedEndpoints.forEach((path, method) ->
                assertThat(paths.path(path).has(method)).as("endpoint %s %s", method, path).isTrue());
    }

    @Test
    void openApiValidatorRejectsMissingInfo() {
        ObjectNode invalidSpec = ((ObjectNode) spec).deepCopy();
        invalidSpec.remove("info");
        assertThat(validateOpenApiStructure(invalidSpec)).anyMatch(error -> error.contains("info"));
    }

    @ParameterizedTest
    @CsvSource({
        "driver-info-pre-init.json, DriverInfo",
        "driver-info-post-init.json, DriverInfo",
        "error-response.json, ErrorResponse",
        "topics-info.json, TopicsInfo",
        "topics-response.json, TopicList",
        "create-producers.json, TopicList",
        "consumer-assignment.json, ConsumerAssignment",
        "producer-work-assignment.json, ProducerWorkAssignment",
        "producer-work-assignment-uniform.json, ProducerWorkAssignment",
        "producer-work-assignment-zero-weight.json, ProducerWorkAssignment",
        "adjust-publish-rate.json, PublishRate",
        "run-phase.json, RunPhase",
        "counters-stats.json, CountersStats",
        "histogram-v2.json, HdrHistogramBase64",
        "period-stats.json, PeriodStats",
        "period-stats-minimal.json, PeriodStats",
        "period-stats-no-gc.json, PeriodStats",
        "cumulative-latencies.json, CumulativeLatencies"
    })
    void goldenFixtureMatchesOpenApiSchema(String fixture, String schemaName) throws IOException {
        JsonNode document = loadFixture(fixture);
        List<String> violations = validate(schemaName, document);
        assertThat(violations).as("schema %s violations for %s", schemaName, fixture).isEmpty();
    }

    @Test
    void javaRecordsRoundTripGoldenFixtures() throws IOException {
        assertRoundTrip("topics-info.json", TopicsInfo.class);
        assertRoundTrip("topics-response.json", new TypeReference<List<String>>() {});
        assertRoundTrip("create-producers.json", new TypeReference<List<String>>() {});
        assertRoundTrip("consumer-assignment.json", ConsumerAssignment.class);
        assertRoundTrip("producer-work-assignment.json", ProducerWorkAssignment.class);
        assertRoundTrip("producer-work-assignment-uniform.json", ProducerWorkAssignment.class);
        assertRoundTrip("producer-work-assignment-zero-weight.json", ProducerWorkAssignment.class);
        assertRoundTrip("adjust-publish-rate.json", Double.class);
        assertRoundTrip("run-phase.json", RunPhase.class);
        assertRoundTrip("counters-stats.json", CountersStats.class);
        assertRoundTrip("period-stats.json", PeriodStats.class);
        assertRoundTrip("period-stats-minimal.json", PeriodStats.class);
        assertRoundTrip("cumulative-latencies.json", CumulativeLatencies.class);
    }

    @Test
    void schemasRejectMalformedPayloads() throws IOException {
        ObjectNode badError = (ObjectNode) loadFixture("error-response.json");
        badError.put("kind", "unknown");
        assertThat(validate("ErrorResponse", badError)).isNotEmpty();

        ObjectNode badTopics = (ObjectNode) loadFixture("topics-info.json");
        badTopics.put("unexpected", 1);
        assertThat(validate("TopicsInfo", badTopics)).isNotEmpty();

        ObjectNode badInfo = (ObjectNode) loadFixture("driver-info-pre-init.json");
        badInfo.remove("protocolVersion");
        assertThat(validate("DriverInfo", badInfo)).isNotEmpty();

        assertThat(validate("RunPhase", JSON.readTree("\"LUNCH\""))).isNotEmpty();

        ObjectNode badCounters = (ObjectNode) loadFixture("counters-stats.json");
        badCounters.put("messagesSent", -1);
        assertThat(validate("CountersStats", badCounters)).isNotEmpty();

        assertThat(validate("HdrHistogramBase64", JSON.readTree("\"not base64!\""))).isNotEmpty();

        ObjectNode badLoad = (ObjectNode) loadFixture("period-stats.json");
        ((ObjectNode) badLoad.get("load")).put("cpu", 1.5);
        assertThat(validate("PeriodStats", badLoad)).isNotEmpty();

        ObjectNode allZeroWeights = (ObjectNode) loadFixture("producer-work-assignment.json");
        ArrayNode zeros = allZeroWeights.putArray("payloadWeights");
        zeros.add(0);
        zeros.add(0);
        assertThat(validate("ProducerWorkAssignment", allZeroWeights)).isNotEmpty();

        ObjectNode negativeWeight = (ObjectNode) loadFixture("producer-work-assignment.json");
        ArrayNode neg = negativeWeight.putArray("payloadWeights");
        neg.add(-1);
        neg.add(2);
        assertThat(validate("ProducerWorkAssignment", negativeWeight)).isNotEmpty();
    }

    private static List<String> validateOpenApiStructure(JsonNode document) {
        List<String> errors = new ArrayList<>();
        if (!"3.1.0".equals(document.path("openapi").asString())) {
            errors.add("openapi must be 3.1.0");
        }
        if (!DRAFT_2020_12.equals(document.path("jsonSchemaDialect").asString())) {
            errors.add("jsonSchemaDialect must be " + DRAFT_2020_12);
        }
        JsonNode info = document.path("info");
        if (!info.isObject()
                || info.path("title").asString().isBlank()
                || info.path("version").asString().isBlank()) {
            errors.add("info.title and info.version are required");
        }
        validateServersAndSecurity(document, errors);
        validatePaths(document.path("paths"), errors);
        validateRefs(document, document, "", errors);
        validateComponentSchemas(document.path("components").path("schemas"), errors);
        return errors;
    }

    private static void validateServersAndSecurity(JsonNode document, List<String> errors) {
        JsonNode servers = document.path("servers");
        if (!servers.isArray() || servers.isEmpty()) {
            errors.add("servers must be a non-empty array");
        } else {
            for (JsonNode server : servers) {
                if (server.path("url").asString().isBlank()) {
                    errors.add("every server entry requires url");
                }
            }
        }
        JsonNode schemes = document.path("components").path("securitySchemes");
        JsonNode security = document.path("security");
        if (!security.isArray() || security.isEmpty()) {
            errors.add("security must be a non-empty array");
        } else {
            for (JsonNode requirement : security) {
                requirement
                        .propertyNames()
                        .forEach(name -> {
                            if (!schemes.has(name)) {
                                errors.add("security references undefined scheme " + name);
                            }
                        });
            }
        }
    }

    private static void validatePaths(JsonNode paths, List<String> errors) {
        if (!paths.isObject() || paths.isEmpty()) {
            errors.add("paths must be a non-empty object");
            return;
        }
        paths
                .properties()
                .forEach(pathEntry -> {
                    String path = pathEntry.getKey();
                    JsonNode pathItem = pathEntry.getValue();
                    int operations = 0;
                    for (Map.Entry<String, JsonNode> member : pathItem.properties()) {
                        if (HTTP_METHODS.contains(member.getKey())) {
                            operations++;
                            JsonNode responses = member.getValue().path("responses");
                            if (!responses.isObject() || responses.isEmpty()) {
                                errors.add(member.getKey() + " " + path + " must define responses");
                            }
                        }
                    }
                    if (operations == 0) {
                        errors.add("path " + path + " defines no HTTP operations");
                    }
                });
    }

    private static void validateRefs(
            JsonNode root, JsonNode node, String location, List<String> errors) {
        if (node.isObject()) {
            JsonNode ref = node.get("$ref");
            if (ref != null && ref.isString()) {
                String pointer = ref.asString();
                if (!pointer.startsWith("#/")) {
                    errors.add("non-local $ref at " + location + ": " + pointer);
                } else if (root.at(pointer.substring(1)).isMissingNode()) {
                    errors.add("unresolved $ref at " + location + ": " + pointer);
                }
            }
            node.properties()
                    .forEach(entry ->
                            validateRefs(root, entry.getValue(), location + "/" + entry.getKey(), errors));
        } else if (node.isArray()) {
            for (int i = 0; i < node.size(); i++) {
                validateRefs(root, node.get(i), location + "[" + i + "]", errors);
            }
        }
    }

    private static void validateComponentSchemas(JsonNode componentSchemas, List<String> errors) {
        if (!componentSchemas.isObject() || componentSchemas.isEmpty()) {
            errors.add("components.schemas must be a non-empty object");
            return;
        }
        ObjectNode metaRef = JSON.createObjectNode();
        metaRef.put("$schema", DRAFT_2020_12);
        metaRef.put("$ref", DRAFT_2020_12);
        Schema metaSchema = REGISTRY.getSchema(metaRef);
        componentSchemas
                .properties()
                .forEach(entry -> {
                    for (Error error : metaSchema.validate(entry.getValue())) {
                        errors.add("component schema " + entry.getKey() + ": " + error.getMessage());
                    }
                });
    }

    private static <T> void assertRoundTrip(String fixture, Class<T> type) throws IOException {
        JsonNode expected = loadFixture(fixture);
        T value = JSON.readValue(expected.toString(), type);
        JsonNode reserialized = JSON.readTree(JSON.writeValueAsString(value));
        assertThat(reserialized).as("round-trip for %s", fixture).isEqualTo(expected);
    }

    private static <T> void assertRoundTrip(String fixture, TypeReference<T> type)
            throws IOException {
        JsonNode expected = loadFixture(fixture);
        T value = JSON.readValue(expected.toString(), type);
        JsonNode reserialized = JSON.readTree(JSON.writeValueAsString(value));
        assertThat(reserialized).as("round-trip for %s", fixture).isEqualTo(expected);
    }

    private static JsonNode loadFixture(String name) throws IOException {
        try (InputStream input = DriverProtocolSpecTest.class.getResourceAsStream(GOLDEN_DIR + name)) {
            assertThat(input).as("missing fixture %s", name).isNotNull();
            return JSON.readTree(input);
        }
    }

    private static List<String> validate(String schemaName, JsonNode document) throws IOException {
        String defsJson = schemas.toString().replace("#/components/schemas/", "#/$defs/");
        ObjectNode root = JSON.createObjectNode();
        root.put("$schema", "https://json-schema.org/draft/2020-12/schema");
        root.put("$ref", "#/$defs/" + schemaName);
        root.set("$defs", JSON.readTree(defsJson));
        Schema schema = REGISTRY.getSchema(root);
        return schema.validate(document).stream().map(Error::getMessage).toList();
    }
}
