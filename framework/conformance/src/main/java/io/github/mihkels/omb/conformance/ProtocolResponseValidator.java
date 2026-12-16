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

import com.networknt.schema.Error;
import com.networknt.schema.Schema;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import io.github.mihkels.omb.worker.jackson.ObjectMappers;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.jspecify.annotations.Nullable;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;
import tools.jackson.dataformat.yaml.YAMLMapper;

/**
 * Validates live driver HTTP responses and OpenAPI schema instances against {@code
 * docs/reference/driver-protocol.yaml}.
 */
public final class ProtocolResponseValidator {
    private static final String SPEC_RESOURCE =
            "/io/github/mihkels/omb/conformance/driver-protocol.yaml";
    private static final String DRAFT_2020_12 = "https://json-schema.org/draft/2020-12/schema";
    private static final String COMPONENT_PREFIX = "#/components/schemas/";

    private static final ObjectMapper YAML = YAMLMapper.builder().build();
    private static final ObjectMapper JSON = ObjectMappers.DEFAULT.mapper();
    private static final SchemaRegistry REGISTRY =
            SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12);

    private final JsonNode spec;
    private final JsonNode schemas;
    private final JsonNode defsNode;
    private final Map<String, Schema> compiledSchemas = new ConcurrentHashMap<>();

    private ProtocolResponseValidator(JsonNode spec) {
        this.spec = spec;
        this.schemas = spec.path("components").path("schemas");
        String defsJson = schemas.toString().replace(COMPONENT_PREFIX, "#/$defs/");
        try {
            this.defsNode = JSON.readTree(defsJson);
        } catch (JacksonException e) {
            throw new IllegalStateException("Failed to rewrite OpenAPI component schema references", e);
        }
    }

    /**
     * Loads the bundled {@code driver-protocol.yaml} specification from classpath resources.
     *
     * @return the validator
     */
    public static ProtocolResponseValidator bundled() {
        try (InputStream input = ProtocolResponseValidator.class.getResourceAsStream(SPEC_RESOURCE)) {
            if (input == null) {
                throw new IllegalStateException(
                        "Bundled OpenAPI specification is missing from classpath: " + SPEC_RESOURCE);
            }
            return fromStream(input);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read bundled OpenAPI specification", e);
        }
    }

    /**
     * Loads a specification from a YAML file path.
     *
     * @param specPath path to {@code driver-protocol.yaml}
     * @return the validator
     * @throws IOException if the file cannot be read
     */
    public static ProtocolResponseValidator fromPath(Path specPath) throws IOException {
        try (InputStream input = Files.newInputStream(specPath)) {
            return fromStream(input);
        }
    }

    /**
     * Loads a specification from an input stream.
     *
     * @param input YAML input stream
     * @return the validator
     */
    public static ProtocolResponseValidator fromStream(InputStream input) {
        return new ProtocolResponseValidator(YAML.readTree(input));
    }

    /**
     * Validates a live HTTP response body against the OpenAPI operation definition.
     *
     * @param path endpoint path such as {@code "/info"}
     * @param method HTTP method such as {@code "GET"} or {@code "POST"}
     * @param statusCode HTTP response status code
     * @param body raw response body (empty string when absent)
     * @return list of schema or contract violations (empty when valid)
     */
    public List<String> validateResponse(String path, String method, int statusCode, String body) {
        return validateResponse(path, method, statusCode, body, null, false);
    }

    /**
     * Validates a live HTTP response, including its {@code Content-Type} against the media types the
     * OpenAPI operation declares for that status. Media type parameters such as {@code charset} are
     * ignored.
     *
     * @param path endpoint path such as {@code "/info"}
     * @param method HTTP method such as {@code "GET"} or {@code "POST"}
     * @param statusCode HTTP response status code
     * @param contentType response {@code Content-Type} header, or {@code null} when absent
     * @param body raw response body (empty string when absent)
     * @return list of schema or contract violations (empty when valid)
     */
    public List<String> validateResponse(
            String path, String method, int statusCode, @Nullable String contentType, String body) {
        return validateResponse(path, method, statusCode, body, contentType, true);
    }

    /**
     * Lists every operation the specification declares.
     *
     * @return operations in specification order
     */
    List<Operation> operations() {
        List<Operation> operations = new ArrayList<>();
        for (var path : spec.path("paths").properties()) {
            for (String method : path.getValue().propertyNames()) {
                operations.add(new Operation(method.toUpperCase(Locale.ROOT), path.getKey()));
            }
        }
        return operations;
    }

    /**
     * An HTTP method and path the specification declares.
     *
     * @param method upper-case HTTP method
     * @param path endpoint path
     */
    record Operation(String method, String path) {}

    private List<String> validateResponse(
            String path,
            String method,
            int statusCode,
            String body,
            @Nullable String contentType,
            boolean checkMediaType) {
        JsonNode operation = spec.path("paths").path(path).path(method.toLowerCase(Locale.ROOT));
        if (operation.isMissingNode()) {
            return List.of("Unknown OpenAPI operation " + method + " " + path);
        }
        String statusKey = Integer.toString(statusCode);
        JsonNode response = resolveResponse(operation.path("responses").path(statusKey));
        if (response.isMissingNode()) {
            return List.of("Undocumented status " + statusCode + " for " + method + " " + path);
        }
        JsonNode content = response.path("content");
        if (content.isMissingNode() || content.isEmpty()) {
            if (!body.isEmpty()) {
                return List.of(
                        method + " " + path + " (" + statusCode + ") must return empty body, got: " + body);
            }
            return List.of();
        }
        String media = "application/json";
        // A declared Content-Type is checked even on an empty body; only a missing one is let through
        // when there is nothing to describe
        if (checkMediaType && (contentType != null || !body.isEmpty())) {
            media =
                    contentType == null ? "" : contentType.split(";", 2)[0].trim().toLowerCase(Locale.ROOT);
            if (!content.has(media)) {
                return List.of(
                        method
                                + " "
                                + path
                                + " ("
                                + statusCode
                                + ") returned Content-Type '"
                                + contentType
                                + "', expected one of "
                                + content.propertyNames());
            }
        }
        // Validate against the schema of the media type the response selected, not always JSON
        JsonNode selected = content.get(media);
        if (selected != null && "application/json".equals(media)) {
            JsonNode document;
            try {
                document = JSON.readTree(body);
            } catch (JacksonException e) {
                return List.of(
                        method
                                + " "
                                + path
                                + " ("
                                + statusCode
                                + ") returned invalid JSON: "
                                + e.getOriginalMessage());
            }
            return validateSchemaNode(selected.path("schema"), document, method + " " + path);
        }
        return List.of();
    }

    /**
     * Validates a JSON document against a named component schema.
     *
     * @param schemaName schema name under {@code components.schemas}
     * @param document JSON document to validate
     * @return list of violations (empty when valid)
     */
    public List<String> validateSchema(String schemaName, JsonNode document) {
        if (!schemas.has(schemaName)) {
            return List.of("Unknown component schema: " + schemaName);
        }
        Schema compiled = compiledSchemas.computeIfAbsent(schemaName, this::compileComponentSchema);
        List<String> errors = new ArrayList<>();
        for (Error error : compiled.validate(document)) {
            String loc = error.getInstanceLocation().toString();
            errors.add(loc.isEmpty() ? error.getMessage() : loc + ": " + error.getMessage());
        }
        return errors;
    }

    /**
     * Validates a JSON string against a named component schema.
     *
     * @param schemaName schema name under {@code components.schemas}
     * @param json raw JSON string
     * @return list of violations (empty when valid)
     */
    public List<String> validateSchemaJson(String schemaName, String json) {
        try {
            return validateSchema(schemaName, JSON.readTree(json));
        } catch (JacksonException e) {
            return List.of("Invalid JSON for " + schemaName + ": " + e.getOriginalMessage());
        }
    }

    private List<String> validateSchemaNode(
            JsonNode schemaNode, JsonNode document, String operationContext) {
        // OpenAPI 3.1 allows boolean schemas: true accepts and false rejects every instance
        if (schemaNode.isBoolean()) {
            return schemaNode.asBoolean()
                    ? List.of()
                    : List.of(operationContext + ": schema false rejects every response");
        }
        JsonNode ref = schemaNode.get("$ref");
        // The named-schema shortcut only applies to a bare $ref; sibling keywords need the full schema
        if (ref != null
                && schemaNode.size() == 1
                && ref.isString()
                && ref.asString().startsWith(COMPONENT_PREFIX)) {
            String schemaName = ref.asString().substring(COMPONENT_PREFIX.length());
            return validateSchema(schemaName, document);
        }
        ObjectNode root = JSON.createObjectNode();
        root.put("$schema", DRAFT_2020_12);
        String rewritten = schemaNode.toString().replace(COMPONENT_PREFIX, "#/$defs/");
        try {
            JsonNode inline = JSON.readTree(rewritten);
            if (inline.isObject()) {
                root.setAll((ObjectNode) inline);
            }
            root.set("$defs", defsNode);
            Schema schema = REGISTRY.getSchema(root);
            List<String> errors = new ArrayList<>();
            for (Error error : schema.validate(document)) {
                errors.add(operationContext + ": " + error.getMessage());
            }
            return errors;
        } catch (JacksonException e) {
            return List.of("Failed to validate inline schema for " + operationContext + ": " + e);
        }
    }

    private Schema compileComponentSchema(String schemaName) {
        ObjectNode root = JSON.createObjectNode();
        root.put("$schema", DRAFT_2020_12);
        root.put("$ref", "#/$defs/" + schemaName);
        root.set("$defs", defsNode);
        return REGISTRY.getSchema(root);
    }

    private JsonNode resolveResponse(JsonNode response) {
        @Nullable JsonNode ref = response.get("$ref");
        if (ref != null && ref.isString() && ref.asString().startsWith("#/")) {
            return spec.at(ref.asString().substring(1));
        }
        return response;
    }
}
