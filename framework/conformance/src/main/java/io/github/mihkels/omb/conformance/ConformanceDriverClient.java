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

import io.github.mihkels.omb.worker.commands.ConsumerAssignment;
import io.github.mihkels.omb.worker.commands.CountersStats;
import io.github.mihkels.omb.worker.commands.CumulativeLatencies;
import io.github.mihkels.omb.worker.commands.DriverInfo;
import io.github.mihkels.omb.worker.commands.ErrorResponse;
import io.github.mihkels.omb.worker.commands.PeriodStats;
import io.github.mihkels.omb.worker.commands.ProducerWorkAssignment;
import io.github.mihkels.omb.worker.commands.RunPhase;
import io.github.mihkels.omb.worker.commands.TopicsInfo;
import io.github.mihkels.omb.worker.jackson.ObjectMappers;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import java.util.regex.Pattern;
import org.jspecify.annotations.Nullable;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

/**
 * HTTP/1.1 client for the driver process protocol that validates every response against the OpenAPI
 * 3.1 specification.
 */
final class ConformanceDriverClient implements AutoCloseable {
    static final String JSON_CONTENT_TYPE = "application/json";
    static final String YAML_CONTENT_TYPE = "application/yaml";
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(30);
    private static final Duration STOP_TIMEOUT = Duration.ofSeconds(60);
    private static final ObjectMapper MAPPER = ObjectMappers.DEFAULT.mapper();
    private static final Pattern EXCEPTION_CLASS_LEAK =
            Pattern.compile(
                    "\\b(?:java\\.|javax\\.|io\\.github\\.mihkels\\.omb\\.|tools\\.jackson\\.)"
                            + "[A-Za-z0-9_.$]+|\\b\\w+(?:Exception|Error)\\b:");

    private final HttpClient httpClient;
    private final String baseUrl;
    private final String token;
    private final ProtocolResponseValidator validator;

    // Far above any protocol response, so only a runaway body trips it
    static final long MAX_RESPONSE_BYTES = 16L * 1024 * 1024;

    ConformanceDriverClient(String baseUrl, String token, ProtocolResponseValidator validator) {
        this.httpClient =
                HttpClient.newBuilder()
                        .version(HttpClient.Version.HTTP_1_1)
                        .connectTimeout(Duration.ofSeconds(10))
                        .build();
        this.baseUrl = baseUrl;
        this.token = token;
        this.validator = validator;
    }

    record HttpResult(
            int statusCode, String body, HttpHeaders headers, List<String> schemaViolations) {}

    HttpResult rawGet(String path, @Nullable String authorizationHeader)
            throws IOException, InterruptedException {
        return rawGet(path, authorizationHeader, REQUEST_TIMEOUT);
    }

    HttpResult rawGet(String path, @Nullable String authorizationHeader, Duration timeout)
            throws IOException, InterruptedException {
        HttpRequest.Builder builder =
                HttpRequest.newBuilder().uri(URI.create(baseUrl + path)).timeout(timeout).GET();
        if (authorizationHeader != null) {
            builder.header("Authorization", authorizationHeader);
        }
        return send(path, "GET", builder.build());
    }

    HttpResult rawPost(
            String path, @Nullable String authorizationHeader, @Nullable String contentType, byte[] body)
            throws IOException, InterruptedException {
        return rawPost(path, authorizationHeader, contentType, body, REQUEST_TIMEOUT);
    }

    HttpResult rawPost(
            String path,
            @Nullable String authorizationHeader,
            @Nullable String contentType,
            byte[] body,
            Duration timeout)
            throws IOException, InterruptedException {
        HttpRequest.Builder builder =
                HttpRequest.newBuilder()
                        .uri(URI.create(baseUrl + path))
                        .timeout(timeout)
                        .POST(HttpRequest.BodyPublishers.ofByteArray(body));
        if (authorizationHeader != null) {
            builder.header("Authorization", authorizationHeader);
        }
        if (contentType != null) {
            builder.header("Content-Type", contentType);
        }
        return send(path, "POST", builder.build());
    }

    private HttpResult send(String path, String method, HttpRequest request)
            throws IOException, InterruptedException {
        HttpResponse<String> response;
        try {
            response = httpClient.send(request, _ -> new LimitedBody(MAX_RESPONSE_BYTES));
        } catch (IOException e) {
            if (e.getCause() instanceof ResponseTooLarge tooLarge) {
                throw tooLarge;
            }
            throw e;
        }
        List<String> violations =
                validator.validateResponse(
                        path,
                        method,
                        response.statusCode(),
                        response.headers().firstValue("Content-Type").orElse(null),
                        response.body());
        return new HttpResult(response.statusCode(), response.body(), response.headers(), violations);
    }

    static final class ResponseTooLarge extends IOException {
        private static final long serialVersionUID = 1L;

        ResponseTooLarge(long limit) {
            super("Response body exceeds " + limit + " bytes");
        }
    }

    // Collects a UTF-8 body, failing once it exceeds the limit instead of buffering it all; consumed
    // inside send(), so the request timeout still covers it
    static final class LimitedBody implements HttpResponse.BodySubscriber<String> {
        private final long limit;
        private final CompletableFuture<String> result = new CompletableFuture<>();
        private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        private Flow.@Nullable Subscription subscription;

        LimitedBody(long limit) {
            this.limit = limit;
        }

        @Override
        public CompletionStage<String> getBody() {
            return result.minimalCompletionStage();
        }

        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            this.subscription = subscription;
            subscription.request(Long.MAX_VALUE);
        }

        @Override
        public void onNext(List<ByteBuffer> items) {
            for (ByteBuffer item : items) {
                if (bytes.size() + (long) item.remaining() > limit) {
                    if (subscription != null) {
                        subscription.cancel();
                    }
                    result.completeExceptionally(new ResponseTooLarge(limit));
                    return;
                }
                byte[] chunk = new byte[item.remaining()];
                item.get(chunk);
                bytes.writeBytes(chunk);
            }
        }

        @Override
        public void onError(Throwable throwable) {
            result.completeExceptionally(throwable);
        }

        @Override
        public void onComplete() {
            result.complete(bytes.toString(StandardCharsets.UTF_8));
        }
    }

    DriverInfo info() throws IOException, InterruptedException {
        HttpResult result = rawGet("/info", bearer());
        requireOk("/info", "GET", result);
        DriverInfo info = MAPPER.readValue(result.body(), DriverInfo.class);
        // The schema only bounds the version below; the worker refuses any version it does not speak
        if (!info.isProtocolSupported()) {
            throw new IllegalStateException(
                    "Unsupported protocolVersion in /info: " + info.protocolVersion());
        }
        return info;
    }

    void initializeDriver(String yaml) throws IOException, InterruptedException {
        HttpResult result =
                rawPost(
                        "/initialize-driver",
                        bearer(),
                        YAML_CONTENT_TYPE,
                        yaml.getBytes(StandardCharsets.UTF_8));
        requireOk("/initialize-driver", "POST", result);
    }

    void setPhase(RunPhase phase) throws IOException, InterruptedException {
        HttpResult result =
                rawPost("/set-phase", bearer(), JSON_CONTENT_TYPE, MAPPER.writeValueAsBytes(phase));
        requireOk("/set-phase", "POST", result);
    }

    List<String> createTopics(TopicsInfo info) throws IOException, InterruptedException {
        HttpResult result =
                rawPost("/create-topics", bearer(), JSON_CONTENT_TYPE, MAPPER.writeValueAsBytes(info));
        requireOk("/create-topics", "POST", result);
        return MAPPER.readValue(result.body(), new TypeReference<>() {});
    }

    void createProducers(List<String> topics) throws IOException, InterruptedException {
        HttpResult result =
                rawPost("/create-producers", bearer(), JSON_CONTENT_TYPE, MAPPER.writeValueAsBytes(topics));
        requireOk("/create-producers", "POST", result);
    }

    void probeProducers() throws IOException, InterruptedException {
        HttpResult result =
                rawPost("/probe-producers", bearer(), JSON_CONTENT_TYPE, new byte[0], STOP_TIMEOUT);
        requireOk("/probe-producers", "POST", result);
    }

    void createConsumers(ConsumerAssignment assignment) throws IOException, InterruptedException {
        HttpResult result =
                rawPost(
                        "/create-consumers", bearer(), JSON_CONTENT_TYPE, MAPPER.writeValueAsBytes(assignment));
        requireOk("/create-consumers", "POST", result);
    }

    void pauseConsumers() throws IOException, InterruptedException {
        HttpResult result = rawPost("/pause-consumers", bearer(), JSON_CONTENT_TYPE, new byte[0]);
        requireOk("/pause-consumers", "POST", result);
    }

    void resumeConsumers() throws IOException, InterruptedException {
        HttpResult result = rawPost("/resume-consumers", bearer(), JSON_CONTENT_TYPE, new byte[0]);
        requireOk("/resume-consumers", "POST", result);
    }

    void startLoad(ProducerWorkAssignment assignment) throws IOException, InterruptedException {
        HttpResult result =
                rawPost("/start-load", bearer(), JSON_CONTENT_TYPE, MAPPER.writeValueAsBytes(assignment));
        requireOk("/start-load", "POST", result);
    }

    void adjustPublishRate(double publishRate) throws IOException, InterruptedException {
        HttpResult result =
                rawPost(
                        "/adjust-publish-rate",
                        bearer(),
                        JSON_CONTENT_TYPE,
                        MAPPER.writeValueAsBytes(publishRate));
        requireOk("/adjust-publish-rate", "POST", result);
    }

    void stopAll() throws IOException, InterruptedException {
        HttpResult result =
                rawPost("/stop-all", bearer(), JSON_CONTENT_TYPE, new byte[0], STOP_TIMEOUT);
        requireOk("/stop-all", "POST", result);
    }

    PeriodStats periodStats() throws IOException, InterruptedException {
        HttpResult result = rawGet("/period-stats", bearer());
        requireOk("/period-stats", "GET", result);
        return MAPPER.readValue(result.body(), PeriodStats.class);
    }

    CumulativeLatencies cumulativeLatencies() throws IOException, InterruptedException {
        HttpResult result = rawGet("/cumulative-latencies", bearer());
        requireOk("/cumulative-latencies", "GET", result);
        return MAPPER.readValue(result.body(), CumulativeLatencies.class);
    }

    CountersStats countersStats() throws IOException, InterruptedException {
        return countersStats(REQUEST_TIMEOUT);
    }

    CountersStats countersStats(Duration timeout) throws IOException, InterruptedException {
        HttpResult result = rawGet("/counters-stats", bearer(), timeout);
        requireOk("/counters-stats", "GET", result);
        return MAPPER.readValue(result.body(), CountersStats.class);
    }

    void resetStats() throws IOException, InterruptedException {
        HttpResult result = rawPost("/reset-stats", bearer(), JSON_CONTENT_TYPE, new byte[0]);
        requireOk("/reset-stats", "POST", result);
    }

    ErrorResponse postExpectError(
            String path,
            String contentType,
            byte[] body,
            int expectedStatus,
            ErrorResponse.Kind expectedKind)
            throws IOException, InterruptedException {
        HttpResult result = rawPost(path, bearer(), contentType, body);
        assertValidErrorResponse("POST", path, result, expectedStatus, expectedKind);
        return MAPPER.readValue(result.body(), ErrorResponse.class);
    }

    static void assertValidErrorResponse(
            String method,
            String path,
            HttpResult result,
            int expectedStatus,
            ErrorResponse.Kind expectedKind) {
        if (result.statusCode() != expectedStatus) {
            throw new IllegalStateException(
                    method
                            + " "
                            + path
                            + " expected status "
                            + expectedStatus
                            + " but got "
                            + result.statusCode()
                            + " body="
                            + result.body());
        }
        if (!result.schemaViolations().isEmpty()) {
            throw new IllegalStateException(
                    method
                            + " "
                            + path
                            + " OpenAPI schema violations: "
                            + String.join("; ", result.schemaViolations()));
        }
        ErrorResponse error = MAPPER.readValue(result.body(), ErrorResponse.class);
        if (error.kind() != expectedKind) {
            throw new IllegalStateException(
                    method
                            + " "
                            + path
                            + " expected ErrorResponse.kind="
                            + expectedKind.wireValue()
                            + " but got "
                            + error.kind().wireValue()
                            + " message="
                            + error.message());
        }
        if (EXCEPTION_CLASS_LEAK.matcher(error.message()).find()) {
            throw new IllegalStateException(
                    method
                            + " "
                            + path
                            + " leaked exception class name in error message: "
                            + error.message());
        }
    }

    String bearer() {
        return "Bearer " + token;
    }

    private static void requireOk(String path, String method, HttpResult result) {
        if (result.statusCode() != 200) {
            throw new IllegalStateException(
                    method
                            + " "
                            + path
                            + " failed with status "
                            + result.statusCode()
                            + ": "
                            + result.body());
        }
        if (!result.schemaViolations().isEmpty()) {
            throw new IllegalStateException(
                    method
                            + " "
                            + path
                            + " OpenAPI schema violations: "
                            + String.join("; ", result.schemaViolations()));
        }
    }

    @Override
    public void close() {
        httpClient.close();
    }
}
