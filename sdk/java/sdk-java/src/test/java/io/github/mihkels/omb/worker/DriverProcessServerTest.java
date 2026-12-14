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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.github.mihkels.omb.utils.SecureTempFiles;
import io.github.mihkels.omb.utils.distributor.KeyDistributorType;
import io.github.mihkels.omb.utils.payload.PayloadTemplates;
import io.github.mihkels.omb.worker.commands.ConsumerAssignment;
import io.github.mihkels.omb.worker.commands.CountersStats;
import io.github.mihkels.omb.worker.commands.CumulativeLatencies;
import io.github.mihkels.omb.worker.commands.DriverCapabilities;
import io.github.mihkels.omb.worker.commands.DriverInfo;
import io.github.mihkels.omb.worker.commands.ErrorResponse;
import io.github.mihkels.omb.worker.commands.PeriodStats;
import io.github.mihkels.omb.worker.commands.ProducerWorkAssignment;
import io.github.mihkels.omb.worker.commands.RunPhase;
import io.github.mihkels.omb.worker.commands.SdkInfo;
import io.github.mihkels.omb.worker.commands.TopicsInfo;
import io.github.mihkels.omb.worker.jackson.ObjectMappers;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.dataformat.yaml.YAMLMapper;

class DriverProcessServerTest {
    private static final String TOKEN = DriverProcessServer.newToken();
    private static final String LOCALHOST = "localhost";

    @TempDir Path tempDir;

    private final Worker worker = mock(Worker.class);
    private DriverProcessServer server;
    private String host;

    @BeforeEach
    void startServer() throws IOException {
        server = new DriverProcessServer(worker, () -> "metric 1\n", TOKEN);
        server.start(LOCALHOST, 0);
        host = "http://" + LOCALHOST + ":" + server.port();
    }

    @AfterEach
    void stopServer() throws Exception {
        server.close();
    }

    private HttpResponse<String> send(
            String method, String path, String contentType, String body, String authorization)
            throws Exception {
        HttpRequest.Builder request =
                HttpRequest.newBuilder(URI.create(host + path))
                        .method(
                                method,
                                body == null
                                        ? HttpRequest.BodyPublishers.noBody()
                                        : HttpRequest.BodyPublishers.ofString(body));
        if (contentType != null) {
            request.header("Content-Type", contentType);
        }
        if (authorization != null) {
            request.header(BearerTokenAuth.AUTHORIZATION, authorization);
        }
        try (HttpClient http = HttpClient.newHttpClient()) {
            return http.send(request.build(), HttpResponse.BodyHandlers.ofString());
        }
    }

    // PROTO-HTTP-01, SEM-ERR-04: Bearer token validated in constant time; missing/invalid returns 401
    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"", "Bearer ", "Bearer wrong-token", "Basic abc"})
    void rejectsRequestsWithoutTheProcessToken(String authorization) throws Exception {
        assertThat(
                        send("GET", DriverProcessServer.METRICS_PATH, "application/json", null, authorization)
                                .statusCode())
                .isEqualTo(401);
        assertThat(
                        send("GET", DriverProcessServer.PERIOD_STATS, "application/json", null, authorization)
                                .statusCode())
                .isEqualTo(401);
        assertThat(
                        send("GET", DriverProcessServer.INFO, "application/json", null, authorization)
                                .statusCode())
                .isEqualTo(401);
        assertThat(
                        send(
                                        "POST",
                                        DriverProcessServer.INITIALIZE_DRIVER,
                                        "application/yaml",
                                        "driverClass: x\n",
                                        authorization)
                                .statusCode())
                .isEqualTo(401);
        // The token check runs ahead of the Content-Type check
        assertThat(
                        send("POST", DriverProcessServer.STOP_ALL, "application/json", null, authorization)
                                .statusCode())
                .isEqualTo(401);
        verifyNoInteractions(worker);
    }

    // PROTO-HTTP-04, PROTO-HTTP-05: inline YAML /initialize-driver and /metrics endpoint
    @Test
    void servesMetricsAndInitializesFromYamlWithTheTokenWithoutLocalPathRoute() throws Exception {
        String bearer = BearerTokenAuth.BEARER_PREFIX + TOKEN;

        HttpResponse<String> metrics =
                send("GET", DriverProcessServer.METRICS_PATH, "application/json", null, bearer);
        assertThat(metrics.statusCode()).isEqualTo(200);
        assertThat(metrics.body()).isEqualTo("metric 1\n");

        AtomicReference<String> receivedYaml = new AtomicReference<>();
        doAnswer(
                        invocation -> {
                            Path configCopy = invocation.getArgument(0);
                            receivedYaml.set(Files.readString(configCopy, StandardCharsets.UTF_8));
                            return null;
                        })
                .when(worker)
                .initializeDriver(any());

        assertThat(
                        send(
                                        "POST",
                                        DriverProcessServer.INITIALIZE_DRIVER,
                                        "application/yaml",
                                        "driverClass: x\n",
                                        bearer)
                                .statusCode())
                .isEqualTo(200);
        verify(worker).initializeDriver(any());
        assertThat(receivedYaml.get()).isEqualTo("driverClass: x\n");

        assertThat(
                        send("POST", "/initialize-driver-local", "application/json", "\"/tmp/d.yaml\"", bearer)
                                .statusCode())
                .isEqualTo(404);
    }

    // PROTO-HTTP-03: GET /info JSON payload
    @Test
    void servesDriverInfoWhenPresentAnd404WhenEmpty() throws Exception {
        String bearer = BearerTokenAuth.BEARER_PREFIX + TOKEN;
        when(worker.info()).thenReturn(Optional.empty());
        assertThat(send("GET", DriverProcessServer.INFO, "application/json", null, bearer).statusCode())
                .isEqualTo(404);

        DriverInfo expected =
                new DriverInfo(
                        DriverInfo.CURRENT_PROTOCOL_VERSION,
                        new SdkInfo("java", "0.6.0"),
                        "java",
                        null,
                        new DriverCapabilities(true, false, true));
        when(worker.info()).thenReturn(Optional.of(expected));
        HttpResponse<String> response =
                send("GET", DriverProcessServer.INFO, "application/json", null, bearer);
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.headers().firstValue("Content-Type"))
                .hasValueSatisfying(type -> assertThat(type).startsWith("application/json"));
        DriverInfo actual = ObjectMappers.DEFAULT.mapper().readValue(response.body(), DriverInfo.class);
        assertThat(actual).isEqualTo(expected);
    }

    // PROTO-HTTP-02, SEM-ERR-01, SEM-ERR-02, SEM-ERR-03, SEM-ERR-04, SEM-ERR-05: 415 media-type
    // check and ErrorResponse JSON mapping without Java class names
    @Test
    void rejectsUnsupportedPostContentTypesAndMapsErrors() throws Exception {
        String bearer = BearerTokenAuth.BEARER_PREFIX + TOKEN;
        assertThat(send("POST", DriverProcessServer.STOP_ALL, "text/plain", null, bearer).statusCode())
                .isEqualTo(415);
        assertThat(send("POST", DriverProcessServer.STOP_ALL, null, null, bearer).statusCode())
                .isEqualTo(415);

        when(worker.createTopics(any())).thenThrow(new UnsupportedCapabilityException("no headers"));
        HttpResponse<String> unsupported =
                send(
                        "POST",
                        DriverProcessServer.CREATE_TOPICS,
                        "application/json",
                        "{\"numberOfTopics\":1,\"numberOfPartitionsPerTopic\":1}",
                        bearer);
        assertThat(unsupported.statusCode()).isEqualTo(400);
        ErrorResponse error =
                ObjectMappers.DEFAULT.mapper().readValue(unsupported.body(), ErrorResponse.class);
        assertThat(error.kind()).isEqualTo(ErrorResponse.Kind.UNSUPPORTED);

        when(worker.getCountersStats())
                .thenThrow(new WorkerRejectedException("invalid", ErrorResponse.Kind.INVALID_REQUEST));
        HttpResponse<String> rejected =
                send("GET", DriverProcessServer.COUNTERS_STATS, "application/json", null, bearer);
        assertThat(rejected.statusCode()).isEqualTo(400);
        assertThat(
                        ObjectMappers.DEFAULT.mapper().readValue(rejected.body(), ErrorResponse.class).kind())
                .isEqualTo(ErrorResponse.Kind.INVALID_REQUEST);

        when(worker.getPeriodStats()).thenThrow(new WorkerRejectedException(" "));
        HttpResponse<String> blankRejected =
                send("GET", DriverProcessServer.PERIOD_STATS, "application/json", null, bearer);
        assertThat(blankRejected.statusCode()).isEqualTo(400);
        assertThat(
                        ObjectMappers.DEFAULT
                                .mapper()
                                .readValue(blankRejected.body(), ErrorResponse.class)
                                .message())
                .isEqualTo("Invalid request");

        RuntimeException root = new IllegalStateException("root cause");
        RuntimeException suppressed = new RuntimeException();
        RuntimeException boom = new RuntimeException("boom", root);
        boom.addSuppressed(suppressed);
        when(worker.getCumulativeLatencies()).thenThrow(boom);
        HttpResponse<String> internal =
                send("GET", DriverProcessServer.CUMULATIVE_LATENCIES, "application/json", null, bearer);
        assertThat(internal.statusCode()).isEqualTo(500);
        ErrorResponse internalError =
                ObjectMappers.DEFAULT.mapper().readValue(internal.body(), ErrorResponse.class);
        assertThat(internalError.kind()).isEqualTo(ErrorResponse.Kind.INTERNAL);
        assertThat(internalError.message()).contains("boom").contains("caused by: root cause");
    }

    // PROTO-HTTP-01: the token is checked before the body is read
    @Test
    void rejectsAnUnauthenticatedRequestWithoutWaitingForItsBody() throws Exception {
        try (Socket socket = new Socket(LOCALHOST, server.port())) {
            socket.setSoTimeout(10_000);
            String headers =
                    "POST "
                            + DriverProcessServer.START_LOAD
                            + " HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n"
                            + "Content-Length: 1000000000\r\n\r\n";
            socket.getOutputStream().write(headers.getBytes(StandardCharsets.US_ASCII));
            socket.getOutputStream().flush();

            byte[] status = socket.getInputStream().readNBytes("HTTP/1.1 401".length());

            assertThat(new String(status, StandardCharsets.US_ASCII)).isEqualTo("HTTP/1.1 401");
        }
        verifyNoInteractions(worker);
    }

    // SEM-ERR-01: a JSON null body is malformed input
    @ParameterizedTest
    @ValueSource(
            strings = {
                DriverProcessServer.SET_PHASE,
                DriverProcessServer.CREATE_TOPICS,
                DriverProcessServer.CREATE_PRODUCERS,
                DriverProcessServer.CREATE_CONSUMERS,
                DriverProcessServer.START_LOAD,
                DriverProcessServer.ADJUST_PUBLISH_RATE
            })
    void rejectsANullBodyAsAnInvalidRequest(String path) throws Exception {
        HttpResponse<String> response =
                send("POST", path, "application/json", "null", BearerTokenAuth.BEARER_PREFIX + TOKEN);

        assertThat(response.statusCode()).isEqualTo(400);
        assertThat(ObjectMappers.DEFAULT.mapper().readValue(response.body(), ErrorResponse.class))
                .isEqualTo(
                        new ErrorResponse(
                                ErrorResponse.Kind.INVALID_REQUEST, "The request body must not be null"));
        verifyNoInteractions(worker);
    }

    /** A route added without a spec entry, or the reverse, fails here. */
    @Test
    void servesExactlyTheOperationsOfTheProtocolSpecification() throws IOException {
        JsonNode paths;
        try (var spec = Files.newInputStream(Path.of("../../../docs/reference/driver-protocol.yaml"))) {
            paths = YAMLMapper.builder().build().readTree(spec).get("paths");
        }
        Set<String> documented = new HashSet<>();
        paths
                .properties()
                .forEach(path ->
                        path.getValue()
                                .propertyNames()
                                .forEach(method ->
                                        documented.add(method.toUpperCase(Locale.ROOT) + " " + path.getKey())));

        assertThat(server.operations()).containsExactlyInAnyOrderElementsOf(documented);
    }

    @Test
    void reportsAnErrorThrownByTheDriverAsAnInternalError() throws Exception {
        when(worker.createTopics(any())).thenThrow(new NoClassDefFoundError("com/example/Client"));

        HttpResponse<String> response =
                send(
                        "POST",
                        DriverProcessServer.CREATE_TOPICS,
                        "application/json",
                        ObjectMappers.DEFAULT.writer().writeValueAsString(new TopicsInfo(1, 1)),
                        BearerTokenAuth.BEARER_PREFIX + TOKEN);

        assertThat(response.statusCode()).isEqualTo(500);
        ErrorResponse error =
                ObjectMappers.DEFAULT.mapper().readValue(response.body(), ErrorResponse.class);
        assertThat(error.kind()).isEqualTo(ErrorResponse.Kind.INTERNAL);
        assertThat(error.message()).contains("com/example/Client");
    }

    @Test
    void rejectsBrowserOriginUnknownPathsAndForwardsPhaseAndTopics() throws Exception {
        String bearer = BearerTokenAuth.BEARER_PREFIX + TOKEN;
        var mapper = ObjectMappers.DEFAULT.mapper();

        try (Socket socket = new Socket(LOCALHOST, server.port())) {
            String raw =
                    "GET "
                            + DriverProcessServer.INFO
                            + " HTTP/1.1\r\nHost: localhost\r\n"
                            + BearerTokenAuth.AUTHORIZATION
                            + ": "
                            + bearer
                            + "\r\nOrigin: http://evil.example\r\nConnection: close\r\n\r\n";
            socket.getOutputStream().write(raw.getBytes(StandardCharsets.US_ASCII));
            socket.getOutputStream().flush();
            String response =
                    new String(socket.getInputStream().readAllBytes(), StandardCharsets.US_ASCII);
            assertThat(response).startsWith("HTTP/1.1 403 ");
        }

        assertThat(send("DELETE", DriverProcessServer.INFO, null, null, bearer).statusCode())
                .isEqualTo(404);
        assertThat(send("GET", "/unknown", null, null, bearer).statusCode()).isEqualTo(404);
        assertThat(
                        send("POST", "/unknown", "application/json; charset=utf-8", "{}", bearer).statusCode())
                .isEqualTo(404);

        assertThat(
                        send(
                                        "POST",
                                        DriverProcessServer.SET_PHASE,
                                        "application/json",
                                        mapper.writeValueAsString(RunPhase.WARMUP),
                                        bearer)
                                .statusCode())
                .isEqualTo(200);
        verify(worker).setPhase(RunPhase.WARMUP);

        when(worker.createTopics(any())).thenReturn(List.of("topic-1"));
        assertThat(
                        send(
                                        "POST",
                                        DriverProcessServer.CREATE_TOPICS,
                                        "application/json",
                                        mapper.writeValueAsString(new TopicsInfo(1, 1)),
                                        bearer)
                                .body())
                .contains("topic-1");

        assertThat(
                        send(
                                        "POST",
                                        DriverProcessServer.CREATE_PRODUCERS,
                                        "application/json",
                                        "[\"topic-1\"]",
                                        bearer)
                                .statusCode())
                .isEqualTo(200);
        verify(worker).createProducers(List.of("topic-1"));
    }

    // PROTO-HTTP-06: /period-stats and /cumulative-latencies routes
    @Test
    void forwardsProducerConsumerStatsRoutesAndEnforcesLifecycleState() throws Exception {
        String bearer = BearerTokenAuth.BEARER_PREFIX + TOKEN;
        var mapper = ObjectMappers.DEFAULT.mapper();

        assertThat(
                        send("POST", DriverProcessServer.PROBE_PRODUCERS, "application/json", "", bearer)
                                .statusCode())
                .isEqualTo(200);
        verify(worker).probeProducers();

        assertThat(
                        send(
                                        "POST",
                                        DriverProcessServer.CREATE_CONSUMERS,
                                        "application/json",
                                        mapper.writeValueAsString(new ConsumerAssignment()),
                                        bearer)
                                .statusCode())
                .isEqualTo(200);
        verify(worker).createConsumers(any());

        assertThat(
                        send("POST", DriverProcessServer.PAUSE_CONSUMERS, "application/json", "", bearer)
                                .statusCode())
                .isEqualTo(200);
        verify(worker).pauseConsumers();

        assertThat(
                        send("POST", DriverProcessServer.RESUME_CONSUMERS, "application/json", "", bearer)
                                .statusCode())
                .isEqualTo(200);
        verify(worker).resumeConsumers();

        assertThat(
                        send(
                                        "POST",
                                        DriverProcessServer.START_LOAD,
                                        "application/json",
                                        mapper.writeValueAsString(
                                                new ProducerWorkAssignment(
                                                        PayloadTemplates.of(List.of(new byte[] {1, 2}), null),
                                                        10.0,
                                                        KeyDistributorType.NO_KEY,
                                                        null,
                                                        false,
                                                        null,
                                                        false)),
                                        bearer)
                                .statusCode())
                .isEqualTo(200);
        verify(worker).startLoad(any());

        assertThat(
                        send(
                                        "POST",
                                        DriverProcessServer.ADJUST_PUBLISH_RATE,
                                        "application/json",
                                        "42.0",
                                        bearer)
                                .statusCode())
                .isEqualTo(200);
        verify(worker).adjustPublishRate(42.0);

        assertThat(
                        send("POST", DriverProcessServer.STOP_ALL, "application/json", "", bearer).statusCode())
                .isEqualTo(200);
        verify(worker).stopAll();

        assertThat(
                        send("POST", DriverProcessServer.RESET_STATS, "application/json", "", bearer)
                                .statusCode())
                .isEqualTo(200);
        verify(worker).resetStats();

        when(worker.getCountersStats()).thenReturn(new CountersStats());
        when(worker.getPeriodStats()).thenReturn(new PeriodStats());
        when(worker.getCumulativeLatencies()).thenReturn(new CumulativeLatencies());
        assertThat(send("GET", DriverProcessServer.COUNTERS_STATS, null, null, bearer).statusCode())
                .isEqualTo(200);
        assertThat(send("GET", DriverProcessServer.PERIOD_STATS, null, null, bearer).statusCode())
                .isEqualTo(200);
        assertThat(
                        send("GET", DriverProcessServer.CUMULATIVE_LATENCIES, null, null, bearer).statusCode())
                .isEqualTo(200);

        assertThatThrownBy(() -> server.start(LOCALHOST, 0)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> new DriverProcessServer(worker, () -> "", TOKEN).port())
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void generatesDistinctUrlSafeTokensOfAtLeast32Bytes() {
        Set<String> tokens = new HashSet<>();
        for (int i = 0; i < 100; i++) {
            String token = DriverProcessServer.newToken();
            assertThat(token).matches("[A-Za-z0-9_-]+");
            assertThat(Base64.getUrlDecoder().decode(token)).hasSizeGreaterThanOrEqualTo(32);
            tokens.add(token);
        }
        assertThat(tokens).hasSize(100);
    }

    // PROTO-LAUNCH-03: reads UTF-8 token, trims whitespace, and deletes --token-file
    @Test
    void readsAndDeletesTheTokenFile() throws IOException {
        Path tokenFile = SecureTempFiles.createFile(tempDir.resolve(DriverProcessServer.TOKEN_FILE));
        Files.writeString(tokenFile, TOKEN + "\n", StandardCharsets.US_ASCII);

        assertThat(DriverProcessServer.readToken(tokenFile)).isEqualTo(TOKEN);
        assertThat(tokenFile).doesNotExist();
        assertThatThrownBy(() -> DriverProcessServer.readToken(tokenFile))
                .isInstanceOf(UncheckedIOException.class);
    }

    @Test
    void rejectsABlankTokenFile() throws IOException {
        Path tokenFile = Files.writeString(tempDir.resolve("blank"), " \n");

        assertThatThrownBy(() -> DriverProcessServer.readToken(tokenFile))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("is empty");
        assertThat(tokenFile).doesNotExist();
    }

    @Test
    void secureTempFilesRefusesToReplaceAnExistingFile() throws IOException {
        Path existing = Files.writeString(tempDir.resolve("existing"), "x");

        assertThatThrownBy(() -> SecureTempFiles.createFile(existing)).isInstanceOf(IOException.class);
    }
}
