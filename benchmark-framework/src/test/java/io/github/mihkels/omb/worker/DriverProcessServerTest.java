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
import io.github.mihkels.omb.worker.commands.DriverCapabilities;
import io.github.mihkels.omb.worker.commands.DriverInfo;
import io.github.mihkels.omb.worker.commands.SdkInfo;
import io.github.mihkels.omb.worker.jackson.ObjectMappers;
import io.javalin.Javalin;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.HashSet;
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

class DriverProcessServerTest {
    private static final String TOKEN = DriverProcessServer.newToken();
    private static final String LOCALHOST = "localhost";

    @TempDir Path tempDir;

    private final Worker worker = mock(Worker.class);
    private DriverProcessServer server;
    private Javalin app;
    private String host;

    @BeforeEach
    void startServer() {
        server = new DriverProcessServer(worker, () -> "metric 1\n", TOKEN);
        app =
                Javalin.create(c -> {
                    c.startup.showJavalinBanner = false;
                    server.configure(c);
                });
        app.start(LOCALHOST, 0);
        host = "http://" + LOCALHOST + ":" + app.port();
    }

    @AfterEach
    void stopServer() throws Exception {
        app.stop();
        server.close();
    }

    private HttpResponse<String> send(
            String method, String path, String contentType, String body, String authorization)
            throws Exception {
        HttpRequest.Builder request =
                HttpRequest.newBuilder(URI.create(host + path))
                        .header("Content-Type", contentType)
                        .method(
                                method,
                                body == null
                                        ? HttpRequest.BodyPublishers.noBody()
                                        : HttpRequest.BodyPublishers.ofString(body));
        if (authorization != null) {
            request.header(BearerTokenAuth.AUTHORIZATION, authorization);
        }
        try (HttpClient http = HttpClient.newHttpClient()) {
            return http.send(request.build(), HttpResponse.BodyHandlers.ofString());
        }
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"", "Bearer ", "Bearer wrong-token", "Basic abc"})
    void rejectsRequestsWithoutTheProcessToken(String authorization) throws Exception {
        assertThat(
                        send("GET", HttpWorkerClient.METRICS_PATH, "application/json", null, authorization)
                                .statusCode())
                .isEqualTo(401);
        assertThat(
                        send("GET", WorkerHandler.PERIOD_STATS, "application/json", null, authorization)
                                .statusCode())
                .isEqualTo(401);
        assertThat(
                        send("GET", WorkerHandler.INFO, "application/json", null, authorization).statusCode())
                .isEqualTo(401);
        assertThat(
                        send(
                                        "POST",
                                        WorkerHandler.INITIALIZE_DRIVER,
                                        "application/yaml",
                                        "driverClass: x\n",
                                        authorization)
                                .statusCode())
                .isEqualTo(401);
        // The token check runs ahead of the Content-Type check
        assertThat(
                        send("POST", WorkerHandler.STOP_ALL, "application/json", null, authorization)
                                .statusCode())
                .isEqualTo(401);
        verifyNoInteractions(worker);
    }

    @Test
    void servesMetricsAndInitializesFromYamlWithTheTokenWithoutLocalPathRoute() throws Exception {
        String bearer = BearerTokenAuth.BEARER_PREFIX + TOKEN;

        HttpResponse<String> metrics =
                send("GET", HttpWorkerClient.METRICS_PATH, "application/json", null, bearer);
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
                                        WorkerHandler.INITIALIZE_DRIVER,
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

    @Test
    void servesDriverInfoWhenPresentAnd404WhenEmpty() throws Exception {
        String bearer = BearerTokenAuth.BEARER_PREFIX + TOKEN;
        when(worker.info()).thenReturn(Optional.empty());
        assertThat(send("GET", WorkerHandler.INFO, "application/json", null, bearer).statusCode())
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
                send("GET", WorkerHandler.INFO, "application/json", null, bearer);
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.headers().firstValue("Content-Type"))
                .hasValueSatisfying(type -> assertThat(type).startsWith("application/json"));
        DriverInfo actual = ObjectMappers.DEFAULT.mapper().readValue(response.body(), DriverInfo.class);
        assertThat(actual).isEqualTo(expected);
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
