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

import com.sun.net.httpserver.HttpServer;
import io.github.mihkels.omb.worker.commands.CountersStats;
import io.github.mihkels.omb.worker.commands.TopicsInfo;
import io.javalin.Javalin;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class HttpWorkerClientBoundsTest {
    private HttpServer server;

    @AfterEach
    void stopServer() {
        if (server != null) {
            server.stop(0);
        }
    }

    @Test
    void rejectsNonPositiveResponseSizeBounds() {
        assertThatThrownBy(() -> new HttpWorkerClient("http://127.0.0.1:8080", null, null, 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Max response body bytes must be positive");
        assertThatThrownBy(
                        () -> HttpWorkerClient.forRemoteWorker("http://127.0.0.1:8080", null, null, -5))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Max response body bytes must be positive");
    }

    @Test
    void rejectsResponsesExceedingContentLengthAndKeepsClientUsable() throws Exception {
        byte[] valid =
                "{\"messagesSent\":7,\"messageSendErrors\":5,\"messagesReceived\":9}"
                        .getBytes(StandardCharsets.UTF_8);
        byte[] oversized = new byte[2048];
        AtomicBoolean oversizedRequested = new AtomicBoolean(true);
        startServer(exchange -> {
            if ("/counters-stats".equals(exchange.getRequestURI().getPath())) {
                byte[] body = oversizedRequested.getAndSet(false) ? oversized : valid;
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, body.length);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(body);
                } catch (IOException _) {
                    // Client aborts connection once Content-Length exceeds its bound
                }
            } else {
                exchange.sendResponseHeaders(404, -1);
            }
        });
        String host = "http://127.0.0.1:" + server.getAddress().getPort();
        try (HttpWorkerClient client = new HttpWorkerClient(host, null, null, 512)) {
            assertThatThrownBy(client::getCountersStats)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining(host + WorkerHandler.COUNTERS_STATS)
                    .hasMessageContaining("512 bytes");
            assertThat(client.getCountersStats()).isEqualTo(new CountersStats(7, 5, 9));
        }
    }

    @Test
    void createTopicsBoundGrowsWithTheRequestedTopicCount() throws Exception {
        // 100 names of 30 characters, well above the client's 512 byte bound
        byte[] body =
                ("[" + "\"" + "t".repeat(30) + "\"" + (",\"" + "t".repeat(30) + "\"").repeat(99) + "]")
                        .getBytes(StandardCharsets.UTF_8);
        startServer(exchange -> {
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(body);
            } catch (IOException _) {
                // Client aborts the connection when the response exceeds the bound
            }
        });
        String host = "http://127.0.0.1:" + server.getAddress().getPort();
        try (HttpWorkerClient client = new HttpWorkerClient(host, null, null, 512)) {
            assertThat(client.createTopics(new TopicsInfo(100, 1))).hasSize(100);
            assertThatThrownBy(() -> client.createTopics(new TopicsInfo(1, 1)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("512 bytes");
        }
    }

    @Test
    void rejectsChunkedResponsesExceedingBoundMidStreamAndHandlesExactBound() throws Exception {
        AtomicInteger mode = new AtomicInteger(0);
        startServer(exchange -> {
            switch (mode.get()) {
                case 0 -> {
                    exchange.getResponseHeaders().set("Content-Type", "text/plain");
                    exchange.sendResponseHeaders(200, 0);
                    try (OutputStream out = exchange.getResponseBody()) {
                        byte[] chunk = "x".repeat(400).getBytes(StandardCharsets.US_ASCII);
                        for (int i = 0; i < 4; i++) {
                            out.write(chunk);
                            out.flush();
                        }
                    } catch (IOException _) {
                        // Client aborts stream once cumulative bytes exceed bound
                    }
                }
                case 1 -> {
                    byte[] html = ("<html>" + "a".repeat(600) + "</html>").getBytes(StandardCharsets.UTF_8);
                    exchange.getResponseHeaders().set("Content-Type", "text/html");
                    exchange.sendResponseHeaders(500, html.length);
                    try (OutputStream out = exchange.getResponseBody()) {
                        out.write(html);
                    } catch (IOException _) {
                        // Client aborts error response exceeding bound
                    }
                }
                default -> {
                    byte[] exact = "m".repeat(512).getBytes(StandardCharsets.US_ASCII);
                    exchange.getResponseHeaders().set("Content-Type", "text/plain");
                    exchange.sendResponseHeaders(200, exact.length);
                    try (OutputStream out = exchange.getResponseBody()) {
                        out.write(exact);
                    }
                }
            }
        });
        String host = "http://127.0.0.1:" + server.getAddress().getPort();
        try (HttpWorkerClient client = new HttpWorkerClient(host, null, null, 512)) {
            assertThatThrownBy(() -> client.getText("/metrics", Duration.ofSeconds(5)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining(host + "/metrics")
                    .hasMessageContaining("512 bytes");

            mode.set(1);
            assertThatThrownBy(() -> client.getText("/metrics", Duration.ofSeconds(5)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining(host + "/metrics")
                    .hasMessageContaining("512 bytes");

            mode.set(2);
            assertThat(client.getText("/metrics", Duration.ofSeconds(5))).hasSize(512);
        }
    }

    @Test
    void boundsRemoteH2cClientResponsesToo() throws Exception {
        Javalin h2cServer =
                Javalin.create(config -> {
                    config.startup.showJavalinBanner = false;
                    config.routes.get(
                            WorkerHandler.INFO,
                            ctx ->
                                    ctx.contentType("application/json")
                                            .result("{\"version\":\"" + "z".repeat(1024) + "\"}"));
                    config.jetty.addConnector(BenchmarkWorker.cleartext("127.0.0.1", 0));
                });
        h2cServer.start("127.0.0.1", 0);
        try {
            String host = "http://127.0.0.1:" + h2cServer.port();
            try (HttpWorkerClient client = HttpWorkerClient.forRemoteWorker(host, null, null, 256)) {
                assertThatThrownBy(client::info)
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining(host + WorkerHandler.INFO)
                        .hasMessageContaining("256 bytes");
            }
        } finally {
            h2cServer.stop();
        }
    }

    @Test
    void rejectsMalformedContentLengthHeaderInTransport() throws Exception {
        startServer(exchange -> {
            byte[] body = "b".repeat(1024).getBytes(StandardCharsets.US_ASCII);
            exchange.getResponseHeaders().set("Content-Length", "not-a-number");
            exchange.sendResponseHeaders(200, 0);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(body);
            } catch (IOException _) {
                // Client aborts connection
            }
        });
        String host = "http://127.0.0.1:" + server.getAddress().getPort();
        try (HttpWorkerClient client = new HttpWorkerClient(host, null, null, 256)) {
            assertThatThrownBy(client::scrapeMetrics)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Content-Length");
        }
    }

    private void startServer(com.sun.net.httpserver.HttpHandler handler) throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", handler);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.start();
    }
}
