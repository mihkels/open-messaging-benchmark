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

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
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
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.HdrHistogram.Histogram;
import tools.jackson.databind.ObjectMapper;

/**
 * Test-only faulty driver executable that re-anchors the schedule to {@code nowNs} after a late
 * slot (violating {@code SEM-RATE-04}). Latencies are measured honestly from the intended, send and
 * acknowledgement times, so after a {@code SIGSTOP}/{@code SIGCONT} stall the already-acquired slot
 * still records the full delay while the remaining overdue slots are skipped.
 */
public final class ReanchoringFaultyDriverMain {
    private static final ObjectMapper JSON = ObjectMappers.DEFAULT.mapper();

    private ReanchoringFaultyDriverMain() {}

    public static void main(String[] args) throws Exception {
        Path portFile = null;
        Path tokenFile = null;
        for (int i = 0; i < args.length; i++) {
            if ("--port-file".equals(args[i]) && i + 1 < args.length) {
                portFile = Path.of(args[++i]);
            } else if ("--token-file".equals(args[i]) && i + 1 < args.length) {
                tokenFile = Path.of(args[++i]);
            }
        }
        if (portFile == null || tokenFile == null) {
            System.exit(2);
            return;
        }
        String token = Files.readString(tokenFile, StandardCharsets.UTF_8).trim();
        Files.deleteIfExists(tokenFile);

        State state = new State();
        HttpServer server =
                HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.createContext("/", exchange -> handle(exchange, token, state));
        server.start();

        Path tmp = portFile.resolveSibling(portFile.getFileName() + ".tmp");
        Files.writeString(
                tmp, Integer.toString(server.getAddress().getPort()), StandardCharsets.US_ASCII);
        Files.move(tmp, portFile, StandardCopyOption.ATOMIC_MOVE);

        System.in.transferTo(OutputStream.nullOutputStream());
        state.stopLoad();
        server.stop(0);
        System.exit(0);
    }

    private static final class State {
        private final AtomicBoolean initialized = new AtomicBoolean();
        private final AtomicBoolean running = new AtomicBoolean();
        private final AtomicLong sent = new AtomicLong();
        private final AtomicLong periodSent = new AtomicLong();
        private final Histogram intervalPublish = new Histogram(60_000_000L, 4);
        private final Histogram intervalDelay = new Histogram(60_000_000L, 4);
        private final Histogram intervalSchedule = new Histogram(60_000_000L, 4);
        private final Histogram intervalE2e = new Histogram(43_200_000_000L, 4);

        synchronized void recordSample(long intendedNs, long sendNs, long ackNs) {
            intervalPublish.recordValue((ackNs - sendNs) / 1_000L);
            intervalDelay.recordValue((sendNs - intendedNs) / 1_000L);
            intervalSchedule.recordValue((ackNs - intendedNs) / 1_000L);
            intervalE2e.recordValue(10);
        }

        synchronized PeriodStats takePeriod() {
            PeriodStats stats =
                    new PeriodStats(
                            periodSent.getAndSet(0),
                            0,
                            0,
                            0,
                            0,
                            sent.get(),
                            0,
                            sent.get(),
                            intervalPublish.copy(),
                            intervalDelay.copy(),
                            intervalE2e.copy(),
                            intervalSchedule.copy(),
                            Map.of(),
                            null,
                            List.of(),
                            List.of(),
                            0);
            intervalPublish.reset();
            intervalDelay.reset();
            intervalSchedule.reset();
            intervalE2e.reset();
            return stats;
        }

        void stopLoad() {
            running.set(false);
        }
    }

    private static void handle(HttpExchange exchange, String token, State state) throws IOException {
        try (exchange) {
            String auth = exchange.getRequestHeaders().getFirst("Authorization");
            if (!("Bearer " + token).equals(auth)) {
                exchange.getResponseHeaders().set("WWW-Authenticate", "Bearer");
                send(exchange, 401, "text/plain", "Unauthorized".getBytes(StandardCharsets.UTF_8));
                return;
            }
            String method = exchange.getRequestMethod();
            String path = exchange.getRequestURI().getPath();
            byte[] body = exchange.getRequestBody().readAllBytes();
            if ("GET".equals(method) && "/info".equals(path)) {
                DriverInfo info =
                        state.initialized.get()
                                ? new DriverInfo(
                                        1,
                                        new SdkInfo("java", "test"),
                                        "java",
                                        "faulty-reanchor",
                                        new DriverCapabilities(true, false, true))
                                : new DriverInfo(1, new SdkInfo("java", "test"), "java");
                sendJson(exchange, 200, info);
                return;
            }
            if ("POST".equals(method) && "/initialize-driver".equals(path)) {
                state.initialized.set(true);
                exchange.sendResponseHeaders(200, -1);
                return;
            }
            if ("POST".equals(method) && "/create-topics".equals(path)) {
                TopicsInfo topics = JSON.readValue(body, TopicsInfo.class);
                sendJson(
                        exchange,
                        200,
                        List.of("synthetic-0000000-AbCdEfG").subList(0, Math.min(1, topics.numberOfTopics)));
                return;
            }
            if ("POST".equals(method) && "/start-load".equals(path)) {
                ProducerWorkAssignment assignment = JSON.readValue(body, ProducerWorkAssignment.class);
                state.running.set(true);
                long intervalNs = Math.max(1L, Math.round(1_000_000_000.0 / assignment.publishRate()));
                Thread.ofPlatform()
                        .daemon()
                        .start(() -> {
                            long nextNs = System.nanoTime();
                            while (state.running.get()) {
                                long intendedNs = nextNs;
                                long now = System.nanoTime();
                                if (now < intendedNs) {
                                    try {
                                        Thread.sleep(Math.max(1L, (intendedNs - now) / 1_000_000L));
                                    } catch (InterruptedException _) {
                                        Thread.currentThread().interrupt();
                                        return;
                                    }
                                }
                                long sendNs = Math.max(intendedNs, System.nanoTime());
                                long ackNs = System.nanoTime();
                                state.sent.incrementAndGet();
                                state.periodSent.incrementAndGet();
                                state.recordSample(intendedNs, sendNs, Math.max(sendNs, ackNs));
                                // BUG: re-anchors after a late slot, skipping the overdue ones
                                nextNs = Math.max(intendedNs + intervalNs, sendNs);
                            }
                        });
                exchange.sendResponseHeaders(200, -1);
                return;
            }
            if ("POST".equals(method) && "/set-phase".equals(path)) {
                RunPhase phase = JSON.readValue(body, RunPhase.class);
                if (phase == RunPhase.DELIVERY_DRAIN) {
                    state.stopLoad();
                }
                exchange.sendResponseHeaders(200, -1);
                return;
            }
            if ("POST".equals(method) && "/stop-all".equals(path)) {
                state.stopLoad();
                exchange.sendResponseHeaders(200, -1);
                return;
            }
            if ("GET".equals(method) && "/period-stats".equals(path)) {
                sendJson(exchange, 200, state.takePeriod());
                return;
            }
            if ("GET".equals(method) && "/cumulative-latencies".equals(path)) {
                sendJson(exchange, 200, new CumulativeLatencies());
                return;
            }
            if ("GET".equals(method) && "/counters-stats".equals(path)) {
                long count = state.sent.get();
                sendJson(exchange, 200, new CountersStats(count, 0, count, 0, 0, 0, 0));
                return;
            }
            if ("POST".equals(method)) {
                exchange.sendResponseHeaders(200, -1);
                return;
            }
            sendJson(exchange, 400, new ErrorResponse(ErrorResponse.Kind.INVALID_REQUEST, "Unsupported"));
        }
    }

    private static void sendJson(HttpExchange exchange, int status, Object value) throws IOException {
        send(exchange, status, "application/json", JSON.writeValueAsBytes(value));
    }

    private static void send(HttpExchange exchange, int status, String contentType, byte[] body)
            throws IOException {
        exchange.getResponseHeaders().set("Content-Type", contentType);
        exchange.sendResponseHeaders(status, body.length);
        try (var out = exchange.getResponseBody()) {
            out.write(body);
        }
    }
}
