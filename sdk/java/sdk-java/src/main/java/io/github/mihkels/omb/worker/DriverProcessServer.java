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

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.github.mihkels.omb.driver.Failures;
import io.github.mihkels.omb.utils.SecureTempFiles;
import io.github.mihkels.omb.worker.commands.ConsumerAssignment;
import io.github.mihkels.omb.worker.commands.DriverInfo;
import io.github.mihkels.omb.worker.commands.ErrorResponse;
import io.github.mihkels.omb.worker.commands.ProducerWorkAssignment;
import io.github.mihkels.omb.worker.commands.RunContext;
import io.github.mihkels.omb.worker.commands.RunPhase;
import io.github.mihkels.omb.worker.commands.TopicsInfo;
import io.github.mihkels.omb.worker.jackson.ObjectMappers;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.core.JacksonException;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.ObjectWriter;

/**
 * Minimal loopback HTTP server for a driver process: serves the driver process protocol routes and
 * {@value #METRICS_PATH}, all behind a per-process bearer token.
 *
 * <p>The supervisor hands over the token through a file in its owner-only work directory, never
 * through argv or the environment.
 */
final class DriverProcessServer implements AutoCloseable {
    static final String PORT_FILE = "port";
    static final String TOKEN_FILE = "token";

    static final String INITIALIZE_DRIVER = "/initialize-driver";
    static final String SET_RUN_ID = "/set-run-id";
    static final String SET_PHASE = "/set-phase";
    static final String CREATE_TOPICS = "/create-topics";
    static final String CREATE_PRODUCERS = "/create-producers";
    static final String PROBE_PRODUCERS = "/probe-producers";
    static final String CREATE_CONSUMERS = "/create-consumers";
    static final String PAUSE_CONSUMERS = "/pause-consumers";
    static final String RESUME_CONSUMERS = "/resume-consumers";
    static final String START_LOAD = "/start-load";
    static final String ADJUST_PUBLISH_RATE = "/adjust-publish-rate";
    static final String STOP_ALL = "/stop-all";
    static final String PERIOD_STATS = "/period-stats";
    static final String CUMULATIVE_LATENCIES = "/cumulative-latencies";
    static final String COUNTERS_STATS = "/counters-stats";
    static final String RESET_STATS = "/reset-stats";
    static final String INFO = "/info";
    static final String METRICS_PATH = "/metrics";

    private static final Logger log = LoggerFactory.getLogger(DriverProcessServer.class);
    private static final ObjectMapper mapper = ObjectMappers.DEFAULT.mapper();
    private static final ObjectWriter writer = ObjectMappers.DEFAULT.writer();

    private static final String JSON_CONTENT_TYPE = "application/json";
    private static final String YAML_CONTENT_TYPE = "application/yaml";
    private static final String TEXT_CONTENT_TYPE = "text/plain; charset=utf-8";
    private static final Set<String> ACCEPTED_POST_TYPES =
            Set.of(JSON_CONTENT_TYPE, YAML_CONTENT_TYPE);

    private static final int HTTP_OK = 200;
    private static final int HTTP_BAD_REQUEST = 400;
    private static final int HTTP_UNAUTHORIZED = 401;
    private static final int HTTP_FORBIDDEN = 403;
    private static final int HTTP_NOT_FOUND = 404;
    private static final int HTTP_UNSUPPORTED_MEDIA_TYPE = 415;
    private static final int HTTP_INTERNAL_ERROR = 500;

    private final Worker worker;
    private final Supplier<String> metrics;
    private final BearerTokenAuth auth;
    private @Nullable HttpServer server;
    private @Nullable ExecutorService serverExecutor;

    /**
     * Creates the loopback server of a driver process.
     *
     * @param worker the worker that runs the driver
     * @param metrics produces the Prometheus metrics of this process
     * @param token the token every request must carry
     */
    DriverProcessServer(Worker worker, Supplier<String> metrics, String token) {
        this.worker = worker;
        this.metrics = metrics;
        this.auth = new BearerTokenAuth(token, Set.of());
    }

    /**
     * Generates a token for one driver process.
     *
     * @return random bytes, base64url-encoded without padding
     */
    static String newToken() {
        return BearerTokenAuth.newToken();
    }

    /**
     * Reads the token the supervisor wrote and deletes its file, so the token stays on disk only
     * until the driver process has started.
     *
     * @param tokenFile the token file
     * @return the token
     * @throws UncheckedIOException if the file cannot be read or deleted
     * @throws IllegalArgumentException if the file is blank
     */
    static String readToken(Path tokenFile) {
        boolean unreadable = false;
        try {
            return BearerTokenAuth.readTokenFile(tokenFile);
        } catch (UncheckedIOException e) {
            // Leave a file that cannot be read in place; a blank one is deleted like a valid one
            unreadable = true;
            throw e;
        } finally {
            if (!unreadable) {
                deleteTokenFile(tokenFile);
            }
        }
    }

    private static void deleteTokenFile(Path tokenFile) {
        try {
            Files.delete(tokenFile);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot delete driver process token file " + tokenFile, e);
        }
    }

    /**
     * Starts the loopback HTTP server bound to {@code host}:{@code port}.
     *
     * @param host the loopback host or address
     * @param port the TCP port, or {@code 0} for an ephemeral port
     * @throws IOException if the server socket cannot be bound
     */
    void start(String host, int port) throws IOException {
        if (server != null) {
            throw new IllegalStateException("Driver process server is already running");
        }
        HttpServer http =
                HttpServer.create(new InetSocketAddress(InetAddress.getByName(host), port), 0);
        ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
        http.setExecutor(executor);
        http.createContext("/", this::handleExchange);
        http.start();
        this.server = http;
        this.serverExecutor = executor;
    }

    int port() {
        HttpServer running = server;
        if (running == null) {
            throw new IllegalStateException("Driver process server has not been started");
        }
        return running.getAddress().getPort();
    }

    private void handleExchange(HttpExchange exchange) throws IOException {
        try (exchange) {
            String method = exchange.getRequestMethod();
            String path = exchange.getRequestURI().getPath();
            // Drain the request body so persistent HTTP/1.1 connections stay synchronized
            byte[] body = exchange.getRequestBody().readAllBytes();

            if (!auth.matches(exchange.getRequestHeaders().getFirst(BearerTokenAuth.AUTHORIZATION))) {
                exchange.getResponseHeaders().set("WWW-Authenticate", "Bearer");
                sendText(exchange, HTTP_UNAUTHORIZED, "Missing or invalid bearer token");
                return;
            }
            if (exchange.getRequestHeaders().containsKey("Origin")) {
                sendText(exchange, HTTP_FORBIDDEN, "Requests with an Origin header are not accepted");
                return;
            }
            if ("POST".equalsIgnoreCase(method) && !isAcceptedPostContentType(exchange)) {
                sendText(
                        exchange,
                        HTTP_UNSUPPORTED_MEDIA_TYPE,
                        "POST requests must use Content-Type application/json or application/yaml");
                return;
            }

            try {
                dispatch(exchange, method, path, body);
            } catch (Throwable e) {
                // Includes errors such as NoClassDefFoundError from a driver's classpath; uncaught, they
                // would close the connection without a response
                log.error("Request {} {} failed", method, path, e);
                ErrorResponse.Kind kind = errorKind(e);
                int status = kind == ErrorResponse.Kind.INTERNAL ? HTTP_INTERNAL_ERROR : HTTP_BAD_REQUEST;
                sendBytes(
                        exchange,
                        status,
                        JSON_CONTENT_TYPE,
                        writer.writeValueAsBytes(new ErrorResponse(kind, describe(e, kind))));
            }
        }
    }

    private static boolean isAcceptedPostContentType(HttpExchange exchange) {
        String contentType = exchange.getRequestHeaders().getFirst("Content-Type");
        if (contentType == null) {
            return false;
        }
        return ACCEPTED_POST_TYPES.contains(mediaType(contentType));
    }

    private static String mediaType(String contentType) {
        int parameters = contentType.indexOf(';');
        String mediaType = parameters < 0 ? contentType : contentType.substring(0, parameters);
        return mediaType.strip().toLowerCase(Locale.ROOT);
    }

    private void dispatch(HttpExchange exchange, String method, String path, byte[] body)
            throws Exception {
        if ("GET".equalsIgnoreCase(method)) {
            switch (path) {
                case PERIOD_STATS ->
                        sendBytes(
                                exchange,
                                HTTP_OK,
                                JSON_CONTENT_TYPE,
                                writer.writeValueAsBytes(worker.getPeriodStats()));
                case CUMULATIVE_LATENCIES ->
                        sendBytes(
                                exchange,
                                HTTP_OK,
                                JSON_CONTENT_TYPE,
                                writer.writeValueAsBytes(worker.getCumulativeLatencies()));
                case COUNTERS_STATS -> handleCountersStats(exchange);
                case INFO -> handleInfo(exchange);
                case METRICS_PATH -> sendText(exchange, HTTP_OK, metrics.get());
                default -> sendEmpty(exchange, HTTP_NOT_FOUND);
            }
            return;
        }
        if ("POST".equalsIgnoreCase(method)) {
            switch (path) {
                case INITIALIZE_DRIVER -> handleInitializeDriver(exchange, body);
                case SET_RUN_ID -> handleSetRunId(exchange, body);
                case SET_PHASE -> {
                    worker.setPhase(mapper.readValue(body, RunPhase.class));
                    sendEmpty(exchange, HTTP_OK);
                }
                case CREATE_TOPICS -> handleCreateTopics(exchange, body);
                case CREATE_PRODUCERS -> handleCreateProducers(exchange, body);
                case PROBE_PRODUCERS -> {
                    worker.probeProducers();
                    sendEmpty(exchange, HTTP_OK);
                }
                case CREATE_CONSUMERS -> handleCreateConsumers(exchange, body);
                case PAUSE_CONSUMERS -> {
                    worker.pauseConsumers();
                    sendEmpty(exchange, HTTP_OK);
                }
                case RESUME_CONSUMERS -> {
                    worker.resumeConsumers();
                    sendEmpty(exchange, HTTP_OK);
                }
                case START_LOAD -> handleStartLoad(exchange, body);
                case ADJUST_PUBLISH_RATE -> handleAdjustPublishRate(exchange, body);
                case STOP_ALL -> {
                    log.info("Stop All");
                    worker.stopAll();
                    sendEmpty(exchange, HTTP_OK);
                }
                case RESET_STATS -> {
                    log.info("Reset stats");
                    worker.resetStats();
                    sendEmpty(exchange, HTTP_OK);
                }
                default -> sendEmpty(exchange, HTTP_NOT_FOUND);
            }
            return;
        }
        sendEmpty(exchange, HTTP_NOT_FOUND);
    }

    private void handleInitializeDriver(HttpExchange exchange, byte[] body) throws Exception {
        Path tempFile = SecureTempFiles.createFile("driver-configuration", ".yaml");
        try {
            Files.write(tempFile, body);
            worker.initializeDriver(tempFile);
        } finally {
            Files.deleteIfExists(tempFile);
        }
        sendEmpty(exchange, HTTP_OK);
    }

    private void handleSetRunId(HttpExchange exchange, byte[] body) throws IOException {
        JsonNode tree = mapper.readTree(body);
        worker.setRunContext(
                tree.isString()
                        ? new RunContext(tree.asString(), null)
                        : mapper.treeToValue(tree, RunContext.class));
        sendEmpty(exchange, HTTP_OK);
    }

    private void handleCreateTopics(HttpExchange exchange, byte[] body) throws IOException {
        TopicsInfo topicsInfo = mapper.readValue(body, TopicsInfo.class);
        log.atInfo()
                .setMessage("Received create topics request for topics: {}")
                .addArgument(() -> new String(body, StandardCharsets.UTF_8))
                .log();
        List<String> topics = worker.createTopics(topicsInfo);
        sendBytes(exchange, HTTP_OK, JSON_CONTENT_TYPE, writer.writeValueAsBytes(topics));
    }

    private void handleCreateProducers(HttpExchange exchange, byte[] body) throws IOException {
        List<String> topics = mapper.readValue(body, new TypeReference<>() {});
        log.info("Received create producers request for topics: {}", topics);
        worker.createProducers(topics);
        sendEmpty(exchange, HTTP_OK);
    }

    private void handleCreateConsumers(HttpExchange exchange, byte[] body) throws IOException {
        ConsumerAssignment consumerAssignment = mapper.readValue(body, ConsumerAssignment.class);
        log.info(
                "Received create consumers request for topics: {}", consumerAssignment.topicsSubscriptions);
        worker.createConsumers(consumerAssignment);
        sendEmpty(exchange, HTTP_OK);
    }

    private void handleStartLoad(HttpExchange exchange, byte[] body) throws IOException {
        ProducerWorkAssignment producerWorkAssignment =
                mapper.readValue(body, ProducerWorkAssignment.class);
        log.info(
                "Start load publish-rate: {} msg/s -- payloads: {}",
                producerWorkAssignment.publishRate(),
                producerWorkAssignment.payloads().size());
        worker.startLoad(producerWorkAssignment);
        sendEmpty(exchange, HTTP_OK);
    }

    private void handleAdjustPublishRate(HttpExchange exchange, byte[] body) throws IOException {
        Double publishRate = mapper.readValue(body, Double.class);
        log.info("Adjust publish-rate: {} msg/s", publishRate);
        worker.adjustPublishRate(publishRate);
        sendEmpty(exchange, HTTP_OK);
    }

    private void handleCountersStats(HttpExchange exchange) throws IOException {
        var stats = worker.getCountersStats();
        log.info(
                "Worker returning stats - sent: {}, errors: {}, received: {}",
                stats.messagesSent(),
                stats.messageSendErrors(),
                stats.messagesReceived());
        sendBytes(exchange, HTTP_OK, JSON_CONTENT_TYPE, writer.writeValueAsBytes(stats));
    }

    private void handleInfo(HttpExchange exchange) throws IOException {
        Optional<DriverInfo> info = worker.info();
        if (info.isEmpty()) {
            sendEmpty(exchange, HTTP_NOT_FOUND);
            return;
        }
        sendBytes(exchange, HTTP_OK, JSON_CONTENT_TYPE, writer.writeValueAsBytes(info.get()));
    }

    private static void sendEmpty(HttpExchange exchange, int status) throws IOException {
        exchange.sendResponseHeaders(status, -1);
    }

    private static void sendText(HttpExchange exchange, int status, String body) throws IOException {
        sendBytes(exchange, status, TEXT_CONTENT_TYPE, body.getBytes(StandardCharsets.UTF_8));
    }

    private static void sendBytes(HttpExchange exchange, int status, String contentType, byte[] body)
            throws IOException {
        exchange.getResponseHeaders().set("Content-Type", contentType);
        exchange.sendResponseHeaders(status, body.length);
        try (var out = exchange.getResponseBody()) {
            out.write(body);
        }
    }

    static ErrorResponse.Kind errorKind(Throwable failure) {
        Deque<Throwable> pending = new ArrayDeque<>(List.of(failure));
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        while (!pending.isEmpty()) {
            Throwable next = pending.pop();
            if (!seen.add(next)) {
                continue;
            }
            if (next instanceof UnsupportedCapabilityException
                    || next instanceof UnsupportedOperationException) {
                return ErrorResponse.Kind.UNSUPPORTED;
            }
            if (next instanceof WorkerRejectedException rejected) {
                ErrorResponse.Kind kind = rejected.kind();
                return kind != null ? kind : ErrorResponse.Kind.INVALID_REQUEST;
            }
            if (next instanceof IllegalArgumentException || next instanceof JacksonException) {
                return ErrorResponse.Kind.INVALID_REQUEST;
            }
            Throwable cause = next.getCause();
            if (cause != null) {
                pending.push(cause);
            }
            pending.addAll(Arrays.asList(next.getSuppressed()));
        }
        return ErrorResponse.Kind.INTERNAL;
    }

    private static String describe(Throwable e, ErrorResponse.Kind kind) {
        StringBuilder message = new StringBuilder();
        appendDescription(message, e, "", Collections.newSetFromMap(new IdentityHashMap<>()));
        if (!message.isEmpty()) {
            return message.toString();
        }
        return switch (kind) {
            case INVALID_REQUEST -> "Invalid request";
            case UNSUPPORTED -> "Unsupported capability";
            case INTERNAL -> "Internal server error";
        };
    }

    private static void appendDescription(
            StringBuilder message, @Nullable Throwable failure, String relation, Set<Throwable> visited) {
        if (failure == null || !visited.add(failure)) {
            return;
        }
        String detail = failure.getMessage();
        if (detail != null && !detail.isBlank()) {
            if (!message.isEmpty()) {
                message.append(" | ");
            }
            message.append(relation).append(detail);
        }
        appendDescription(message, failure.getCause(), "caused by: ", visited);
        for (Throwable suppressed : failure.getSuppressed()) {
            appendDescription(message, suppressed, "suppressed: ", visited);
        }
    }

    /**
     * Closes the worker and stops the HTTP server.
     *
     * @throws Exception if the worker cannot be closed
     */
    @Override
    public void close() throws Exception {
        Failures failures = new Failures();
        try {
            failures.close(worker);
        } finally {
            HttpServer running = server;
            server = null;
            if (running != null) {
                running.stop(0);
            }
            ExecutorService executor = serverExecutor;
            serverExecutor = null;
            if (executor != null) {
                executor.close();
            }
        }
        failures.throwIfAny("Failed to close driver process server");
    }
}
