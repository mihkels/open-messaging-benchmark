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
import io.github.mihkels.omb.plugin.PluginFixtures;
import io.github.mihkels.omb.plugin.PluginRegistry;
import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.function.BooleanSupplier;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Launches a real child JVM serving the driver process HTTP protocol with configurable faults for
 * negative resilience tests.
 */
public final class FakeDriverChildProcess extends DriverProcess {

    private final String faultMode;

    private FakeDriverChildProcess(String description, String faultMode, long maxResponseBodyBytes) {
        super(description, maxResponseBodyBytes);
        this.faultMode = faultMode;
    }

    /**
     * Creates a {@link ProcessWorker} whose child processes run {@link FakeDriverChildMain} in the
     * requested fault mode with the given HTTP response size limit.
     *
     * @param pluginsDir directory containing the fixture plugin bundle
     * @param faultMode the fault behavior to inject in the child HTTP server
     * @param maxResponseBodyBytes response size limit enforced by {@link HttpWorkerClient}
     * @return the configured worker
     */
    public static ProcessWorker newWorker(
            Path pluginsDir, String faultMode, long maxResponseBodyBytes) {
        return new ProcessWorker(
                null,
                () -> PluginRegistry.discover(List.of(pluginsDir)),
                PluginFixtures::emptyHostRuntime,
                desc -> new FakeDriverChildProcess(desc, faultMode, maxResponseBodyBytes));
    }

    @Override
    void start(List<Path> classpath, Map<String, String> metricTags, BooleanSupplier closed)
            throws IOException, InterruptedException {
        String newToken = DriverProcessServer.newToken();
        Path directory = prepareWorkDir(newToken);
        Path portFile = directory.resolve(DriverProcessServer.PORT_FILE);
        Path tokenFile = directory.resolve(DriverProcessServer.TOKEN_FILE);

        String testClasspath =
                System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        String absoluteClasspath =
                Arrays.stream(testClasspath.split(Pattern.quote(File.pathSeparator)))
                        .map(entry -> Path.of(entry).toAbsolutePath().normalize().toString())
                        .collect(Collectors.joining(File.pathSeparator));

        List<String> command = new ArrayList<>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        command.add("-Xmx128m");
        command.add("-cp");
        command.add(absoluteClasspath);
        command.add(FakeDriverChildMain.class.getName());
        command.add("--port-file");
        command.add(portFile.toString());
        command.add("--token-file");
        command.add(tokenFile.toString());
        command.add("--mode");
        command.add(faultMode);

        ProcessBuilder builder =
                new ProcessBuilder(command)
                        .redirectOutput(ProcessBuilder.Redirect.INHERIT)
                        .redirectError(ProcessBuilder.Redirect.INHERIT)
                        .redirectInput(ProcessBuilder.Redirect.PIPE);
        launchAndConnect(builder, portFile, newToken, closed);
    }

    /**
     * Child JVM entry point speaking the driver process protocol and injecting a configured fault.
     */
    public static final class FakeDriverChildMain {
        private static final String VALID_EMPTY_HISTOGRAM =
                "HISTFAAAAB94nJNpmSzMwMDAyAABLFAazGee3M5g/wEqAgBJpwOZ";
        private static final String TRUNCATED_HISTOGRAM = "HISTFAAAAB94nJNpmSzM";
        private static final String DRIVER_INFO_JSON =
                """
                {"protocolVersion":1,"sdk":{"language":"java","version":"0.6.0"},\
                "runtime":"java","client":"fake-client 1.0",\
                "capabilities":{"headers":true,"partitionTelemetry":true,"sharedSubscriptions":true}}
                """;
        private static final String VALID_PERIOD_STATS_JSON =
                """
                {"messagesSent":10,"messageSendErrors":0,"bytesSent":100,\
                "messagesReceived":10,"bytesReceived":100,"totalMessagesSent":10,\
                "totalMessageSendErrors":0,"totalMessagesReceived":10,\
                "publishLatency":"%s","publishDelayLatency":"%s",\
                "endToEndLatency":"%s","publishScheduleLatency":"%s"}
                """
                        .formatted(
                                VALID_EMPTY_HISTOGRAM,
                                VALID_EMPTY_HISTOGRAM,
                                VALID_EMPTY_HISTOGRAM,
                                VALID_EMPTY_HISTOGRAM);

        private FakeDriverChildMain() {}

        public static void main(String[] args) throws Exception {
            Path portFile = null;
            Path tokenFile = null;
            String mode = "";
            for (int i = 0; i + 1 < args.length; i += 2) {
                switch (args[i]) {
                    case "--port-file" -> portFile = Path.of(args[i + 1]);
                    case "--token-file" -> tokenFile = Path.of(args[i + 1]);
                    case "--mode" -> mode = args[i + 1];
                    default -> throw new IllegalArgumentException("Unknown argument: " + args[i]);
                }
            }
            if (portFile == null || tokenFile == null || mode.isBlank()) {
                throw new IllegalArgumentException("Missing required arguments");
            }
            String token = Files.readString(tokenFile, StandardCharsets.UTF_8).strip();
            Files.delete(tokenFile);

            CountDownLatch hangLatch = new CountDownLatch(1);
            String faultMode = mode;
            HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
            server.createContext("/", exchange -> handleRequest(exchange, token, faultMode, hangLatch));
            server.start();

            Path tmp = portFile.resolveSibling(portFile.getFileName() + ".tmp");
            Files.writeString(
                    tmp, Integer.toString(server.getAddress().getPort()), StandardCharsets.US_ASCII);
            Files.move(tmp, portFile, StandardCopyOption.ATOMIC_MOVE);

            int b = 0;
            while (b != -1) {
                b = System.in.read();
            }
            hangLatch.countDown();
            server.stop(0);
        }

        private static void handleRequest(
                HttpExchange exchange, String token, String faultMode, CountDownLatch hangLatch)
                throws IOException {
            String path = exchange.getRequestURI().getPath();
            if (WorkerHandler.HEALTH.equals(path)) {
                send(exchange, 200, "application/json", "{\"ready\":true,\"driver\":\"RUNNING\"}");
                return;
            }
            String auth = exchange.getRequestHeaders().getFirst("Authorization");
            if (!("Bearer " + token).equals(auth)) {
                send(exchange, 401, "text/plain", "unauthorized");
                return;
            }
            switch (path) {
                case WorkerHandler.INFO -> send(exchange, 200, "application/json", DRIVER_INFO_JSON);
                case WorkerHandler.SET_RUN_ID,
                        WorkerHandler.SET_PHASE,
                        WorkerHandler.INITIALIZE_DRIVER,
                        WorkerHandler.CREATE_CONSUMERS,
                        WorkerHandler.CREATE_PRODUCERS,
                        WorkerHandler.PROBE_PRODUCERS,
                        WorkerHandler.START_LOAD,
                        WorkerHandler.RESET_STATS,
                        WorkerHandler.STOP_ALL ->
                        send(exchange, 200, "application/json", "{}");
                case WorkerHandler.CREATE_TOPICS -> {
                    if ("create-topics-plain-400".equals(faultMode)) {
                        send(exchange, 400, "text/plain", "plain text bad request");
                    } else {
                        send(exchange, 200, "application/json", "[\"t-0\"]");
                    }
                }
                case WorkerHandler.COUNTERS_STATS ->
                        send(
                                exchange,
                                200,
                                "application/json",
                                "{\"messagesSent\":10,\"messageSendErrors\":0,\"messagesReceived\":10}");
                case WorkerHandler.PERIOD_STATS -> handlePeriodStats(exchange, faultMode, hangLatch);
                case WorkerHandler.CUMULATIVE_LATENCIES -> handleCumulativeLatencies(exchange, faultMode);
                default -> send(exchange, 404, "text/plain", "not found");
            }
        }

        private static void handlePeriodStats(
                HttpExchange exchange, String faultMode, CountDownLatch hangLatch) throws IOException {
            switch (faultMode) {
                case "period-malformed-base64" ->
                        send(exchange, 200, "application/json", periodStatsWithPublish("not-valid-base64!!!"));
                case "period-truncated-histogram" ->
                        send(exchange, 200, "application/json", periodStatsWithPublish(TRUNCATED_HISTOGRAM));
                case "period-oversized-content-length" -> {
                    String oversized =
                            "{\"messagesSent\":10,\"sendErrorReasons\":{\"w\":\"" + "x".repeat(4096) + "\"}}";
                    send(exchange, 200, "application/json", oversized);
                }
                case "period-oversized-chunked" -> {
                    exchange.getResponseHeaders().set("Content-Type", "application/json");
                    exchange.sendResponseHeaders(200, 0);
                    try (OutputStream out = exchange.getResponseBody()) {
                        out.write("{\"messagesSent\":10,\"padding\":\"".getBytes(StandardCharsets.UTF_8));
                        byte[] chunk = "y".repeat(512).getBytes(StandardCharsets.US_ASCII);
                        for (int i = 0; i < 8; i++) {
                            out.write(chunk);
                            out.flush();
                        }
                        out.write("\"}".getBytes(StandardCharsets.UTF_8));
                    } catch (IOException _) {
                        // Client aborted oversized chunked response
                    }
                }
                case "period-hung" -> {
                    try {
                        hangLatch.await();
                    } catch (InterruptedException _) {
                        Thread.currentThread().interrupt();
                    }
                }
                case "period-html-500" ->
                        send(
                                exchange,
                                500,
                                "text/html",
                                "<html><body>500 internal driver failure</body></html>");
                case "period-plain-400" -> send(exchange, 400, "text/plain", "plain text bad request");
                default -> send(exchange, 200, "application/json", VALID_PERIOD_STATS_JSON);
            }
        }

        private static void handleCumulativeLatencies(HttpExchange exchange, String faultMode)
                throws IOException {
            switch (faultMode) {
                case "cumulative-malformed-base64" ->
                        send(exchange, 200, "application/json", "{\"publishLatency\":\"not-valid-base64!!!\"}");
                case "cumulative-truncated-histogram" ->
                        send(
                                exchange,
                                200,
                                "application/json",
                                "{\"publishLatency\":\"" + TRUNCATED_HISTOGRAM + "\"}");
                default -> send(exchange, 200, "application/json", "{}");
            }
        }

        private static String periodStatsWithPublish(String encodedPublishHistogram) {
            return """
            {"messagesSent":10,"messageSendErrors":0,"bytesSent":100,\
            "messagesReceived":10,"bytesReceived":100,"totalMessagesSent":10,\
            "totalMessageSendErrors":0,"totalMessagesReceived":10,\
            "publishLatency":"%s","publishDelayLatency":"%s",\
            "endToEndLatency":"%s","publishScheduleLatency":"%s"}
            """
                    .formatted(
                            encodedPublishHistogram,
                            VALID_EMPTY_HISTOGRAM,
                            VALID_EMPTY_HISTOGRAM,
                            VALID_EMPTY_HISTOGRAM);
        }

        private static void send(HttpExchange exchange, int status, String contentType, String body)
                throws IOException {
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", contentType);
            exchange.sendResponseHeaders(status, bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            } catch (IOException _) {
                // Client may close connection early on abort/timeout
            }
        }
    }
}
