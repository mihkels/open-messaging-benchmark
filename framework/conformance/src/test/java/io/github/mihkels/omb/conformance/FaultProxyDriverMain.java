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
import io.github.mihkels.omb.worker.jackson.ObjectMappers;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * Test-only driver executable that runs a real driver bundle as its child, forwards every request
 * to it, and injects faults into chosen responses. Each fault makes one conformance check see a
 * single wrong value while the rest of the run stays correct, so the kit's failure paths are
 * exercised against an otherwise working driver.
 *
 * <p>A fault is {@code marker|METHOD /path|nth|action}:
 *
 * <ul>
 *   <li>{@code marker}: {@code *} for every driver, {@code -} before {@code /initialize-driver},
 *       {@code #n} after the n-th successful {@code /initialize-driver} and before the next one,
 *       otherwise a substring the {@code /initialize-driver} YAML must contain
 *   <li>{@code nth}: {@code 0} for every matching call, otherwise only that call (1-based)
 *   <li>{@code action}: {@code json:/pointer=<json>} replaces a response field, {@code
 *       status:<code>} replaces the status, {@code header:<name>=<value>} replaces a response
 *       header, {@code body:<text>} replaces the response body, {@code capture:/field=<json>}
 *       rewrites every capture file record, and {@code capture@<n>:/field=<json>} only the n-th
 *       (0-based) load record
 * </ul>
 *
 * <p>{@code --keep-token-file} leaves the token file in place, violating PROTO-LAUNCH-03, and
 * {@code --exit-code <n>} exits with {@code n} on stdin EOF, violating PROTO-LAUNCH-06.
 */
public final class FaultProxyDriverMain {
    private static final ObjectMapper JSON = ObjectMappers.DEFAULT.mapper();
    private static final String PROBE_STAMP = "\"stampHex\":\"00000000000000000000\"";
    private static final Pattern CAPTURE_FILE = Pattern.compile("(?m)^captureFile:\\s*(\\S+)\\s*$");

    private FaultProxyDriverMain() {}

    record Fault(String marker, String method, String path, int nth, String action) {
        static Fault parse(String spec) {
            String[] parts = spec.split("\\|", 4);
            String[] endpoint = parts[1].split(" ", 2);
            return new Fault(parts[0], endpoint[0], endpoint[1], Integer.parseInt(parts[2]), parts[3]);
        }

        boolean applies(
                @Nullable String initYaml, int inits, String requestMethod, String requestPath, int call) {
            boolean markerMatches =
                    switch (marker) {
                        case "*" -> true;
                        case "-" -> initYaml == null;
                        default ->
                                marker.startsWith("#")
                                        ? Integer.parseInt(marker.substring(1)) == inits
                                        : initYaml != null && initYaml.contains(marker);
                    };
            return markerMatches
                    && method.equals(requestMethod)
                    && path.equals(requestPath)
                    && (nth == 0 || nth == call);
        }
    }

    public static void main(String[] args) throws Exception {
        Path portFile = null;
        Path tokenFile = null;
        Path target = null;
        boolean keepTokenFile = false;
        int exitCode = -1;
        List<Fault> faults = new ArrayList<>();
        List<String> passThrough = new ArrayList<>();
        int portFiles = 0;
        int tokenFiles = 0;
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--port-file" -> {
                    portFile = Path.of(args[++i]);
                    portFiles++;
                }
                case "--token-file" -> {
                    tokenFile = Path.of(args[++i]);
                    tokenFiles++;
                }
                case "--target" -> target = Path.of(args[++i]);
                case "--fault" -> faults.add(Fault.parse(args[++i]));
                case "--keep-token-file" -> keepTokenFile = true;
                case "--exit-code" -> exitCode = Integer.parseInt(args[++i]);
                default -> passThrough.add(args[i]);
            }
        }
        if (portFile == null
                || tokenFile == null
                || target == null
                || portFiles != 1
                || tokenFiles != 1) {
            System.exit(2);
            return;
        }
        String token = Files.readString(tokenFile, StandardCharsets.UTF_8).trim();
        if (!keepTokenFile) {
            Files.deleteIfExists(tokenFile);
        }

        Path childDir = Files.createTempDirectory("omb-fault-proxy-");
        Path childPort = childDir.resolve("port");
        Path childToken = childDir.resolve("token");
        Files.writeString(childToken, token, StandardCharsets.UTF_8);
        List<String> command = new ArrayList<>();
        command.add(target.resolve("bin/run.sh").toString());
        command.addAll(
                List.of("--port-file", childPort.toString(), "--token-file", childToken.toString()));
        command.addAll(passThrough);
        Process child =
                new ProcessBuilder(command)
                        .directory(target.toFile())
                        .redirectErrorStream(true)
                        .redirectOutput(childDir.resolve("driver.log").toFile())
                        .start();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (!Files.isRegularFile(childPort)) {
            if (!child.isAlive() || System.nanoTime() > deadline) {
                System.exit(1);
                return;
            }
            Thread.sleep(20);
        }
        URI base =
                URI.create(
                        "http://127.0.0.1:" + Files.readString(childPort, StandardCharsets.US_ASCII).trim());

        Proxy proxy = new Proxy(base, faults);
        HttpServer server =
                HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.createContext("/", proxy::handle);
        server.start();
        Path tmp = portFile.resolveSibling(portFile.getFileName() + ".tmp");
        Files.writeString(
                tmp, Integer.toString(server.getAddress().getPort()), StandardCharsets.US_ASCII);
        Files.move(tmp, portFile, StandardCopyOption.ATOMIC_MOVE);

        System.in.transferTo(OutputStream.nullOutputStream());
        server.stop(0);
        child.getOutputStream().close();
        int exit = child.waitFor(30, TimeUnit.SECONDS) ? child.exitValue() : 1;
        child.destroyForcibly();
        System.exit(exitCode >= 0 ? exitCode : exit);
    }

    private static final class Proxy {
        private final URI base;
        private final List<Fault> faults;
        private final HttpClient client =
                HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
        private final AtomicReference<@Nullable String> initYaml = new AtomicReference<>();
        private final AtomicInteger inits = new AtomicInteger();
        private final Map<String, AtomicInteger> calls = new ConcurrentHashMap<>();

        Proxy(URI base, List<Fault> faults) {
            this.base = base;
            this.faults = faults;
        }

        void handle(HttpExchange exchange) throws IOException {
            try (exchange) {
                String method = exchange.getRequestMethod();
                String path = exchange.getRequestURI().getPath();
                byte[] body = exchange.getRequestBody().readAllBytes();
                HttpRequest.Builder request =
                        HttpRequest.newBuilder(base.resolve(exchange.getRequestURI().toString()))
                                .method(method, HttpRequest.BodyPublishers.ofByteArray(body));
                for (String header : List.of("Authorization", "Content-Type")) {
                    String value = exchange.getRequestHeaders().getFirst(header);
                    if (value != null) {
                        request.header(header, value);
                    }
                }
                // "skip" answers an empty 200 without forwarding, so the driver never sees the request
                int pending = calls.getOrDefault(method + " " + path, new AtomicInteger()).get() + 1;
                if (faults.stream()
                        .anyMatch(fault ->
                                "skip".equals(fault.action())
                                        && fault.applies(initYaml.get(), inits.get(), method, path, pending))) {
                    calls.computeIfAbsent(method + " " + path, _ -> new AtomicInteger()).incrementAndGet();
                    exchange.sendResponseHeaders(200, -1);
                    return;
                }
                HttpResponse<byte[]> response;
                try {
                    response = client.send(request.build(), HttpResponse.BodyHandlers.ofByteArray());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                }
                if ("POST".equals(method)
                        && "/initialize-driver".equals(path)
                        && response.statusCode() == 200) {
                    initYaml.set(new String(body, StandardCharsets.UTF_8));
                    inits.incrementAndGet();
                }
                int call =
                        calls.computeIfAbsent(method + " " + path, _ -> new AtomicInteger()).incrementAndGet();
                int status = response.statusCode();
                byte[] responseBody = response.body();
                Map<String, String> headers = new HashMap<>();
                for (String header : List.of("Content-Type", "WWW-Authenticate")) {
                    response.headers().firstValue(header).ifPresent(value -> headers.put(header, value));
                }
                for (Fault fault : faults) {
                    if (!fault.applies(initYaml.get(), inits.get(), method, path, call)) {
                        continue;
                    }
                    String action = fault.action();
                    if (action.startsWith("status:")) {
                        status = Integer.parseInt(action.substring("status:".length()));
                    } else if (action.startsWith("json:") && status / 100 == 2) {
                        responseBody = setField(responseBody, action.substring("json:".length()));
                    } else if (action.startsWith("header:")) {
                        String[] header = action.substring("header:".length()).split("=", 2);
                        headers.put(header[0], header[1]);
                    } else if (action.startsWith("body:")) {
                        responseBody = action.substring("body:".length()).getBytes(StandardCharsets.UTF_8);
                    } else if (action.startsWith("capture")) {
                        int colon = action.indexOf(':');
                        int only = colon > 8 ? Integer.parseInt(action.substring(8, colon)) : -1;
                        rewriteCapture(action.substring(colon + 1), only);
                    }
                }
                headers.forEach(exchange.getResponseHeaders()::set);
                exchange.sendResponseHeaders(status, responseBody.length == 0 ? -1 : responseBody.length);
                if (responseBody.length > 0) {
                    try (OutputStream out = exchange.getResponseBody()) {
                        out.write(responseBody);
                    }
                }
            }
        }

        private void rewriteCapture(String assignment, int only) throws IOException {
            String yaml = initYaml.get();
            Matcher matcher = CAPTURE_FILE.matcher(yaml == null ? "" : yaml);
            if (!matcher.find()) {
                return;
            }
            Path capture = Path.of(matcher.group(1));
            List<String> lines = new ArrayList<>();
            int index = 0;
            for (String line : Files.readAllLines(capture)) {
                // Readiness probe records stay intact so the kit still recognizes and skips them
                boolean load = !line.isBlank() && !line.contains(PROBE_STAMP);
                boolean rewrite = load && (only < 0 || only == index);
                index += load ? 1 : 0;
                lines.add(
                        rewrite
                                ? new String(
                                        setField(line.getBytes(StandardCharsets.UTF_8), assignment),
                                        StandardCharsets.UTF_8)
                                : line);
            }
            Files.write(capture, lines);
        }
    }

    private static byte[] setField(byte[] document, String assignment) {
        int eq = assignment.indexOf('=');
        String pointer = assignment.substring(0, eq);
        JsonNode value = JSON.readTree(assignment.substring(eq + 1));
        JsonNode root = JSON.readTree(document);
        int slash = pointer.lastIndexOf('/');
        JsonNode parent = slash == 0 ? root : root.at(pointer.substring(0, slash));
        String name = pointer.substring(slash + 1);
        if (parent instanceof ObjectNode object) {
            object.set(name, value);
        } else if (parent instanceof ArrayNode array) {
            array.set(Integer.parseInt(name), value);
        }
        return JSON.writeValueAsBytes(root);
    }
}
