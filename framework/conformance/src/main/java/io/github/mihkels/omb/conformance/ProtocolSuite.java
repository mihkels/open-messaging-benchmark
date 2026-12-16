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

import io.github.mihkels.omb.plugin.PluginBundle;
import io.github.mihkels.omb.utils.SecureTempFiles;
import io.github.mihkels.omb.utils.distributor.KeyDistributorType;
import io.github.mihkels.omb.utils.payload.MessageHeaders;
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
import io.github.mihkels.omb.worker.commands.TopicSubscription;
import io.github.mihkels.omb.worker.commands.TopicsInfo;
import io.github.mihkels.omb.worker.commands.WorkerLoad;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.NetworkInterface;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import org.HdrHistogram.Histogram;
import org.jspecify.annotations.Nullable;

/**
 * Verifies the driver process launch contract, HTTP/1.1 transport, authentication, error mapping,
 * lifecycle rules, capability enforcement, and live OpenAPI 3.1 schema conformance.
 */
final class ProtocolSuite {
    private static final Duration STARTUP_TIMEOUT = Duration.ofSeconds(30);
    private static final Duration EXIT_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration QUIESCENCE_TIMEOUT = Duration.ofSeconds(10);
    // The prefix is driver-defined and may hold any character, such as Pulsar's "persistent://..."
    private static final Pattern TOPIC_NAME_PATTERN =
            Pattern.compile("^.+-(\\d{7})-[A-Za-z0-9_-]{7}$");

    private final ProtocolResponseValidator validator;

    ProtocolSuite(ProtocolResponseValidator validator) {
        this.validator = validator;
    }

    record ProtocolOutcome(@Nullable DriverInfo postInitInfo, List<CheckResult> checks) {}

    ProtocolOutcome run(PluginBundle bundle, String driverYaml, boolean loopbackMode) {
        List<CheckResult> checks = new ArrayList<>();
        checks.add(checkLaunchFlags(bundle));

        DriverInfo postInitInfo = null;
        try (DriverChildProcess child =
                DriverChildProcess.start(
                        bundle,
                        List.of("run_id=conformance", "workload=protocol", "driver=" + bundle.id()),
                        STARTUP_TIMEOUT)) {
            checks.add(checkHandshakeAndBind(child));

            String baseUrl = "http://127.0.0.1:" + child.port();
            try (ConformanceDriverClient client =
                    new ConformanceDriverClient(baseUrl, child.token(), validator)) {
                checks.add(checkAuthAndMediaType(client));
                checks.add(checkPreInitLifecycleAndMetrics(client));

                InitializeResult initResult =
                        checkInitializeAndInvalidRequests(bundle, client, driverYaml, loopbackMode);
                checks.add(initResult.check());
                postInitInfo = initResult.info();

                boolean driverReady = true;
                if (postInitInfo != null && postInitInfo.capabilities() != null) {
                    CheckResult capabilities =
                            checkCapabilities(client, postInitInfo.capabilities(), driverYaml);
                    checks.add(capabilities);
                    // A failure may leave a load running; the next check needs a fresh driver
                    driverReady = capabilities.passed() || restoreDriver(client, driverYaml);
                } else {
                    checks.add(
                            CheckResult.fail(
                                    "proto-capabilities",
                                    "Capability enforcement matches GET /info",
                                    List.of("SEM-ERR-02", "SEM-ERR-06"),
                                    "Post-init GET /info did not provide capabilities"));
                }

                checks.add(
                        driverReady
                                ? checkWindowConsumptionAndStopAll(client, driverYaml, postInitInfo)
                                : CheckResult.fail(
                                        "proto-windows-stop",
                                        "Topics, probes, windows, second start-load refusal, stop-all",
                                        List.of("PROTO-HTTP-03"),
                                        "Blocked: stop-all and re-initialization failed after"
                                                + " proto-capabilities"));
                checks.add(checkStdinEofExit(child));
            }
        } catch (IOException | InterruptedException | RuntimeException e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            checks.add(
                    CheckResult.fail(
                            "proto-harness",
                            "Driver process lifecycle execution",
                            List.of("PROTO-LAUNCH-02", "PROTO-LAUNCH-03", "PROTO-LAUNCH-06"),
                            e.getMessage() == null ? e.toString() : e.getMessage()));
        }

        return new ProtocolOutcome(postInitInfo, checks);
    }

    private CheckResult checkLaunchFlags(PluginBundle bundle) {
        List<String> clauses = List.of("PROTO-LAUNCH-01");
        Path tempDir = null;
        try {
            tempDir = SecureTempFiles.createDirectory("omb-proto-flags-");
            Path port = tempDir.resolve("port");
            Path token = tempDir.resolve("token");
            Files.writeString(token, "dGVzdC10b2tlbg", StandardCharsets.UTF_8);

            List<List<String>> invalidInvocations =
                    List.of(
                            List.of(),
                            List.of("--port-file", port.toString()),
                            List.of("--token-file", token.toString()),
                            List.of(
                                    "--port-file",
                                    port.toString(),
                                    "--port-file",
                                    port.toString(),
                                    "--token-file",
                                    token.toString()),
                            List.of(
                                    "--port-file",
                                    port.toString(),
                                    "--token-file",
                                    token.toString(),
                                    "--token-file",
                                    token.toString()));
            for (List<String> args : invalidInvocations) {
                int code = DriverChildProcess.runRaw(bundle, args, tempDir, EXIT_TIMEOUT);
                if (code != 2) {
                    return CheckResult.fail(
                            "proto-launch-flags",
                            "Missing or repeated --port-file/--token-file exits 2",
                            clauses,
                            "Expected exit code 2 for args " + args + " but got " + code);
                }
            }
            return CheckResult.pass(
                    "proto-launch-flags",
                    "Missing or repeated --port-file/--token-file exits 2",
                    clauses,
                    "All 5 invalid flag invocations exited with status 2");
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return CheckResult.fail(
                    "proto-launch-flags",
                    "Missing or repeated --port-file/--token-file exits 2",
                    clauses,
                    describe(e));
        } finally {
            deleteQuietly(tempDir);
        }
    }

    private CheckResult checkHandshakeAndBind(DriverChildProcess child) {
        List<String> clauses = List.of("PROTO-LAUNCH-02", "PROTO-LAUNCH-03", "PROTO-LAUNCH-04");
        try {
            if (!child.isTokenFileDeleted()) {
                return CheckResult.fail(
                        "proto-handshake",
                        "Repeated --tag, token deletion, loopback bind, port file",
                        clauses,
                        "Token file was not deleted after startup: " + child.tokenFile());
            }
            try (Socket socket = new Socket()) {
                // The protocol requires 127.0.0.1; getLoopbackAddress() may be ::1 when IPv6 is preferred
                socket.connect(
                        new InetSocketAddress(
                                InetAddress.getByAddress(new byte[] {127, 0, 0, 1}), child.port()),
                        2000);
            }
            verifyNotBoundOnNonLoopback(child.port());
            return CheckResult.pass(
                    "proto-handshake",
                    "Repeated --tag, token deletion, loopback bind, port file",
                    clauses,
                    "Bound 127.0.0.1:" + child.port() + ", token file deleted, --tag flags accepted");
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return CheckResult.fail(
                    "proto-handshake",
                    "Repeated --tag, token deletion, loopback bind, port file",
                    clauses,
                    describe(e));
        }
    }

    private static void verifyNotBoundOnNonLoopback(int port) throws IOException {
        Enumeration<NetworkInterface> interfaces = NetworkInterface.getNetworkInterfaces();
        if (interfaces == null) {
            return;
        }
        while (interfaces.hasMoreElements()) {
            NetworkInterface iface = interfaces.nextElement();
            if (!iface.isUp() || iface.isLoopback()) {
                continue;
            }
            Enumeration<InetAddress> addresses = iface.getInetAddresses();
            while (addresses.hasMoreElements()) {
                InetAddress addr = addresses.nextElement();
                // IPv6 too: a driver bound to 127.0.0.1 may also expose the port on another family
                if (!addr.isLoopbackAddress()) {
                    try (Socket probe = new Socket()) {
                        probe.connect(new InetSocketAddress(addr, port), 200);
                        throw new IllegalStateException(
                                "Driver accepted connection on non-loopback address " + addr.getHostAddress());
                    } catch (IOException _) {
                        // Expected: connection refused/timed out on non-loopback interface
                    }
                }
            }
        }
    }

    private CheckResult checkAuthAndMediaType(ConformanceDriverClient client) {
        List<String> clauses = List.of("PROTO-HTTP-01", "PROTO-HTTP-02", "SEM-ERR-04");
        try {
            for (ProtocolResponseValidator.Operation op : validator.operations()) {
                for (boolean withToken : new boolean[] {false, true}) {
                    String auth = withToken ? "Bearer invalid-token-value" : null;
                    assertUnauthorized(
                            "GET".equals(op.method())
                                    ? client.rawGet(op.path(), auth)
                                    : client.rawPost(
                                            op.path(),
                                            auth,
                                            "/initialize-driver".equals(op.path())
                                                    ? ConformanceDriverClient.YAML_CONTENT_TYPE
                                                    : ConformanceDriverClient.JSON_CONTENT_TYPE,
                                            new byte[0]),
                            op.method() + " " + op.path() + (withToken ? " with wrong token" : " without token"));
                }
            }

            ConformanceDriverClient.HttpResult wrongType =
                    client.rawPost(
                            "/set-phase",
                            client.bearer(),
                            "text/plain",
                            "\"WARMUP\"".getBytes(StandardCharsets.UTF_8));
            if (wrongType.statusCode() != 415) {
                return CheckResult.fail(
                        "proto-http-auth-media",
                        "Bearer auth (401) and POST Content-Type (415)",
                        clauses,
                        "Expected 415 for text/plain, got " + wrongType.statusCode());
            }
            requireNoViolations(wrongType, "POST /set-phase with text/plain");
            ConformanceDriverClient.HttpResult missingType =
                    client.rawPost(
                            "/set-phase", client.bearer(), null, "\"WARMUP\"".getBytes(StandardCharsets.UTF_8));
            if (missingType.statusCode() != 415) {
                return CheckResult.fail(
                        "proto-http-auth-media",
                        "Bearer auth (401) and POST Content-Type (415)",
                        clauses,
                        "Expected 415 for missing Content-Type, got " + missingType.statusCode());
            }
            requireNoViolations(missingType, "POST /set-phase without Content-Type");
            return CheckResult.pass(
                    "proto-http-auth-media",
                    "Bearer auth (401) and POST Content-Type (415)",
                    clauses,
                    "401 WWW-Authenticate: Bearer on every endpoint and 415 Unsupported Media Type verified");
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return CheckResult.fail(
                    "proto-http-auth-media",
                    "Bearer auth (401) and POST Content-Type (415)",
                    clauses,
                    describe(e));
        }
    }

    private static void assertUnauthorized(
            ConformanceDriverClient.HttpResult response, String context) {
        if (response.statusCode() != 401) {
            throw new IllegalStateException(context + " expected 401 but got " + response.statusCode());
        }
        String wwwAuth = response.headers().firstValue("WWW-Authenticate").orElse("");
        if (!"Bearer".equalsIgnoreCase(wwwAuth.trim())) {
            throw new IllegalStateException(
                    context + " expected WWW-Authenticate: Bearer, got '" + wwwAuth + "'");
        }
        requireNoViolations(response, context);
    }

    private static void requireNoViolations(
            ConformanceDriverClient.HttpResult response, String context) {
        if (!response.schemaViolations().isEmpty()) {
            throw new IllegalStateException(
                    context + " response violates the OpenAPI schema: " + response.schemaViolations());
        }
    }

    private CheckResult checkPreInitLifecycleAndMetrics(ConformanceDriverClient client) {
        List<String> clauses =
                List.of("PROTO-HTTP-03", "PROTO-HTTP-05", "SEM-ERR-03", "SEM-ERR-05", "SEM-STAT-05");
        try {
            DriverInfo preInit = client.info();
            if (preInit.client() != null || preInit.capabilities() != null) {
                return CheckResult.fail(
                        "proto-pre-init",
                        "Pre-init GET /info, /metrics, pre-init stop-all and error state",
                        clauses,
                        "Pre-init /info must omit client and capabilities, got " + preInit);
            }
            client.stopAll();
            client.postExpectError(
                    "/create-topics",
                    ConformanceDriverClient.JSON_CONTENT_TYPE,
                    "{\"numberOfTopics\":1,\"numberOfPartitionsPerTopic\":1}"
                            .getBytes(StandardCharsets.UTF_8),
                    500,
                    ErrorResponse.Kind.INTERNAL);

            ConformanceDriverClient.HttpResult metrics = client.rawGet("/metrics", client.bearer());
            if (metrics.statusCode() != 200 && metrics.statusCode() != 404) {
                return CheckResult.fail(
                        "proto-pre-init",
                        "Pre-init GET /info, /metrics, pre-init stop-all and error state",
                        clauses,
                        "GET /metrics expected 200 or 404, got " + metrics.statusCode());
            }
            if (!metrics.schemaViolations().isEmpty()) {
                return CheckResult.fail(
                        "proto-pre-init",
                        "Pre-init GET /info, /metrics, pre-init stop-all and error state",
                        clauses,
                        "GET /metrics schema violations: " + metrics.schemaViolations());
            }
            return CheckResult.pass(
                    "proto-pre-init",
                    "Pre-init GET /info, /metrics, pre-init stop-all and error state",
                    clauses,
                    "Pre-init /info, stop-all=200, uninitialized=500, /metrics=" + metrics.statusCode());
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return CheckResult.fail(
                    "proto-pre-init",
                    "Pre-init GET /info, /metrics, pre-init stop-all and error state",
                    clauses,
                    describe(e));
        }
    }

    private record InitializeResult(CheckResult check, @Nullable DriverInfo info) {}

    private InitializeResult checkInitializeAndInvalidRequests(
            PluginBundle bundle,
            ConformanceDriverClient client,
            String driverYaml,
            boolean loopbackMode) {
        List<String> clauses =
                List.of(
                        "PROTO-HTTP-03",
                        "PROTO-HTTP-04",
                        "SEM-ERR-01",
                        "SEM-ERR-05",
                        "SEM-MSG-03",
                        "SEM-MSG-04",
                        "SEM-MSG-05",
                        "SEM-VER-01");
        // Kept across the catch, so a later negative assertion does not discard valid metadata
        DriverInfo postInit = null;
        try {
            if (loopbackMode) {
                client.postExpectError(
                        "/initialize-driver",
                        ConformanceDriverClient.YAML_CONTENT_TYPE,
                        ConformanceKit.loopbackYaml(bundle, "mode: invalid-mode\n")
                                .getBytes(StandardCharsets.UTF_8),
                        400,
                        ErrorResponse.Kind.INVALID_REQUEST);
                client.stopAll();
            }

            client.initializeDriver(driverYaml);
            postInit = client.info();
            DriverCapabilities postInitCapabilities = postInit.capabilities();
            if (postInitCapabilities == null) {
                return new InitializeResult(
                        CheckResult.fail(
                                "proto-init-errors",
                                "Inline YAML init, post-init /info, and 400 invalid_request checks",
                                clauses,
                                "Post-init GET /info omitted capabilities"),
                        postInit);
            }
            // Loopback mode never runs the telemetry scenario, so it must not claim the capability
            if (loopbackMode && postInitCapabilities.partitionTelemetry()) {
                return new InitializeResult(
                        CheckResult.fail(
                                "proto-init-errors",
                                "Inline YAML init, post-init /info, and 400 invalid_request checks",
                                clauses,
                                "The loopback driver must not advertise partitionTelemetry=true"),
                        postInit);
            }

            client.postExpectError(
                    "/create-topics",
                    ConformanceDriverClient.JSON_CONTENT_TYPE,
                    "{malformed".getBytes(StandardCharsets.UTF_8),
                    400,
                    ErrorResponse.Kind.INVALID_REQUEST);
            client.postExpectError(
                    "/set-phase",
                    ConformanceDriverClient.JSON_CONTENT_TYPE,
                    "null".getBytes(StandardCharsets.UTF_8),
                    400,
                    ErrorResponse.Kind.INVALID_REQUEST);

            ProducerWorkAssignment shortVerifyPayload =
                    new ProducerWorkAssignment(
                            PayloadTemplates.of(List.of(new byte[19]), null),
                            10.0,
                            KeyDistributorType.NO_KEY,
                            null,
                            true);
            client.postExpectError(
                    "/start-load",
                    ConformanceDriverClient.JSON_CONTENT_TYPE,
                    io.github.mihkels.omb.worker.jackson.ObjectMappers.DEFAULT
                            .writer()
                            .writeValueAsBytes(shortVerifyPayload),
                    400,
                    ErrorResponse.Kind.INVALID_REQUEST);

            String mismatchedWeights =
                    "{\"payloadData\":[\"AQ==\",\"Ag==\"],\"publishRate\":10.0,"
                            + "\"keyDistributorType\":\"NO_KEY\",\"payloadWeights\":[1]}";
            client.postExpectError(
                    "/start-load",
                    ConformanceDriverClient.JSON_CONTENT_TYPE,
                    mismatchedWeights.getBytes(StandardCharsets.UTF_8),
                    400,
                    ErrorResponse.Kind.INVALID_REQUEST);

            String invalidZipf =
                    "{\"payloadData\":[\"AQ==\"],\"publishRate\":10.0,"
                            + "\"keyDistributorType\":\"ZIPFIAN\",\"keyDistribution\":{\"keys\":0,\"exponent\":0.99}}";
            client.postExpectError(
                    "/start-load",
                    ConformanceDriverClient.JSON_CONTENT_TYPE,
                    invalidZipf.getBytes(StandardCharsets.UTF_8),
                    400,
                    ErrorResponse.Kind.INVALID_REQUEST);

            String invalidHeaders =
                    "{\"payloadData\":[\"AQ==\"],\"publishRate\":10.0,"
                            + "\"keyDistributorType\":\"NO_KEY\",\"headers\":{\"count\":0,\"valueSize\":4}}";
            client.postExpectError(
                    "/start-load",
                    ConformanceDriverClient.JSON_CONTENT_TYPE,
                    invalidHeaders.getBytes(StandardCharsets.UTF_8),
                    400,
                    ErrorResponse.Kind.INVALID_REQUEST);

            return new InitializeResult(
                    CheckResult.pass(
                            "proto-init-errors",
                            "Inline YAML init, post-init /info, and 400 invalid_request checks",
                            clauses,
                            "Inline YAML initialized, post-init /info populated, 400 invalid_request validated"),
                    postInit);
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return new InitializeResult(
                    CheckResult.fail(
                            "proto-init-errors",
                            "Inline YAML init, post-init /info, and 400 invalid_request checks",
                            clauses,
                            describe(e)),
                    postInit);
        }
    }

    private CheckResult checkCapabilities(
            ConformanceDriverClient client, DriverCapabilities capabilities, String driverYaml) {
        List<String> clauses = List.of("SEM-ERR-02", "SEM-ERR-05", "SEM-ERR-06");
        try {
            var writer = io.github.mihkels.omb.worker.jackson.ObjectMappers.DEFAULT.writer();
            if (!capabilities.headers()) {
                ProducerWorkAssignment withHeaders =
                        new ProducerWorkAssignment(
                                PayloadTemplates.of(List.of(new byte[32]), null),
                                10.0,
                                KeyDistributorType.NO_KEY,
                                null,
                                false,
                                new MessageHeaders(1, 4),
                                false);
                client.postExpectError(
                        "/start-load",
                        ConformanceDriverClient.JSON_CONTENT_TYPE,
                        writer.writeValueAsBytes(withHeaders),
                        400,
                        ErrorResponse.Kind.UNSUPPORTED);
            }
            if (!capabilities.partitionTelemetry()) {
                ConsumerAssignment consumerTelemetry = new ConsumerAssignment();
                consumerTelemetry.partitionTelemetry = true;
                consumerTelemetry.topicsSubscriptions = List.of(new TopicSubscription("t-cap", "sub-cap"));
                client.postExpectError(
                        "/create-consumers",
                        ConformanceDriverClient.JSON_CONTENT_TYPE,
                        writer.writeValueAsBytes(consumerTelemetry),
                        400,
                        ErrorResponse.Kind.UNSUPPORTED);

                ProducerWorkAssignment producerTelemetry =
                        new ProducerWorkAssignment(
                                PayloadTemplates.of(List.of(new byte[32]), null),
                                10.0,
                                KeyDistributorType.NO_KEY,
                                null,
                                false,
                                null,
                                true);
                client.postExpectError(
                        "/start-load",
                        ConformanceDriverClient.JSON_CONTENT_TYPE,
                        writer.writeValueAsBytes(producerTelemetry),
                        400,
                        ErrorResponse.Kind.UNSUPPORTED);
            }
            if (!capabilities.sharedSubscriptions()) {
                ConsumerAssignment sharedFlag = new ConsumerAssignment();
                sharedFlag.sharedSubscriptions = true;
                sharedFlag.topicsSubscriptions = List.of(new TopicSubscription("t-cap", "sub-cap"));
                client.postExpectError(
                        "/create-consumers",
                        ConformanceDriverClient.JSON_CONTENT_TYPE,
                        writer.writeValueAsBytes(sharedFlag),
                        400,
                        ErrorResponse.Kind.UNSUPPORTED);

                ConsumerAssignment duplicatePair = new ConsumerAssignment();
                duplicatePair.topicsSubscriptions =
                        List.of(
                                new TopicSubscription("t-cap", "sub-cap"),
                                new TopicSubscription("t-cap", "sub-cap"));
                client.postExpectError(
                        "/create-consumers",
                        ConformanceDriverClient.JSON_CONTENT_TYPE,
                        writer.writeValueAsBytes(duplicatePair),
                        400,
                        ErrorResponse.Kind.UNSUPPORTED);
            }
            if (capabilities.headers() || capabilities.sharedSubscriptions()) {
                verifyAdvertisedCapabilitiesAccepted(client, capabilities, driverYaml);
            }
            return CheckResult.pass(
                    "proto-capabilities",
                    "Capability enforcement matches GET /info",
                    clauses,
                    "Verified capability enforcement for " + capabilities);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return CheckResult.fail(
                    "proto-capabilities", "Capability enforcement matches GET /info", clauses, describe(e));
        } catch (IOException | RuntimeException e) {
            return CheckResult.fail(
                    "proto-capabilities", "Capability enforcement matches GET /info", clauses, describe(e));
        }
    }

    private static boolean restoreDriver(ConformanceDriverClient client, String driverYaml) {
        try {
            client.stopAll();
            client.initializeDriver(driverYaml);
            return true;
        } catch (InterruptedException _) {
            Thread.currentThread().interrupt();
            return false;
        } catch (IOException | RuntimeException _) {
            return false;
        }
    }

    // Uses advertised capabilities on a real topic, then restores a fresh initialized driver
    private static void verifyAdvertisedCapabilitiesAccepted(
            ConformanceDriverClient client, DriverCapabilities capabilities, String driverYaml)
            throws IOException, InterruptedException {
        String topic = client.createTopics(new TopicsInfo(1, 1)).getFirst();
        ConsumerAssignment consumers = new ConsumerAssignment();
        consumers.sharedSubscriptions = capabilities.sharedSubscriptions();
        consumers.topicsSubscriptions.add(new TopicSubscription(topic, "proto-cap-sub"));
        if (capabilities.sharedSubscriptions()) {
            consumers.topicsSubscriptions.add(new TopicSubscription(topic, "proto-cap-sub"));
        }
        client.createConsumers(consumers);
        client.createProducers(List.of(topic));
        if (capabilities.headers()) {
            client.startLoad(
                    new ProducerWorkAssignment(
                            PayloadTemplates.of(List.of(new byte[32]), null),
                            10.0,
                            KeyDistributorType.NO_KEY,
                            null,
                            false,
                            new MessageHeaders(1, 4),
                            false));
        }
        client.stopAll();
        client.initializeDriver(driverYaml);
    }

    private CheckResult checkWindowConsumptionAndStopAll(
            ConformanceDriverClient client, String driverYaml, @Nullable DriverInfo postInitInfo) {
        List<String> clauses =
                List.of(
                        "PROTO-HTTP-03",
                        "PROTO-HTTP-06",
                        "SEM-MSG-06",
                        "SEM-MSG-07",
                        "SEM-MSG-09",
                        "SEM-RATE-07",
                        "SEM-LAT-07",
                        "SEM-LAT-08",
                        "SEM-LAT-09",
                        "SEM-LAT-11",
                        "SEM-STAT-05",
                        "SEM-ERR-03");
        try {
            List<String> topics = client.createTopics(new TopicsInfo(2, 1));
            if (topics.size() != 2) {
                return CheckResult.fail(
                        "proto-windows-stop",
                        "Topics, probes, windows, second start-load refusal, stop-all",
                        clauses,
                        "Expected 2 created topics, got " + topics);
            }
            for (int i = 0; i < topics.size(); i++) {
                var matcher = TOPIC_NAME_PATTERN.matcher(topics.get(i));
                if (!matcher.matches() || Integer.parseInt(matcher.group(1)) != i) {
                    return CheckResult.fail(
                            "proto-windows-stop",
                            "Topics, probes, windows, second start-load refusal, stop-all",
                            clauses,
                            "Topic name at index " + i + " violates SEM-MSG-06 format: " + topics.get(i));
                }
            }

            ConsumerAssignment consumers = new ConsumerAssignment();
            consumers.verifyDelivery = true;
            for (String topic : topics) {
                consumers.topicsSubscriptions.add(new TopicSubscription(topic, "proto-sub"));
            }
            client.createConsumers(consumers);
            client.createProducers(topics);
            client.probeProducers();

            CountersStats afterProbe = client.countersStats();
            PeriodStats probePeriod = client.periodStats();
            if (afterProbe.messagesSent() < topics.size()
                    || afterProbe.verifiedSent() != 0
                    || probePeriod.messagesSent() != 0
                    || probePeriod.bytesSent() != 0
                    || probePeriod.publishLatency().getTotalCount() != 0) {
                return CheckResult.fail(
                        "proto-windows-stop",
                        "Topics, probes, windows, second start-load refusal, stop-all",
                        clauses,
                        "Readiness probe violated SEM-MSG-07 accounting: counters="
                                + afterProbe
                                + " period="
                                + probePeriod);
            }

            client.resetStats();
            ProducerWorkAssignment load =
                    new ProducerWorkAssignment(
                            PayloadTemplates.of(List.of(new byte[64]), null),
                            40.0,
                            KeyDistributorType.NO_KEY,
                            null,
                            true);
            client.startLoad(load);

            client.postExpectError(
                    "/start-load",
                    ConformanceDriverClient.JSON_CONTENT_TYPE,
                    io.github.mihkels.omb.worker.jackson.ObjectMappers.DEFAULT
                            .writer()
                            .writeValueAsBytes(load),
                    500,
                    ErrorResponse.Kind.INTERNAL);

            Thread.sleep(300);
            client.setPhase(RunPhase.DELIVERY_DRAIN);
            awaitSendAndDeliveryQuiescence(client);

            verifyStatsWindowsAndStopAll(client, driverYaml, postInitInfo);

            return CheckResult.pass(
                    "proto-windows-stop",
                    "Topics, probes, windows, second start-load refusal, stop-all",
                    clauses,
                    "All OpenAPI responses, window resets, probes, and stop-all lifecycle checks passed");
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return CheckResult.fail(
                    "proto-windows-stop",
                    "Topics, probes, windows, second start-load refusal, stop-all",
                    clauses,
                    describe(e));
        }
    }

    // DELIVERY_DRAIN lets outstanding sends finish, so wait until acknowledgements and deliveries
    // stop
    private static void awaitSendAndDeliveryQuiescence(ConformanceDriverClient client)
            throws IOException, InterruptedException {
        long deadline = System.nanoTime() + QUIESCENCE_TIMEOUT.toNanos();
        CountersStats previous = null;
        CountersStats current = null;
        long remaining;
        // Each read gets only the remaining budget, and a read that returns past the deadline does
        // not count
        while ((remaining = deadline - System.nanoTime()) > 0) {
            current = client.countersStats(Duration.ofNanos(remaining));
            if (System.nanoTime() >= deadline) {
                break;
            }
            if (current.equals(previous)
                    && current.messagesReceived() >= current.messagesSent()
                    && current.delivered() >= current.verifiedSent()) {
                return;
            }
            previous = current;
            TimeUnit.NANOSECONDS.sleep(
                    Math.min(TimeUnit.MILLISECONDS.toNanos(200), Math.max(0, deadline - System.nanoTime())));
        }
        throw new IllegalStateException(
                "Sends and deliveries did not settle within "
                        + QUIESCENCE_TIMEOUT.toSeconds()
                        + " s after DELIVERY_DRAIN: "
                        + current);
    }

    private static void verifyStatsWindowsAndStopAll(
            ConformanceDriverClient client, String driverYaml, @Nullable DriverInfo postInitInfo)
            throws IOException, InterruptedException {
        PeriodStats period1 = client.periodStats();
        if (period1.messagesSent() <= 0 || period1.publishLatency().getTotalCount() <= 0) {
            throw new IllegalStateException(
                    "Expected sent messages and latency samples in first /period-stats, got " + period1);
        }
        verifyWorkerLoad(period1.load());
        verifyHistogramDigits(period1.publishLatency(), "period.publishLatency");

        PeriodStats period2 = client.periodStats();
        if (period2.messagesSent() != 0 || period2.publishLatency().getTotalCount() != 0) {
            throw new IllegalStateException("Second /period-stats was not consumed/reset: " + period2);
        }

        CumulativeLatencies cum1 = client.cumulativeLatencies();
        if (cum1.publishLatency.getTotalCount() <= 0) {
            throw new IllegalStateException("Polling /period-stats must not clear /cumulative-latencies");
        }
        CumulativeLatencies cum2 = client.cumulativeLatencies();
        if (cum2.publishLatency.getTotalCount() != 0) {
            throw new IllegalStateException("Second /cumulative-latencies was not consumed/reset");
        }

        client.stopAll();
        DriverInfo postStopInfo = client.info();
        if (postInitInfo != null
                && (!java.util.Objects.equals(postInitInfo.client(), postStopInfo.client())
                        || !java.util.Objects.equals(
                                postInitInfo.capabilities(), postStopInfo.capabilities()))) {
            throw new IllegalStateException(
                    "Post-stop /info changed: before=" + postInitInfo + " after=" + postStopInfo);
        }

        client.initializeDriver(driverYaml);
        CountersStats afterStop = client.countersStats();
        if (afterStop.messagesSent() != 0
                || afterStop.messagesReceived() != 0
                || afterStop.verifiedSent() != 0
                || afterStop.delivered() != 0) {
            throw new IllegalStateException(
                    "Counters were not reset to 0 after clean stop-all: " + afterStop);
        }
        client.stopAll();
    }

    private CheckResult checkStdinEofExit(DriverChildProcess child) {
        List<String> clauses = List.of("PROTO-LAUNCH-06");
        try {
            int exitCode = child.closeStdinAndAwaitExit(EXIT_TIMEOUT);
            if (exitCode != 0) {
                return CheckResult.fail(
                        "proto-stdin-eof",
                        "Clean exit status 0 on stdin EOF",
                        clauses,
                        "Expected exit status 0 on stdin EOF, got " + exitCode);
            }
            return CheckResult.pass(
                    "proto-stdin-eof",
                    "Clean exit status 0 on stdin EOF",
                    clauses,
                    "Driver exited cleanly with status 0 on stdin EOF");
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return CheckResult.fail(
                    "proto-stdin-eof", "Clean exit status 0 on stdin EOF", clauses, describe(e));
        }
    }

    private static void verifyWorkerLoad(@Nullable WorkerLoad load) {
        if (load == null) {
            return;
        }
        if (!Double.isFinite(load.cpu()) || load.cpu() < 0.0 || load.cpu() > 1.0) {
            throw new IllegalStateException("Invalid PeriodStats.load.cpu: " + load.cpu());
        }
        Double gc = load.gc();
        if (gc != null && (!Double.isFinite(gc) || gc < 0.0 || gc > 1.0)) {
            throw new IllegalStateException("Invalid PeriodStats.load.gc: " + gc);
        }
    }

    private static void verifyHistogramDigits(Histogram histogram, String name) {
        if (histogram.getNumberOfSignificantValueDigits() != 4) {
            throw new IllegalStateException(
                    name
                            + " expected 4 significant digits, got "
                            + histogram.getNumberOfSignificantValueDigits());
        }
    }

    private static String describe(Throwable error) {
        String message = error.getMessage();
        return message == null || message.isBlank() ? error.toString() : message;
    }

    private static void deleteQuietly(@Nullable Path dir) {
        if (dir == null || !Files.exists(dir)) {
            return;
        }
        try (var stream = Files.walk(dir)) {
            for (Path p : stream.sorted(java.util.Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(p);
            }
        } catch (IOException _) {
            // Best effort cleanup
        }
    }
}
