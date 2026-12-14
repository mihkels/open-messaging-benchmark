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
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import io.github.mihkels.omb.utils.distributor.KeyDistributorType;
import io.github.mihkels.omb.worker.commands.ConsumerAssignment;
import io.github.mihkels.omb.worker.commands.CountersStats;
import io.github.mihkels.omb.worker.commands.CumulativeLatencies;
import io.github.mihkels.omb.worker.commands.DriverCapabilities;
import io.github.mihkels.omb.worker.commands.DriverInfo;
import io.github.mihkels.omb.worker.commands.ErrorResponse;
import io.github.mihkels.omb.worker.commands.PeriodStats;
import io.github.mihkels.omb.worker.commands.ProducerWorkAssignment;
import io.github.mihkels.omb.worker.commands.RunContext;
import io.github.mihkels.omb.worker.commands.RunPhase;
import io.github.mihkels.omb.worker.commands.SdkInfo;
import io.github.mihkels.omb.worker.commands.TopicSubscription;
import io.github.mihkels.omb.worker.commands.TopicsInfo;
import io.github.mihkels.omb.worker.jackson.ObjectMappers;
import io.javalin.Javalin;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import org.HdrHistogram.Histogram;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

class WorkerHttpRoundTripTest {
    @TempDir Path directory;

    private final Worker worker = mock(Worker.class);
    private final WorkerHandler handler = new WorkerHandler(worker);
    private Javalin app;
    private HttpWorkerClient remote;
    private String host;

    @BeforeEach
    void startServer() {
        app =
                Javalin.create(config -> {
                    config.startup.showJavalinBanner = false;
                    handler.configure(config);
                });
        app.start("127.0.0.1", 0);
        host = "http://127.0.0.1:" + app.port();
        remote = new HttpWorkerClient(host);
    }

    @AfterEach
    void closeResources() throws Exception {
        try {
            if (remote != null) {
                remote.close();
            }
        } finally {
            try {
                if (app != null) {
                    app.stop();
                }
            } finally {
                handler.close();
                verify(worker).close();
            }
        }
    }

    @Test
    void roundTripsTopicProducerConsumerAndControlEndpoints() {
        TopicsInfo info = new TopicsInfo(2, 7);
        List<String> topics = List.of("topic-α", "topic-\"quoted\"");
        when(worker.createTopics(any())).thenReturn(topics);
        assertThat(remote.id()).isEqualTo(host);
        remote.setRunContext(new RunContext("018f0000-0000-7000-8000-000000000001", "workload-α"));
        remote.setPhase(RunPhase.BACKLOG_DRAIN);
        assertThat(remote.createTopics(info)).containsExactlyElementsOf(topics);
        ArgumentCaptor<TopicsInfo> capturedInfo = ArgumentCaptor.forClass(TopicsInfo.class);
        verify(worker).createTopics(capturedInfo.capture());
        verify(worker)
                .setRunContext(new RunContext("018f0000-0000-7000-8000-000000000001", "workload-α"));
        verify(worker).setPhase(RunPhase.BACKLOG_DRAIN);
        assertThat(capturedInfo.getValue()).usingRecursiveComparison().isEqualTo(info);

        ConsumerAssignment consumers = new ConsumerAssignment();
        consumers.topicsSubscriptions =
                List.of(
                        new TopicSubscription(topics.get(0), "subscription-1"),
                        new TopicSubscription(topics.get(0), "subscription-2"),
                        new TopicSubscription(topics.get(1), "subscription-1"));
        ProducerWorkAssignment load =
                new ProducerWorkAssignment(
                        List.of(new byte[] {0, 1, -1}, new byte[] {2, 3}),
                        123.5,
                        KeyDistributorType.NO_KEY,
                        new int[] {3, 1});
        remote.createProducers(topics);
        remote.createConsumers(consumers);
        remote.probeProducers();
        remote.startLoad(load);
        remote.adjustPublishRate(456.75);
        remote.pauseConsumers();
        remote.resumeConsumers();
        remote.resetStats();
        remote.stopAll();

        verify(worker).createProducers(topics);
        ArgumentCaptor<ConsumerAssignment> capturedConsumers =
                ArgumentCaptor.forClass(ConsumerAssignment.class);
        verify(worker).createConsumers(capturedConsumers.capture());
        assertThat(capturedConsumers.getValue()).usingRecursiveComparison().isEqualTo(consumers);
        ArgumentCaptor<ProducerWorkAssignment> capturedLoad =
                ArgumentCaptor.forClass(ProducerWorkAssignment.class);
        verify(worker).startLoad(capturedLoad.capture());
        assertThat(capturedLoad.getValue()).usingRecursiveComparison().isEqualTo(load);
        verify(worker).probeProducers();
        verify(worker).adjustPublishRate(456.75);
        verify(worker).pauseConsumers();
        verify(worker).resumeConsumers();
        verify(worker).resetStats();
        verify(worker).stopAll();
        verifyNoMoreInteractions(worker);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void transfersConfigurationBytesAndDeletesServerCopyEvenWhenInitializationFails(boolean fail)
            throws Exception {
        Path config = directory.resolve("driver.yaml");
        byte[] content =
                "name: fixture-α\npassword: \"quoted\"\n".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        Files.write(config, content);
        AtomicReference<Path> serverCopy = new AtomicReference<>();
        doAnswer(
                        invocation -> {
                            Path path = invocation.getArgument(0);
                            serverCopy.set(path);
                            assertThat(path).isNotEqualTo(config);
                            assertThat(Files.readAllBytes(path)).containsExactly(content);
                            if (fail) {
                                throw new IOException("driver initialization rejected");
                            }
                            return null;
                        })
                .when(worker)
                .initializeDriver(any());

        if (fail) {
            assertThatThrownBy(() -> remote.initializeDriver(config))
                    .isExactlyInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("HTTP post " + host + WorkerHandler.INITIALIZE_DRIVER)
                    .hasMessageContaining("code 500 (internal): driver initialization rejected");
        } else {
            remote.initializeDriver(config);
        }
        assertThat(serverCopy.get()).isNotNull().doesNotExist();
        assertThat(Files.readAllBytes(config)).containsExactly(content);
        verify(worker).initializeDriver(serverCopy.get());
    }

    @Test
    void roundTripsEveryStatisticsFieldAndHistogram() {
        Histogram publish = histogram(11, 33);
        Histogram delay = histogram(22, 44);
        Histogram endToEnd = histogram(55, 77);
        Histogram schedule = histogram(33, 77);
        PeriodStats period =
                new PeriodStats(1, 2, 3, 4, 5, 6, 7, 8, publish, delay, endToEnd, schedule, null, null);
        CumulativeLatencies cumulative = new CumulativeLatencies();
        cumulative.publishLatency = publish;
        cumulative.publishDelayLatency = delay;
        cumulative.endToEndLatency = endToEnd;
        cumulative.publishScheduleLatency = schedule;
        CountersStats counters = new CountersStats(123, 17, 91);
        when(worker.getPeriodStats()).thenReturn(period);
        when(worker.getCumulativeLatencies()).thenReturn(cumulative);
        when(worker.getCountersStats()).thenReturn(counters);

        assertThat(remote.getPeriodStats()).isEqualTo(period);
        assertThat(remote.getCountersStats()).isEqualTo(counters);
        CumulativeLatencies received = remote.getCumulativeLatencies();
        assertThat(received.publishLatency).isEqualTo(publish);
        assertThat(received.publishDelayLatency).isEqualTo(delay);
        assertThat(received.endToEndLatency).isEqualTo(endToEnd);
        assertThat(received.publishScheduleLatency).isEqualTo(schedule);
        received.publishLatency.reset();
        assertThat(publish.getTotalCount()).isEqualTo(2);
        verify(worker).getPeriodStats();
        verify(worker).getCountersStats();
        verify(worker).getCumulativeLatencies();
        verifyNoMoreInteractions(worker);
    }

    @Test
    void roundTripsInfoAndFallsBackCleanlyOn404AndRejectsInvalidPayloads() throws Exception {
        DriverInfo preInit = new DriverInfo(1, new SdkInfo("java", "0.6.0"), "java");
        DriverInfo postInit =
                new DriverInfo(
                        1,
                        new SdkInfo("java", "0.6.0"),
                        "java",
                        "kafka-clients 4.0.0",
                        new DriverCapabilities(true, false, true));
        when(worker.info()).thenReturn(Optional.empty(), Optional.of(preInit), Optional.of(postInit));

        assertThat(remote.info()).isEmpty();
        assertThat(remote.info()).contains(preInit);
        assertThat(remote.info()).contains(postInit);

        AtomicReference<String> body = new AtomicReference<>("{not-json");
        Javalin custom =
                Javalin.create(config -> {
                    config.startup.showJavalinBanner = false;
                    config.routes.get(WorkerHandler.INFO, ctx -> ctx.status(200).result(body.get()));
                });
        try {
            custom.start("127.0.0.1", 0);
            String customHost = "http://127.0.0.1:" + custom.port();
            try (HttpWorkerClient client = new HttpWorkerClient(customHost)) {
                assertThatThrownBy(client::info)
                        .isExactlyInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("Invalid /info response");

                body.set(
                        """
                        {"protocolVersion":0,"sdk":{"language":"java","version":"0.6.0"},"runtime":"java"}
                        """);
                assertThatThrownBy(client::info)
                        .isExactlyInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("Invalid /info response");
            }
        } finally {
            custom.stop();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"topics", "stats", "reset", "stop"})
    void mapsWorkerFailuresToHttpErrorsWithoutCompletionExceptionWrappers(String operation) {
        IllegalStateException failure =
                new IllegalStateException("worker rejected request", new IOException("driver cause"));
        IOException cleanup = new IOException("cleanup failure");
        failure.addSuppressed(cleanup);
        cleanup.addSuppressed(failure);
        String path;
        String method;
        org.assertj.core.api.ThrowableAssert.ThrowingCallable request;
        switch (operation) {
            case "topics" -> {
                when(worker.createTopics(any())).thenThrow(failure);
                path = WorkerHandler.CREATE_TOPICS;
                method = "post";
                request = () -> remote.createTopics(new TopicsInfo(1, 1));
            }
            case "stats" -> {
                when(worker.getPeriodStats()).thenThrow(failure);
                path = WorkerHandler.PERIOD_STATS;
                method = "get";
                request = remote::getPeriodStats;
            }
            case "reset" -> {
                doThrow(failure).when(worker).resetStats();
                path = WorkerHandler.RESET_STATS;
                method = "post";
                request = remote::resetStats;
            }
            default -> {
                doThrow(failure).when(worker).stopAll();
                path = WorkerHandler.STOP_ALL;
                method = "post";
                request = remote::stopAll;
            }
        }
        assertThatThrownBy(request)
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessage(
                        "HTTP "
                                + method
                                + " "
                                + host
                                + path
                                + " failed with code 500 (internal): worker rejected request"
                                + " | caused by: driver cause"
                                + " | suppressed: cleanup failure")
                .hasNoCause();
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "temporarily unavailable"})
    void reportsNon500StatusesWithAndWithoutResponseBodies(String body) throws Exception {
        Javalin unavailable =
                Javalin.create(config -> {
                    config.startup.showJavalinBanner = false;
                    config.routes.get(WorkerHandler.COUNTERS_STATS, ctx -> ctx.status(503).result(body));
                    config.routes.post(WorkerHandler.RESET_STATS, ctx -> ctx.status(503).result(body));
                    config.routes.post(WorkerHandler.CREATE_TOPICS, ctx -> ctx.status(503).result(body));
                    config.routes.post(WorkerHandler.STOP_ALL, ctx -> ctx.status(503).result(body));
                });
        try {
            unavailable.start("127.0.0.1", 0);
            String unavailableHost = "http://127.0.0.1:" + unavailable.port();
            try (HttpWorkerClient client = new HttpWorkerClient(unavailableHost)) {
                String suffix = " failed with code 503" + (body.isEmpty() ? "" : ": " + body);
                assertThatThrownBy(client::getCountersStats)
                        .hasMessage("HTTP get " + unavailableHost + WorkerHandler.COUNTERS_STATS + suffix);
                assertThatThrownBy(client::resetStats)
                        .hasMessage("HTTP post " + unavailableHost + WorkerHandler.RESET_STATS + suffix);
                assertThatThrownBy(() -> client.createTopics(new TopicsInfo(1, 1)))
                        .hasMessage("HTTP post " + unavailableHost + WorkerHandler.CREATE_TOPICS + suffix);
                assertThatThrownBy(client::stopAll)
                        .hasMessage("HTTP post " + unavailableHost + WorkerHandler.STOP_ALL + suffix);
            }
        } finally {
            unavailable.stop();
        }
    }

    @Test
    void passesEmptyPayloadsToWorkerValidation() {
        doThrow(new IllegalArgumentException("payload list must not be empty"))
                .when(worker)
                .startLoad(any());
        assertThatThrownBy(() ->
                        remote.startLoad(new ProducerWorkAssignment(List.of(), 10, KeyDistributorType.NO_KEY)))
                .isInstanceOf(WorkerRejectedException.class)
                .satisfies(e ->
                        assertThat(((WorkerRejectedException) e).kind())
                                .isEqualTo(ErrorResponse.Kind.INVALID_REQUEST))
                .hasMessageContaining("code 400 (invalid_request): payload list must not be empty");
        verify(worker).startLoad(any());
    }

    @Test
    void rejectsMalformedBodiesAsInvalidRequestsWithoutJavaClassNames() throws Exception {
        for (String path :
                List.of(
                        WorkerHandler.SET_RUN_ID,
                        WorkerHandler.SET_PHASE,
                        WorkerHandler.CREATE_TOPICS,
                        WorkerHandler.CREATE_PRODUCERS,
                        WorkerHandler.CREATE_CONSUMERS,
                        WorkerHandler.START_LOAD,
                        WorkerHandler.ADJUST_PUBLISH_RATE)) {
            HttpResponse<String> response = rawPost(host + path, "application/json", "null");
            assertThat(response.statusCode()).as(path).isEqualTo(400);
            assertThat(response.body()).contains("invalid_request", "The request body must not be null");
        }

        HttpResponse<String> wrongType =
                rawPost(
                        host + WorkerHandler.CREATE_TOPICS,
                        "application/json",
                        "{\"numberOfTopics\":\"many\"}");
        assertThat(wrongType.statusCode()).isEqualTo(400);
        assertThat(wrongType.body())
                .contains("Invalid value numberOfTopics")
                .doesNotContain("io.github");
    }

    @Test
    void acceptsAStartLoadLargerThanOneMegabyte() {
        remote.startLoad(
                new ProducerWorkAssignment(List.of(new byte[2_000_000]), 10, KeyDistributorType.NO_KEY));
        verify(worker).startLoad(any());
    }

    @Test
    void returnsJsonErrorResponsesWithoutJavaClassNamesForUnsupportedCapabilities() throws Exception {
        doThrow(new UnsupportedCapabilityException("Driver does not support message headers"))
                .when(worker)
                .startLoad(any());
        assertThatThrownBy(() ->
                        remote.startLoad(
                                new ProducerWorkAssignment(List.of(new byte[1]), 10, KeyDistributorType.NO_KEY)))
                .isInstanceOf(WorkerRejectedException.class)
                .satisfies(e ->
                        assertThat(((WorkerRejectedException) e).kind())
                                .isEqualTo(ErrorResponse.Kind.UNSUPPORTED))
                .hasMessageContaining("code 400 (unsupported): Driver does not support message headers");

        HttpResponse<String> raw =
                rawPost(
                        host + WorkerHandler.START_LOAD,
                        "application/json",
                        "{\"payloadData\":[\"AA==\"],\"publishRate\":10,\"keyDistributorType\":\"NO_KEY\"}");
        assertThat(raw.statusCode()).isEqualTo(400);
        assertThat(raw.headers().firstValue("Content-Type"))
                .hasValueSatisfying(t -> assertThat(t).contains("application/json"));
        assertThat(raw.body()).doesNotContain("Exception", "io.github");
        ErrorResponse error = ObjectMappers.DEFAULT.mapper().readValue(raw.body(), ErrorResponse.class);
        assertThat(error)
                .isEqualTo(
                        new ErrorResponse(
                                ErrorResponse.Kind.UNSUPPORTED, "Driver does not support message headers"));
    }

    @Test
    void validatesErrorResponseFields() {
        assertThatThrownBy(() -> new ErrorResponse(null, "bad"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Error kind must not be null");
        assertThatThrownBy(() -> new ErrorResponse(ErrorResponse.Kind.INVALID_REQUEST, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Error message must not be blank");
        assertThatThrownBy(() -> new ErrorResponse(ErrorResponse.Kind.INTERNAL, "   "))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Error message must not be blank");
    }

    @Test
    void mapsCapabilitiesRejectedExceptionsAndBlankMessagesToJsonErrorResponses() {
        ProducerWorkAssignment load =
                new ProducerWorkAssignment(List.of(new byte[1]), 10, KeyDistributorType.NO_KEY);
        doThrow(new UnsupportedOperationException())
                .doThrow(new WorkerRejectedException("rejected", ErrorResponse.Kind.UNSUPPORTED))
                .doThrow(new WorkerRejectedException("bad request"))
                .doThrow(new IllegalArgumentException())
                .doThrow(new UnsupportedCapabilityException("   "))
                .doThrow(new IllegalStateException())
                .when(worker)
                .startLoad(any());

        assertThatThrownBy(() -> remote.startLoad(load))
                .isInstanceOf(WorkerRejectedException.class)
                .satisfies(e ->
                        assertThat(((WorkerRejectedException) e).kind())
                                .isEqualTo(ErrorResponse.Kind.UNSUPPORTED))
                .hasMessageContaining("code 400 (unsupported): Unsupported capability");
        assertThatThrownBy(() -> remote.startLoad(load))
                .isInstanceOf(WorkerRejectedException.class)
                .satisfies(e ->
                        assertThat(((WorkerRejectedException) e).kind())
                                .isEqualTo(ErrorResponse.Kind.UNSUPPORTED))
                .hasMessageContaining("code 400 (unsupported): rejected");
        assertThatThrownBy(() -> remote.startLoad(load))
                .isInstanceOf(WorkerRejectedException.class)
                .satisfies(e ->
                        assertThat(((WorkerRejectedException) e).kind())
                                .isEqualTo(ErrorResponse.Kind.INVALID_REQUEST))
                .hasMessageContaining("code 400 (invalid_request): bad request");
        assertThatThrownBy(() -> remote.startLoad(load))
                .isInstanceOf(WorkerRejectedException.class)
                .satisfies(e ->
                        assertThat(((WorkerRejectedException) e).kind())
                                .isEqualTo(ErrorResponse.Kind.INVALID_REQUEST))
                .hasMessageContaining("code 400 (invalid_request): Invalid request");
        assertThatThrownBy(() -> remote.startLoad(load))
                .isInstanceOf(WorkerRejectedException.class)
                .satisfies(e ->
                        assertThat(((WorkerRejectedException) e).kind())
                                .isEqualTo(ErrorResponse.Kind.UNSUPPORTED))
                .hasMessageContaining("code 400 (unsupported): Unsupported capability");
        assertThatThrownBy(() -> remote.startLoad(load))
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessageContaining("code 500 (internal): Internal server error");
    }

    @Test
    void fallsBackToRawBodyWhenErrorResponseJsonIsInvalidOrEmpty() throws Exception {
        ProducerWorkAssignment load =
                new ProducerWorkAssignment(List.of(new byte[1]), 10, KeyDistributorType.NO_KEY);
        AtomicReference<String> errorBody = new AtomicReference<>("{not-json");
        Javalin custom =
                Javalin.create(config -> {
                    config.startup.showJavalinBanner = false;
                    config.routes.post(
                            WorkerHandler.START_LOAD, ctx -> ctx.status(400).result(errorBody.get()));
                });
        try {
            custom.start("127.0.0.1", 0);
            String customHost = "http://127.0.0.1:" + custom.port();
            try (HttpWorkerClient client = new HttpWorkerClient(customHost)) {
                assertThatThrownBy(() -> client.startLoad(load))
                        .isInstanceOf(WorkerRejectedException.class)
                        .satisfies(e -> assertThat(((WorkerRejectedException) e).kind()).isNull())
                        .hasMessage(
                                "HTTP post "
                                        + customHost
                                        + WorkerHandler.START_LOAD
                                        + " failed with code 400: {not-json");

                errorBody.set("{\"kind\":\"invalid_request\",\"message\":\"   \"}");
                assertThatThrownBy(() -> client.startLoad(load))
                        .isInstanceOf(WorkerRejectedException.class)
                        .satisfies(e -> assertThat(((WorkerRejectedException) e).kind()).isNull())
                        .hasMessageContaining("failed with code 400: {\"kind\":\"invalid_request\"");

                errorBody.set("");
                assertThatThrownBy(() -> client.startLoad(load))
                        .isInstanceOf(WorkerRejectedException.class)
                        .satisfies(e -> assertThat(((WorkerRejectedException) e).kind()).isNull())
                        .hasMessage(
                                "HTTP post " + customHost + WorkerHandler.START_LOAD + " failed with code 400");
            }
        } finally {
            custom.stop();
        }
    }

    @Test
    void toleratesNotFoundOnMetricsScrapeAndFailsOnServerErrors() throws Exception {
        // WorkerHandler does not register /metrics, so hitting it directly returns 404
        assertThat(remote.scrapeMetrics()).isEmpty();

        Javalin failingMetrics =
                Javalin.create(config -> {
                    config.startup.showJavalinBanner = false;
                    config.routes.get(
                            HttpWorkerClient.METRICS_PATH, ctx -> ctx.status(500).result("scrape failed"));
                });
        try {
            failingMetrics.start("127.0.0.1", 0);
            try (HttpWorkerClient client =
                    new HttpWorkerClient("http://127.0.0.1:" + failingMetrics.port())) {
                assertThatThrownBy(client::scrapeMetrics)
                        .isExactlyInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("failed with code 500: scrape failed");
            }
        } finally {
            failingMetrics.stop();
        }
    }

    @Test
    void wrapsConnectionFailuresWithTheWorkerAddress() {
        app.stop();
        app = null;
        assertThatThrownBy(remote::getCountersStats)
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessage("HTTP get " + host + WorkerHandler.COUNTERS_STATS + " failed")
                .hasCauseInstanceOf(java.net.ConnectException.class);
    }

    @Test
    void handlerPropagatesOwnedWorkerCloseFailures() throws Exception {
        Worker ownedWorker = mock(Worker.class);
        IOException failure = new IOException("worker close failed");
        doThrow(failure).when(ownedWorker).close();
        WorkerHandler ownedHandler = new WorkerHandler(ownedWorker);
        assertThat(catchThrowable(ownedHandler::close)).isSameAs(failure);
        verify(ownedWorker).close();
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(
            strings = {
                "text/plain",
                "text/plain;charset=UTF-8",
                "application/x-www-form-urlencoded",
                "multipart/form-data; boundary=x"
            })
    void rejectsPostsWithContentTypesBrowsersSendWithoutPreflight(String contentType)
            throws Exception {
        for (String path :
                List.of(WorkerHandler.START_LOAD, WorkerHandler.SET_RUN_ID, WorkerHandler.STOP_ALL)) {
            HttpResponse<String> response = rawPost(host + path, contentType, "{}");
            assertThat(response.statusCode()).as(path).isEqualTo(415);
            assertThat(response.headers().firstValue("Access-Control-Allow-Origin")).isEmpty();
        }
        verifyNoMoreInteractions(worker);
    }

    @Test
    void rejectsSimplePostsToRoutesRegisteredAfterTheWorkerRoutes() throws Exception {
        AtomicReference<String> received = new AtomicReference<>();
        Javalin extended =
                Javalin.create(config -> {
                    config.startup.showJavalinBanner = false;
                    handler.configure(config);
                    config.routes.post("/extra", ctx -> received.set(ctx.body()));
                });
        extended.start("127.0.0.1", 0);
        try {
            String url = "http://127.0.0.1:" + extended.port() + "/extra";
            assertThat(rawPost(url, "text/plain", "\"x\"").statusCode()).isEqualTo(415);
            assertThat(received).hasNullValue();
            assertThat(rawPost(url, "application/yaml", "x").statusCode()).isEqualTo(200);
            assertThat(received).hasValue("x");
        } finally {
            extended.stop();
        }
    }

    @Test
    void rejectsRunContextWithoutRunId() throws Exception {
        assertThat(
                        rawPost(host + WorkerHandler.SET_RUN_ID, "application/json", "{\"workload\":\"w\"}")
                                .statusCode())
                .isEqualTo(400);
        verifyNoMoreInteractions(worker);
    }

    @Test
    void acceptsJsonWithParametersAndLeavesGetsUnchecked() throws Exception {
        assertThat(
                        rawPost(host + WorkerHandler.SET_RUN_ID, "Application/JSON; charset=utf-8", "\"run-1\"")
                                .statusCode())
                .isEqualTo(200);
        // A JSON string is the run id alone, as coordinators without the workload tag send it
        verify(worker).setRunContext(new RunContext("run-1", null));
        when(worker.getCountersStats()).thenReturn(new CountersStats(1, 2, 3));
        try (HttpClient client = HttpClient.newHttpClient()) {
            HttpResponse<String> response =
                    client.send(
                            HttpRequest.newBuilder(URI.create(host + WorkerHandler.COUNTERS_STATS))
                                    .header("Content-Type", "text/plain")
                                    .build(),
                            HttpResponse.BodyHandlers.ofString());
            assertThat(response.statusCode()).isEqualTo(200);
        }
    }

    private static HttpResponse<String> rawPost(String url, String contentType, String body)
            throws Exception {
        HttpRequest.Builder request =
                HttpRequest.newBuilder(URI.create(url)).POST(HttpRequest.BodyPublishers.ofString(body));
        if (contentType != null) {
            request.header("Content-Type", contentType);
        }
        try (HttpClient client = HttpClient.newHttpClient()) {
            return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
        }
    }

    private static Histogram histogram(long first, long second) {
        Histogram histogram = new Histogram(5);
        histogram.recordValue(first);
        histogram.recordValue(second);
        return histogram;
    }
}
