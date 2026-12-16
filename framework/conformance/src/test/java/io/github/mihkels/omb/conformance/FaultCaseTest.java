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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.mihkels.omb.plugin.PluginBundle;
import io.github.mihkels.omb.worker.jackson.ObjectMappers;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import org.HdrHistogram.Histogram;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Breaks one value the driver reports, behind {@link FaultProxyDriverMain}, and runs only the check
 * that reads it. Each case covers one condition of a check, so a check that stops asserting that
 * condition fails here.
 */
class FaultCaseTest {
    private static final ProtocolResponseValidator VALIDATOR = ProtocolResponseValidator.bundled();
    private static final String PERIOD = "*|GET /period-stats|";
    private static final String COUNTERS = "*|GET /counters-stats|";
    private static final String CUMULATIVE = "*|GET /cumulative-latencies|";
    private static final String AFTER_STOP = "#3|GET /counters-stats|0|";
    private static final String STOP_ALL = "|POST /stop-all|0|capture:";
    private static final String ASYNC_INIT = "mode: async|POST /initialize-driver|0|";

    /** The part of the kit a case runs, and what a detected fault looks like there. */
    enum Target {
        PROTOCOL,
        RATE,
        LATENCY,
        CLEAN_DELIVERY,
        DUPLICATES,
        REORDERING,
        DROP_STAMP,
        CAPTURE,
        STATS_ERRORS,
        PAUSE
    }

    static Stream<Arguments> faults() {
        String empty = histogram(4);
        String tiny = histogram(4, 5);
        String twoDigits = histogram(2, 30_000);
        return Stream.of(
                // ProtocolSuite: one independent fault per check, then one per windows condition.
                // Every endpoint's calls 1 and 2 are the unauthenticated probes; the driver is
                // initialized a second time after the advertised-capability check and a third
                // time after stop-all, which "#3" selects.
                proto(
                        "proto-http-auth-media",
                        "--exit-code",
                        "3",
                        "--fault",
                        "*|POST /set-phase|4|status:200",
                        "--fault",
                        "*|GET /metrics|3|status:500"),
                proto("proto-http-auth-media", "--fault", COUNTERS + "1|status:200"),
                proto("proto-http-auth-media", "--fault", "*|POST /stop-all|2|status:200"),
                proto("proto-http-auth-media", "--fault", "*|POST /set-phase|3|status:200"),
                proto(
                        "proto-http-auth-media",
                        "--fault",
                        "*|GET /info|1|header:Content-Type=application/json"),
                proto(
                        "proto-http-auth-media",
                        "--fault",
                        "*|POST /set-phase|3|header:Content-Type=text/html"),
                proto("proto-pre-init", "--fault", "*|GET /metrics|0|json:/x=1"),
                proto("proto-pre-init", "--fault", "*|GET /info|3|header:Content-Type=text/plain"),
                proto(
                        "proto-init-errors",
                        "--fault",
                        "*|GET /info|4|json:/capabilities/partitionTelemetry=true"),
                proto("proto-capabilities", "--fault", "*|POST /create-consumers|4|status:400"),
                proto("proto-capabilities", "--fault", "*|POST /start-load|8|status:400"),
                proto("proto-windows-stop", "--fault", "*|POST /create-topics|6|json:/1=\"bad-topic\""),
                proto("proto-windows-stop", "--fault", COUNTERS + "3|json:/verifiedSent=1"),
                proto("proto-windows-stop", "--fault", COUNTERS + "0|json:/messagesReceived=0"),
                proto("proto-windows-stop", "--fault", PERIOD + "3|json:/messagesSent=1"),
                proto("proto-windows-stop", "--fault", PERIOD + "3|json:/bytesSent=1"),
                proto("proto-windows-stop", "--fault", PERIOD + "3|json:/publishLatency=" + tiny),
                proto("proto-windows-stop", "--fault", PERIOD + "4|json:/messagesSent=0"),
                proto("proto-windows-stop", "--fault", PERIOD + "4|json:/load={\"cpu\":2.0}"),
                proto("proto-windows-stop", "--fault", PERIOD + "4|json:/load={\"cpu\":0.5,\"gc\":2.0}"),
                proto("proto-windows-stop", "--fault", PERIOD + "4|json:/publishLatency=" + twoDigits),
                proto("proto-windows-stop", "--fault", PERIOD + "5|json:/messagesSent=1"),
                proto("proto-windows-stop", "--fault", CUMULATIVE + "3|json:/publishLatency=" + empty),
                proto("proto-windows-stop", "--fault", CUMULATIVE + "4|json:/publishLatency=" + tiny),
                proto("proto-windows-stop", "--fault", AFTER_STOP + "json:/messagesSent=1"),
                proto("proto-windows-stop", "--fault", AFTER_STOP + "json:/messagesReceived=1"),
                proto("proto-windows-stop", "--fault", AFTER_STOP + "json:/verifiedSent=1"),
                proto("proto-windows-stop", "--fault", AFTER_STOP + "json:/delivered=1"),
                // SemanticsSuite
                of(Target.RATE, PERIOD + "1|json:/messagesSent=0"),
                of(Target.RATE, PERIOD + "1|json:/messagesSent=99"),
                of(Target.RATE, PERIOD + "2|json:/messagesSent=999"),
                of(Target.RATE, PERIOD + "4|json:/messagesSent=0"),
                of(Target.RATE, PERIOD + "4|json:/messagesSent=99"),
                of(Target.LATENCY, CUMULATIVE + "1|json:/publishLatency=" + twoDigits),
                of(Target.LATENCY, CUMULATIVE + "1|json:/publishScheduleLatency=" + histogram(4, 30_000)),
                of(Target.LATENCY, CUMULATIVE + "1|json:/publishDelayLatency=" + histogram(4, 30_000)),
                of(Target.LATENCY, CUMULATIVE + "1|json:/endToEndLatency=" + empty),
                of(Target.LATENCY, CUMULATIVE + "1|json:/endToEndLatency=" + histogram(4, 0, 0, 0)),
                // A no-op pause: delivery keeps flowing, so it never settles while "paused"
                of(Target.PAUSE, "*|POST /pause-consumers|0|skip"),
                of(Target.CLEAN_DELIVERY, COUNTERS + "0|json:/verifiedSent=1"),
                of(Target.CLEAN_DELIVERY, COUNTERS + "0|json:/delivered=99999"),
                of(Target.CLEAN_DELIVERY, COUNTERS + "0|json:/duplicated=1"),
                of(Target.CLEAN_DELIVERY, COUNTERS + "0|json:/outOfOrder=1"),
                of(Target.CLEAN_DELIVERY, "*" + STOP_ALL + "/payloadLength=1"),
                of(Target.CLEAN_DELIVERY, "*" + STOP_ALL + "/stampHex=\"00\""),
                of(Target.DUPLICATES, COUNTERS + "0|json:/delivered=99999"),
                of(Target.DUPLICATES, COUNTERS + "0|json:/duplicated=99999"),
                of(Target.DUPLICATES, COUNTERS + "0|json:/outOfOrder=1"),
                of(Target.REORDERING, COUNTERS + "0|json:/delivered=99999"),
                of(Target.REORDERING, COUNTERS + "0|json:/duplicated=1"),
                of(Target.REORDERING, COUNTERS + "0|json:/outOfOrder=99999"),
                of(Target.DROP_STAMP, COUNTERS + "0|json:/messagesReceived=99999"),
                of(Target.DROP_STAMP, COUNTERS + "0|json:/delivered=99999"),
                of(Target.CAPTURE, "roundrobin.ndjson" + STOP_ALL + "/key=\"AAAAAAAAAA\""),
                of(Target.CAPTURE, "roundrobin.ndjson|POST /stop-all|0|capture@10000:/key=\"AAAAAAAAAA\""),
                of(Target.CAPTURE, "randomnano.ndjson" + STOP_ALL + "/key=\"not base64!\""),
                of(Target.CAPTURE, "randomnano.ndjson" + STOP_ALL + "/key=\"AAAAAAAAAA\""),
                of(Target.CAPTURE, "zipf-headers.ndjson" + STOP_ALL + "/key=\"bad\""),
                of(Target.CAPTURE, "zipf-headers.ndjson" + STOP_ALL + "/key=\"zipf-0\""),
                of(Target.CAPTURE, "zipf-headers.ndjson" + STOP_ALL + "/payloadLength=1"),
                of(Target.CAPTURE, "zipf-headers.ndjson" + STOP_ALL + "/headers={}"),
                of(
                        Target.CAPTURE,
                        "zipf-headers.ndjson" + STOP_ALL + "/headers={\"a\":\"!\",\"b\":\"x\",\"c\":\"y\"}"),
                of(
                        Target.CAPTURE,
                        "zipf-headers.ndjson"
                                + STOP_ALL
                                + "/headers={\"omb_h0\":\"aaaaaa\",\"omb_h1\":\"bbbbbb\",\"omb_h2\":\"cccccc\"}"),
                of(
                        Target.CAPTURE,
                        "zipf-headers.ndjson|POST /stop-all|0|capture@64:/headers/omb_h0=\"zzzzzz\""),
                of(Target.STATS_ERRORS, ASYNC_INIT + "status:400"),
                of(Target.STATS_ERRORS, PERIOD + "1|json:/messagesSent=0"),
                of(Target.STATS_ERRORS, PERIOD + "1|json:/messageSendErrors=0"),
                of(Target.STATS_ERRORS, PERIOD + "1|json:/messagesSent=99999"),
                of(Target.STATS_ERRORS, PERIOD + "2|json:/messageSendErrors=1"),
                of(Target.STATS_ERRORS, PERIOD + "2|json:/sendErrorReasons={}"),
                of(Target.STATS_ERRORS, COUNTERS + "2|json:/messagesSent=12345"),
                of(Target.STATS_ERRORS, CUMULATIVE + "1|json:/publishLatency=" + tiny),
                of(Target.STATS_ERRORS, CUMULATIVE + "1|json:/endToEndLatency=" + tiny),
                of(Target.STATS_ERRORS, PERIOD + "3|json:/sendErrorReasons={\"QUEUE_FULL\":1}"),
                of(Target.STATS_ERRORS, COUNTERS + "3|json:/messagesSent=1"),
                of(Target.STATS_ERRORS, COUNTERS + "3|json:/messageSendErrors=1"),
                of(Target.STATS_ERRORS, PERIOD + "4|json:/sendErrorReasons={\"QUEUE_FULL\":1}"),
                of(Target.STATS_ERRORS, CUMULATIVE + "2|json:/publishLatency=" + tiny),
                of(Target.STATS_ERRORS, PERIOD + "5|json:/messagesSent=0"));
    }

    @ParameterizedTest(name = "{0} {1} {2}")
    @MethodSource("faults")
    void detectsTheFault(
            Target target, String expectedCheck, List<String> args, @TempDir Path tempDir)
            throws Exception {
        PluginBundle bundle =
                PluginBundle.load(FaultInjectionConformanceTest.proxyBundle(tempDir, args));
        SemanticsSuite semantics = new SemanticsSuite(VALIDATOR);
        switch (target) {
            case PROTOCOL -> {
                ProtocolSuite.ProtocolOutcome outcome =
                        new ProtocolSuite(VALIDATOR)
                                .run(bundle, ConformanceKit.loopbackYaml(bundle, "mode: sync\n"), true);
                assertThat(outcome.checks())
                        .filteredOn(check -> !check.passed())
                        .extracting(CheckResult::id)
                        .contains(expectedCheck);
            }
            case RATE -> assertFails(semantics.checkRateControlAndAdjustAndDrain(bundle));
            case LATENCY -> assertFails(semantics.checkInDriverStallAndDelayLatency(bundle));
            case CAPTURE -> assertFails(semantics.checkKeysHeadersAndPayloadWeightsCapture(bundle));
            case STATS_ERRORS -> assertFails(semantics.checkResetStatsAndAsyncSendErrors(bundle));
            case PAUSE ->
                    assertFails(
                            semantics.checkPauseResumeBackpressure(
                                    bundle, ConformanceKit.loopbackYaml(bundle, "mode: sync\n")));
            case CLEAN_DELIVERY ->
                    assertThatThrownBy(() -> semantics.verifyCleanDeliveryAndStamps(bundle))
                            .isInstanceOf(IllegalStateException.class)
                            .satisfies(e -> assertDetectedNotHarness(String.valueOf(e.getMessage())));
            case DUPLICATES ->
                    assertThatThrownBy(() -> semantics.verifyDuplicateFaultDelivery(bundle))
                            .isInstanceOf(IllegalStateException.class)
                            .satisfies(e -> assertDetectedNotHarness(String.valueOf(e.getMessage())));
            case REORDERING ->
                    assertThatThrownBy(() -> semantics.verifyReorderWindowDelivery(bundle))
                            .isInstanceOf(IllegalStateException.class)
                            .satisfies(e -> assertDetectedNotHarness(String.valueOf(e.getMessage())));
            case DROP_STAMP ->
                    assertThatThrownBy(() -> semantics.verifyDropStampDelivery(bundle))
                            .isInstanceOf(IllegalStateException.class)
                            .satisfies(e -> assertDetectedNotHarness(String.valueOf(e.getMessage())));
            default -> throw new IllegalArgumentException("Unknown target " + target);
        }
    }

    @Test
    void statsCheckRunsInSyncModeWhenAsyncIsRejected(@TempDir Path tempDir) throws Exception {
        PluginBundle bundle =
                PluginBundle.load(
                        FaultInjectionConformanceTest.proxyBundle(
                                tempDir,
                                List.of(
                                        "--fault",
                                        ASYNC_INIT + "status:400",
                                        "--fault",
                                        ASYNC_INIT + "header:Content-Type=application/json",
                                        "--fault",
                                        ASYNC_INIT
                                                + "body:{\"kind\":\"invalid_request\","
                                                + "\"message\":\"async unsupported\"}")));
        CheckResult result = new SemanticsSuite(VALIDATOR).checkResetStatsAndAsyncSendErrors(bundle);
        assertThat(result.passed()).as(result::toString).isTrue();
        assertThat(result.clauses()).doesNotContain("SEM-STAT-03").contains("SEM-STAT-04");
    }

    private static void assertFails(CheckResult result) {
        assertThat(result.passed()).as(result::toString).isFalse();
        assertDetectedNotHarness(result.detail());
    }

    // A case only counts when the check caught the injected value; a proxy that rejects its fault
    // syntax exits during startup
    private static void assertDetectedNotHarness(String detail) {
        assertThat(detail)
                .doesNotContain("Driver exited during startup")
                .doesNotContain("did not write port file");
    }

    private static Arguments proto(String expectedCheck, String... args) {
        return Arguments.of(Target.PROTOCOL, expectedCheck, List.of(args));
    }

    private static Arguments of(Target target, String fault) {
        return Arguments.of(target, "", List.of("--fault", fault));
    }

    // A histogram as the protocol serializes it, as a JSON string
    private static String histogram(int significantDigits, long... values) {
        Histogram histogram = new Histogram(60_000_000L, significantDigits);
        for (long value : values) {
            histogram.recordValue(value);
        }
        return ObjectMappers.DEFAULT.mapper().writeValueAsString(histogram);
    }
}
