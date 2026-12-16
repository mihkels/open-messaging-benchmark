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

import io.github.mihkels.omb.Workload;
import io.github.mihkels.omb.plugin.PluginBundle;
import io.github.mihkels.omb.utils.distributor.KeyDistribution;
import io.github.mihkels.omb.utils.distributor.KeyDistributorType;
import io.github.mihkels.omb.utils.payload.MessageHeaders;
import io.github.mihkels.omb.utils.payload.PayloadTemplates;
import io.github.mihkels.omb.worker.Worker;
import io.github.mihkels.omb.worker.commands.ConsumerAssignment;
import io.github.mihkels.omb.worker.commands.CountersStats;
import io.github.mihkels.omb.worker.commands.CumulativeLatencies;
import io.github.mihkels.omb.worker.commands.DriverCapabilities;
import io.github.mihkels.omb.worker.commands.ErrorResponse;
import io.github.mihkels.omb.worker.commands.PeriodStats;
import io.github.mihkels.omb.worker.commands.ProducerWorkAssignment;
import io.github.mihkels.omb.worker.commands.RunPhase;
import io.github.mihkels.omb.worker.commands.TopicSubscription;
import io.github.mihkels.omb.worker.commands.TopicsInfo;
import io.github.mihkels.omb.worker.jackson.ObjectMappers;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import java.util.stream.LongStream;
import org.HdrHistogram.Histogram;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * Verifies driver protocol semantics: rate control, coordinated-omission resistance under {@code
 * SIGSTOP}/{@code SIGCONT}, latency histograms, delivery stamps/windows, keys/headers/weights,
 * pause/resume backpressure, stats resets, and error counters.
 */
final class SemanticsSuite {
    // 50 ops/s over a 400ms stall leaves ~15 slots overdue by >= 100ms; requiring 10 allows for the
    // stall boundary but rejects a scheduler that sends a few late slots and skips the rest
    private static final int MIN_CATCH_UP_SENDS = 10;
    private static final Duration PAUSE_HOLD = Duration.ofSeconds(1);
    private static final int RANDOM_KEY_SAMPLE = 8;
    private static final int MAX_EXTRA_PARTIAL_WINDOWS = 3;
    private static final Duration BROKER_CATCH_UP = Duration.ofSeconds(10);
    private static final Duration STARTUP_TIMEOUT = Duration.ofSeconds(30);
    private static final Duration SETTLE_TIMEOUT = Duration.ofSeconds(10);
    private static final ObjectMapper JSON = ObjectMappers.DEFAULT.mapper();
    private static final Pattern BASE64URL_KEY_PATTERN = Pattern.compile("^[A-Za-z0-9_-]{10}$");
    private static final Pattern ZIPF_KEY_PATTERN = Pattern.compile("^zipf-([0-9]|[1-4][0-9])$");
    private static final Pattern ALPHANUMERIC_HEADER_PATTERN = Pattern.compile("^[0-9A-Za-z]{6}$");
    private static final int KEY_POOL_SIZE = 10_000;
    private static final int HEADER_MAP_COUNT = 64;

    private final ProtocolResponseValidator validator;

    SemanticsSuite(ProtocolResponseValidator validator) {
        this.validator = validator;
    }

    List<CheckResult> runLoopback(PluginBundle bundle) {
        List<CheckResult> checks = new ArrayList<>();
        checks.add(checkRateControlAndAdjustAndDrain(bundle));
        checks.add(
                checkExternalSigstopStall(
                        bundle, ConformanceKit.loopbackYaml(bundle, "mode: sync\n"), true));
        checks.add(checkInDriverStallAndDelayLatency(bundle));
        checks.add(checkDeliveryVerificationCleanDuplicatesReorderingAndDropStamp(bundle));
        checks.add(checkKeysHeadersAndPayloadWeightsCapture(bundle));
        checks.add(
                checkPauseResumeBackpressure(bundle, ConformanceKit.loopbackYaml(bundle, "mode: sync\n")));
        checks.add(checkResetStatsAndAsyncSendErrors(bundle));
        return checks;
    }

    List<CheckResult> runBroker(
            PluginBundle bundle, Path driverConfigPath, @Nullable DriverCapabilities capabilities) {
        List<CheckResult> checks = new ArrayList<>();
        String driverYaml;
        try {
            driverYaml = Files.readString(driverConfigPath);
        } catch (IOException e) {
            return List.of(
                    CheckResult.fail(
                            "sem-broker-config",
                            "Read broker driver configuration",
                            List.of("PROTO-HTTP-04"),
                            describe(e)));
        }
        checks.add(checkBrokerVerifyDeliverySmoke(bundle, driverYaml));
        checks.add(checkBrokerRateAdjustDrainAndReset(bundle, driverYaml));
        checks.add(checkPauseResumeBackpressure(bundle, driverYaml));
        checks.add(checkExternalSigstopStall(bundle, driverYaml, false));
        if (capabilities != null && capabilities.partitionTelemetry()) {
            checks.add(checkBrokerPartitionTelemetry(bundle, driverYaml));
        }
        return checks;
    }

    CheckResult checkRateControlAndAdjustAndDrain(PluginBundle bundle) {
        List<String> clauses = List.of("SEM-RATE-01", "SEM-RATE-05", "SEM-RATE-06", "SEM-RATE-07");
        try (DriverChildProcess child = DriverChildProcess.start(bundle, List.of(), STARTUP_TIMEOUT);
                ConformanceDriverClient client = clientFor(child)) {
            client.initializeDriver(ConformanceKit.loopbackYaml(bundle, "mode: sync\n"));
            List<String> topics = client.createTopics(new TopicsInfo(1, 1));
            setupTopic(client, topics.getFirst(), 1, false);
            // SEM-RATE-01: extra producers must share the one aggregate schedule, not add rate
            client.createProducers(List.of(topics.getFirst(), topics.getFirst(), topics.getFirst()));
            client.resetStats();

            client.startLoad(
                    new ProducerWorkAssignment(List.of(new byte[32]), 40.0, KeyDistributorType.NO_KEY));
            Thread.sleep(600);
            PeriodStats p1 = client.periodStats();
            if (p1.messagesSent() < 12 || p1.messagesSent() > 45) {
                return CheckResult.fail(
                        "sem-rate-control",
                        "Rate schedule, adjust-publish-rate clamping, and DELIVERY_DRAIN",
                        clauses,
                        "Expected ~24 messages in 600ms at 40 ops/s aggregate over 4 producers, got "
                                + p1.messagesSent());
            }

            client.adjustPublishRate(200.0);
            Thread.sleep(500);
            PeriodStats p2 = client.periodStats();
            if (p2.messagesSent() < 55 || p2.messagesSent() > 160) {
                return CheckResult.fail(
                        "sem-rate-control",
                        "Rate schedule, adjust-publish-rate clamping, and DELIVERY_DRAIN",
                        clauses,
                        "Expected ~100 messages in 500ms after adjustPublishRate(200) aggregate over 4"
                                + " producers, got "
                                + p2.messagesSent());
            }

            // SEM-RATE-06: adjust-publish-rate clamps requested rate to max(rate, 1.0). The new
            // schedule sends slot 0 now and slot 1 after 1s; unclamped 0.2 ops/s would wait 5s.
            client.adjustPublishRate(0.2);
            Thread.sleep(300);
            client.periodStats();
            Thread.sleep(1000);
            PeriodStats clamped = client.periodStats();
            if (clamped.messagesSent() < 1 || clamped.messagesSent() > 2) {
                return CheckResult.fail(
                        "sem-rate-control",
                        "Rate schedule, adjust-publish-rate clamping, and DELIVERY_DRAIN",
                        clauses,
                        "Expected slot 1 of the clamped 1.0 ops/s schedule 0.3-1.3s after"
                                + " adjustPublishRate(0.2), got "
                                + clamped.messagesSent()
                                + " messages");
            }

            client.setPhase(RunPhase.DELIVERY_DRAIN);
            // At the clamped 1.0 ops/s rate each of the four producers may hold a parked slot of the
            // shared schedule, so the last one may finish up to 4s later.
            Thread.sleep(4L * 1000 + 150);
            CountersStats drain1 =
                    awaitQuiescentStats(
                            client,
                            s -> s.messagesSent() > 0 && s.messagesReceived() >= s.messagesSent(),
                            "DELIVERY_DRAIN quiescent");
            Thread.sleep(250);
            CountersStats drain2 = client.countersStats();
            if (drain1.messagesSent() != drain2.messagesSent()
                    || drain2.messagesReceived() < drain2.messagesSent()) {
                return CheckResult.fail(
                        "sem-rate-control",
                        "Rate schedule, adjust-publish-rate clamping, and DELIVERY_DRAIN",
                        clauses,
                        "DELIVERY_DRAIN did not stop sends cleanly: " + drain1 + " -> " + drain2);
            }
            client.stopAll();
            return CheckResult.pass(
                    "sem-rate-control",
                    "Rate schedule, adjust-publish-rate clamping, and DELIVERY_DRAIN",
                    clauses,
                    "40->200->clamped(1.0) ops/s and DELIVERY_DRAIN verified");
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return CheckResult.fail(
                    "sem-rate-control",
                    "Rate schedule, adjust-publish-rate clamping, and DELIVERY_DRAIN",
                    clauses,
                    describe(e));
        }
    }

    private CheckResult checkExternalSigstopStall(
            PluginBundle bundle, String driverYaml, boolean loopback) {
        List<String> clauses =
                List.of("SEM-RATE-04", "SEM-LAT-01", "SEM-LAT-02", "SEM-LAT-03", "SEM-LAT-04");
        // The validated client checks every live response, including those after SIGCONT
        try (DriverChildProcess child = DriverChildProcess.start(bundle, List.of(), STARTUP_TIMEOUT);
                ConformanceDriverClient client = clientFor(child)) {
            client.initializeDriver(driverYaml);
            List<String> topics = client.createTopics(new TopicsInfo(1, 1));
            ConsumerAssignment consumers = new ConsumerAssignment();
            consumers.topicsSubscriptions = List.of(new TopicSubscription(topics.getFirst(), "sub-sig"));
            client.createConsumers(consumers);
            client.createProducers(List.of(topics.getFirst()));
            client.probeProducers();
            client.resetStats();
            client.startLoad(
                    new ProducerWorkAssignment(List.of(new byte[64]), 50.0, KeyDistributorType.NO_KEY));

            awaitCounters(
                    client,
                    s -> s.messagesSent() >= 6,
                    Duration.ofSeconds(10),
                    "baseline sends before SIGSTOP");
            client.periodStats();

            long pid = child.pid();
            // The descriptor command may be a wrapper around the process serving HTTP, so stop the tree
            long[] pids =
                    LongStream.concat(
                                    LongStream.of(pid),
                                    ProcessHandle.of(pid).stream()
                                            .flatMap(ProcessHandle::descendants)
                                            .mapToLong(ProcessHandle::pid))
                            .toArray();
            try {
                DriverChildProcess.signal("STOP", pids);
                Thread.sleep(400);
            } finally {
                // Resume even after a partial STOP; SIGCONT on a running process is harmless
                DriverChildProcess.signal("CONT", pids);
            }

            Histogram delay;
            Histogram schedule;
            Histogram publish;
            if (loopback) {
                Thread.sleep(300);
                PeriodStats afterStall = client.periodStats();
                delay = afterStall.publishDelayLatency();
                schedule = afterStall.publishScheduleLatency();
                publish = afterStall.publishLatency();
            } else {
                // A broker with slow sync acknowledgements sends the overdue slots at its own pace, so
                // accumulate period samples until enough catch-up sends arrive or the budget runs out
                long deadline = System.nanoTime() + BROKER_CATCH_UP.toNanos();
                // Auto-resizing, so any period's value range fits
                delay = new Histogram(4);
                schedule = new Histogram(4);
                publish = new Histogram(4);
                do {
                    Thread.sleep(250);
                    PeriodStats next = client.periodStats();
                    delay.add(next.publishDelayLatency());
                    schedule.add(next.publishScheduleLatency());
                    publish.add(next.publishLatency());
                } while (catchUpSends(delay) < MIN_CATCH_UP_SENDS && System.nanoTime() < deadline);
            }
            long maxDelay = delay.getMaxValue();
            long maxSchedule = schedule.getMaxValue();
            long p50Publish = publish.getValueAtPercentile(50);
            // 50 ops/s over a 400ms stall leaves ~15 slots overdue by >= 100ms; all must still be sent
            long delayedSamples = catchUpSends(delay);

            if (maxDelay < 250_000L || maxSchedule < 250_000L) {
                return CheckResult.fail(
                        "sem-sigstop-stall",
                        "External SIGSTOP/SIGCONT stall preserves schedule without coordinated omission",
                        clauses,
                        "Expected delay/schedule max >= 250000 us after 400ms SIGSTOP, got delayMax="
                                + maxDelay
                                + " scheduleMax="
                                + maxSchedule);
            }
            if (delayedSamples < MIN_CATCH_UP_SENDS) {
                return CheckResult.fail(
                        "sem-sigstop-stall",
                        "External SIGSTOP/SIGCONT stall preserves schedule without coordinated omission",
                        clauses,
                        "Expected >= "
                                + MIN_CATCH_UP_SENDS
                                + " catch-up sends delayed >= 100000 us after 400ms SIGSTOP, got "
                                + delayedSamples
                                + " (late slots skipped or re-anchored)");
            }
            // Broker acknowledgement latency has no absolute bound (SEM-LAT-02); loopback acks at once
            if (loopback && p50Publish >= 100_000L) {
                return CheckResult.fail(
                        "sem-sigstop-stall",
                        "External SIGSTOP/SIGCONT stall preserves schedule without coordinated omission",
                        clauses,
                        "Expected publishLatency p50 < 100000 us (measuring ack-send only), got " + p50Publish);
            }
            client.stopAll();
            return CheckResult.pass(
                    "sem-sigstop-stall",
                    "External SIGSTOP/SIGCONT stall preserves schedule without coordinated omission",
                    clauses,
                    "SIGSTOP 400ms reflected in delayMax="
                            + maxDelay
                            + "us scheduleMax="
                            + maxSchedule
                            + "us delayedSamples="
                            + delayedSamples
                            + " publishP50="
                            + p50Publish
                            + "us");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return CheckResult.fail(
                    "sem-sigstop-stall",
                    "External SIGSTOP/SIGCONT stall preserves schedule without coordinated omission",
                    clauses,
                    describe(e));
        } catch (IOException | RuntimeException e) {
            return CheckResult.fail(
                    "sem-sigstop-stall",
                    "External SIGSTOP/SIGCONT stall preserves schedule without coordinated omission",
                    clauses,
                    describe(e));
        }
    }

    private static long catchUpSends(Histogram delay) {
        return delay.getCountBetweenValues(100_000L, Math.max(100_000L, delay.getMaxValue()));
    }

    CheckResult checkInDriverStallAndDelayLatency(PluginBundle bundle) {
        List<String> clauses =
                List.of(
                        "SEM-RATE-04",
                        "SEM-LAT-01",
                        "SEM-LAT-02",
                        "SEM-LAT-03",
                        "SEM-LAT-04",
                        "SEM-LAT-05",
                        "SEM-LAT-06");
        try (DriverChildProcess child = DriverChildProcess.start(bundle, List.of(), STARTUP_TIMEOUT);
                ConformanceDriverClient client = clientFor(child)) {
            client.initializeDriver(
                    ConformanceKit.loopbackYaml(
                            bundle,
                            """
                            mode: sync
                            delayMillis: 25
                            stallAfterMessages: 3
                            stallDurationMillis: 250
                            """));
            List<String> topics = client.createTopics(new TopicsInfo(1, 1));
            setupTopic(client, topics.getFirst(), 1, false);
            client.resetStats();

            client.startLoad(
                    new ProducerWorkAssignment(List.of(new byte[32]), 40.0, KeyDistributorType.NO_KEY));
            Thread.sleep(600);
            client.setPhase(RunPhase.DELIVERY_DRAIN);
            Thread.sleep(150);

            CumulativeLatencies latencies = client.cumulativeLatencies();
            for (Histogram h :
                    List.of(
                            latencies.publishLatency,
                            latencies.publishDelayLatency,
                            latencies.publishScheduleLatency,
                            latencies.endToEndLatency)) {
                if (h.getNumberOfSignificantValueDigits() != 4) {
                    return CheckResult.fail(
                            "sem-fault-latency",
                            "In-driver delay and stall latency accounting and 4-digit precision",
                            clauses,
                            "Expected 4 significant digits, got " + h.getNumberOfSignificantValueDigits());
                }
            }
            if (latencies.publishLatency.getMinValue() < 20_000L
                    || latencies.publishScheduleLatency.getMaxValue() < 200_000L
                    || latencies.publishDelayLatency.getMaxValue() < 150_000L
                    || latencies.endToEndLatency.getTotalCount() <= 0
                    // The 25ms delay runs after the publish timestamp, so every sample includes it
                    || latencies.endToEndLatency.getMinValue() < 20_000L) {
                return CheckResult.fail(
                        "sem-fault-latency",
                        "In-driver delay and stall latency accounting and 4-digit precision",
                        clauses,
                        "Latency metrics did not reflect 25ms delay + 250ms stall: publishMin="
                                + latencies.publishLatency.getMinValue()
                                + " scheduleMax="
                                + latencies.publishScheduleLatency.getMaxValue()
                                + " delayMax="
                                + latencies.publishDelayLatency.getMaxValue()
                                + " endToEndMin="
                                + latencies.endToEndLatency.getMinValue());
            }
            client.stopAll();
            return CheckResult.pass(
                    "sem-fault-latency",
                    "In-driver delay and stall latency accounting and 4-digit precision",
                    clauses,
                    "publishMin="
                            + latencies.publishLatency.getMinValue()
                            + "us scheduleMax="
                            + latencies.publishScheduleLatency.getMaxValue()
                            + "us");
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return CheckResult.fail(
                    "sem-fault-latency",
                    "In-driver delay and stall latency accounting and 4-digit precision",
                    clauses,
                    describe(e));
        }
    }

    private CheckResult checkDeliveryVerificationCleanDuplicatesReorderingAndDropStamp(
            PluginBundle bundle) {
        List<String> clauses =
                List.of(
                        "SEM-VER-01",
                        "SEM-VER-02",
                        "SEM-VER-03",
                        "SEM-VER-04",
                        "SEM-VER-05",
                        "SEM-VER-06",
                        "SEM-VER-08");
        try {
            verifyCleanDeliveryAndStamps(bundle);
            verifyDuplicateFaultDelivery(bundle);
            verifyReorderWindowDelivery(bundle);
            verifyDropStampDelivery(bundle);
            return CheckResult.pass(
                    "sem-delivery-verification",
                    "Delivery stamps, sliding window, duplicates, reordering, and drop-stamp skip",
                    clauses,
                    "Clean, duplicateEvery=3, reorderWindow=5, and dropStampEvery=2 verified");
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return CheckResult.fail(
                    "sem-delivery-verification",
                    "Delivery stamps, sliding window, duplicates, reordering, and drop-stamp skip",
                    clauses,
                    describe(e));
        }
    }

    void verifyCleanDeliveryAndStamps(PluginBundle bundle) throws IOException, InterruptedException {
        try (DriverChildProcess child = DriverChildProcess.start(bundle, List.of(), STARTUP_TIMEOUT);
                ConformanceDriverClient client = clientFor(child)) {
            Path capture = child.workDir().resolve("clean-capture.ndjson");
            client.initializeDriver(
                    ConformanceKit.loopbackYaml(
                            bundle, "mode: sync\ncaptureFile: " + capture.toAbsolutePath() + "\n"));
            List<String> topics = client.createTopics(new TopicsInfo(1, 1));
            String topic = topics.getFirst();

            ConsumerAssignment consumers = new ConsumerAssignment();
            consumers.verifyDelivery = true;
            consumers.sharedSubscriptions = true;
            consumers.topicsSubscriptions =
                    List.of(
                            new TopicSubscription(topic, "sub-a"),
                            new TopicSubscription(topic, "sub-a"),
                            new TopicSubscription(topic, "sub-b"),
                            new TopicSubscription(topic, "sub-b"));
            client.createConsumers(consumers);
            client.createProducers(List.of(topic, topic));
            client.probeProducers();
            client.resetStats();

            client.startLoad(
                    new ProducerWorkAssignment(
                            PayloadTemplates.of(List.of(new byte[64]), null),
                            60.0,
                            KeyDistributorType.NO_KEY,
                            null,
                            true));
            Thread.sleep(450);
            client.setPhase(RunPhase.DELIVERY_DRAIN);
            CountersStats stats =
                    awaitQuiescentStats(
                            client,
                            s -> s.verifiedSent() > 0 && s.delivered() >= s.verifiedSent() * 2,
                            "clean verifyDelivery drain");
            long expectedVerified = stats.messagesSent() - 2;
            if (stats.verifiedSent() != expectedVerified
                    || stats.delivered() != stats.verifiedSent() * 2
                    || stats.duplicated() != 0
                    || stats.outOfOrder() != 0) {
                throw new IllegalStateException("Unexpected clean delivery counters: " + stats);
            }
            client.stopAll();

            List<JsonNode> records = readLoadCapture(capture);
            if (records.size() != stats.verifiedSent()) {
                throw new IllegalStateException(
                        "Capture count " + records.size() + " != verifiedSent " + stats.verifiedSent());
            }
            Map<String, Long> nextSeqByProducer = new HashMap<>();
            for (JsonNode entry : records) {
                if (entry.path("payloadLength").asInt() != 64) {
                    throw new IllegalStateException("Unexpected payloadLength: " + entry);
                }
                String stampHex = entry.path("stampHex").asString();
                if (stampHex.length() != 40 || !stampHex.startsWith("4f4d4256")) {
                    throw new IllegalStateException("Invalid OMBV stampHex: " + stampHex);
                }
                String producerHex = stampHex.substring(8, 24);
                // SEM-VER-02: a random 64-bit id is below 2^32 with probability 2^-32, so small ids
                // mean a counter that would collide across workers
                if (Long.compareUnsigned(Long.parseUnsignedLong(producerHex, 16), 1L << 32) < 0) {
                    throw new IllegalStateException("producerId is not random: 0x" + producerHex);
                }
                long seq = Long.parseUnsignedLong(stampHex.substring(24, 40), 16);
                long expectedSeq = nextSeqByProducer.getOrDefault(producerHex, 0L);
                if (seq != expectedSeq) {
                    throw new IllegalStateException(
                            "Expected sequence " + expectedSeq + " for producer " + producerHex + ", got " + seq);
                }
                nextSeqByProducer.put(producerHex, expectedSeq + 1);
            }
            if (nextSeqByProducer.size() != 2) {
                throw new IllegalStateException(
                        "Expected 2 distinct producerIds, found " + nextSeqByProducer.size());
            }
        }
    }

    void verifyDuplicateFaultDelivery(PluginBundle bundle) throws IOException, InterruptedException {
        try (DriverChildProcess child = DriverChildProcess.start(bundle, List.of(), STARTUP_TIMEOUT);
                ConformanceDriverClient client = clientFor(child)) {
            client.initializeDriver(
                    ConformanceKit.loopbackYaml(bundle, "mode: sync\nduplicateEvery: 3\n"));
            List<String> topics = client.createTopics(new TopicsInfo(1, 1));
            setupTopic(client, topics.getFirst(), 1, true);
            client.resetStats();

            client.startLoad(
                    new ProducerWorkAssignment(
                            PayloadTemplates.of(List.of(new byte[32]), null),
                            100.0,
                            KeyDistributorType.NO_KEY,
                            null,
                            true));
            Thread.sleep(350);
            client.setPhase(RunPhase.DELIVERY_DRAIN);
            CountersStats stats =
                    awaitQuiescentStats(
                            client,
                            s -> s.verifiedSent() >= 6 && s.delivered() >= s.verifiedSent(),
                            "duplicateEvery drain");
            long expectedDuplicates = stats.verifiedSent() / 3;
            if (stats.delivered() != stats.verifiedSent()
                    || stats.duplicated() != expectedDuplicates
                    || stats.duplicated() <= 0
                    || stats.outOfOrder() != 0) {
                throw new IllegalStateException(
                        "duplicateEvery=3 mismatch: expected duplicated="
                                + expectedDuplicates
                                + ", stats="
                                + stats);
            }
            client.stopAll();
        }
    }

    void verifyReorderWindowDelivery(PluginBundle bundle) throws IOException, InterruptedException {
        try (DriverChildProcess child = DriverChildProcess.start(bundle, List.of(), STARTUP_TIMEOUT);
                ConformanceDriverClient client = clientFor(child)) {
            client.initializeDriver(
                    ConformanceKit.loopbackYaml(bundle, "mode: sync\nreorderWindow: 5\n"));
            List<String> topics = client.createTopics(new TopicsInfo(1, 1));
            // Two consumers on one subscription: the expected count only holds if they share the
            // verifier window (SEM-VER-06)
            setupTopic(client, topics.getFirst(), 2, true);
            client.resetStats();

            client.startLoad(
                    new ProducerWorkAssignment(
                            PayloadTemplates.of(List.of(new byte[32]), null),
                            100.0,
                            KeyDistributorType.NO_KEY,
                            null,
                            true));
            Thread.sleep(350);
            client.setPhase(RunPhase.DELIVERY_DRAIN);
            CountersStats stats =
                    awaitQuiescentStats(
                            client,
                            s -> s.verifiedSent() >= 10 && s.delivered() >= s.verifiedSent(),
                            "reorderWindow drain");
            long n = stats.verifiedSent();
            // A window of k reversed messages yields k - 1 out-of-order deliveries. Each extra
            // partial window, flushed after a 100 ms scheduling pause, lowers the total by one.
            long expectedOutOfOrder = (n / 5) * 4 + Math.max(0, (n % 5) - 1);
            if (stats.delivered() != n
                    || stats.duplicated() != 0
                    || stats.outOfOrder() > expectedOutOfOrder
                    || stats.outOfOrder() < expectedOutOfOrder - MAX_EXTRA_PARTIAL_WINDOWS
                    || stats.outOfOrder() <= 0) {
                throw new IllegalStateException(
                        "reorderWindow=5 mismatch: expected outOfOrder="
                                + expectedOutOfOrder
                                + ", stats="
                                + stats);
            }
            client.stopAll();
        }
    }

    void verifyDropStampDelivery(PluginBundle bundle) throws IOException, InterruptedException {
        try (DriverChildProcess child = DriverChildProcess.start(bundle, List.of(), STARTUP_TIMEOUT);
                ConformanceDriverClient client = clientFor(child)) {
            client.initializeDriver(
                    ConformanceKit.loopbackYaml(bundle, "mode: sync\ndropStampEvery: 2\n"));
            List<String> topics = client.createTopics(new TopicsInfo(1, 1));
            setupTopic(client, topics.getFirst(), 1, true);
            client.resetStats();

            client.startLoad(
                    new ProducerWorkAssignment(
                            PayloadTemplates.of(List.of(new byte[32]), null),
                            100.0,
                            KeyDistributorType.NO_KEY,
                            null,
                            true));
            Thread.sleep(350);
            client.setPhase(RunPhase.DELIVERY_DRAIN);
            CountersStats stats =
                    awaitQuiescentStats(
                            client,
                            s -> s.verifiedSent() >= 6 && s.messagesReceived() >= s.verifiedSent() + 1,
                            "dropStampEvery drain");
            long n = stats.verifiedSent();
            long expectedDelivered = n - (n / 2);
            if (stats.messagesReceived() != n + 1 || stats.delivered() != expectedDelivered) {
                throw new IllegalStateException(
                        "dropStampEvery=2 mismatch: expected delivered="
                                + expectedDelivered
                                + ", messagesReceived="
                                + (n + 1)
                                + ", stats="
                                + stats);
            }
            client.stopAll();
        }
    }

    CheckResult checkKeysHeadersAndPayloadWeightsCapture(PluginBundle bundle) {
        List<String> clauses =
                List.of("SEM-MSG-01", "SEM-MSG-02", "SEM-MSG-03", "SEM-MSG-04", "SEM-MSG-05");
        try {
            List<JsonNode> noKeyRecords =
                    runCaptureScenario(
                            bundle,
                            "nokey.ndjson",
                            new ProducerWorkAssignment(List.of(new byte[32]), 80.0, KeyDistributorType.NO_KEY),
                            1);
            if (noKeyRecords.isEmpty() || noKeyRecords.stream().anyMatch(r -> !r.path("key").isNull())) {
                return captureFailure(clauses, "NO_KEY produced non-null keys or empty capture");
            }

            List<JsonNode> roundRobinRecords =
                    runCaptureScenario(
                            bundle,
                            "roundrobin.ndjson",
                            new ProducerWorkAssignment(
                                    List.of(new byte[32]), 20_000.0, KeyDistributorType.KEY_ROUND_ROBIN),
                            KEY_POOL_SIZE + 1);
            if (roundRobinRecords.isEmpty()
                    || roundRobinRecords.stream()
                            .anyMatch(
                                    r -> !BASE64URL_KEY_PATTERN.matcher(r.path("key").asString("")).matches())) {
                return captureFailure(clauses, "KEY_ROUND_ROBIN key format mismatch");
            }
            List<String> keys = roundRobinRecords.stream().map(r -> r.path("key").asString()).toList();
            if (!cyclesWithPeriod(keys, KEY_POOL_SIZE)) {
                return captureFailure(
                        clauses,
                        "KEY_ROUND_ROBIN must cycle through "
                                + KEY_POOL_SIZE
                                + " distinct pool keys in send order and wrap around");
            }

            List<JsonNode> randomNanoRecords =
                    runCaptureScenario(
                            bundle,
                            "randomnano.ndjson",
                            new ProducerWorkAssignment(
                                    List.of(new byte[32]), 80.0, KeyDistributorType.RANDOM_NANO),
                            RANDOM_KEY_SAMPLE);
            if (randomNanoRecords.isEmpty()
                    || randomNanoRecords.stream()
                            .anyMatch(
                                    r -> !BASE64URL_KEY_PATTERN.matcher(r.path("key").asString("")).matches())) {
                return captureFailure(clauses, "RANDOM_NANO key format mismatch");
            }
            // Keys are drawn at random from a 10,000-key pool, so repeats among a few dozen are rare
            long distinctRandomKeys =
                    randomNanoRecords.stream().map(r -> r.path("key").asString("")).distinct().count();
            if (randomNanoRecords.size() < RANDOM_KEY_SAMPLE) {
                return captureFailure(
                        clauses, "RANDOM_NANO capture too small: " + randomNanoRecords.size() + " records");
            }
            if (distinctRandomKeys * 2 < randomNanoRecords.size()) {
                return captureFailure(
                        clauses,
                        "RANDOM_NANO keys are not sampled from the pool: "
                                + distinctRandomKeys
                                + " distinct of "
                                + randomNanoRecords.size());
            }

            List<JsonNode> zipfHeadersWeights =
                    runCaptureScenario(
                            bundle,
                            "zipf-headers.ndjson",
                            new ProducerWorkAssignment(
                                    PayloadTemplates.of(List.of(new byte[32], new byte[64]), new int[] {3, 0}),
                                    2_000.0,
                                    KeyDistributorType.ZIPFIAN,
                                    new KeyDistribution(50, 0.99),
                                    false,
                                    new MessageHeaders(3, 6),
                                    false),
                            2L * HEADER_MAP_COUNT);
            if (zipfHeadersWeights.isEmpty()) {
                return captureFailure(clauses, "Zipfian + headers capture was empty");
            }
            List<JsonNode> headerMaps = new ArrayList<>();
            for (JsonNode r : zipfHeadersWeights) {
                String key = r.path("key").asString("");
                if (!ZIPF_KEY_PATTERN.matcher(key).matches()) {
                    return captureFailure(clauses, "Invalid ZIPFIAN key: " + key);
                }
                if (r.path("payloadLength").asInt() != 32) {
                    return captureFailure(clauses, "Zero-weight payload bucket (64 bytes) was selected");
                }
                JsonNode headers = r.path("headers");
                if (headers.size() != 3) {
                    return captureFailure(clauses, "Expected 3 headers, got " + headers);
                }
                for (int h = 0; h < 3; h++) {
                    String val = headers.path("omb_h" + h).asString("");
                    if (!ALPHANUMERIC_HEADER_PATTERN.matcher(val).matches()) {
                        return captureFailure(clauses, "Invalid header omb_h" + h + ": " + val);
                    }
                }
                headerMaps.add(headers);
            }
            String zipfSkew = zipfHeadKeyMismatch(zipfHeadersWeights, 50, 0.99);
            if (zipfSkew != null) {
                return captureFailure(clauses, zipfSkew);
            }
            if (!cyclesWithPeriod(headerMaps, HEADER_MAP_COUNT)) {
                return captureFailure(
                        clauses,
                        "Header maps must cycle through "
                                + HEADER_MAP_COUNT
                                + " distinct pre-generated maps in send order (sentIndex mod 64)");
            }

            return CheckResult.pass(
                    "sem-msg-capture",
                    "Keys, headers, and weighted payloads verified via captureFile",
                    clauses,
                    "Verified NO_KEY, KEY_ROUND_ROBIN, RANDOM_NANO, ZIPFIAN, headers, and zero-weight skip");
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return captureFailure(clauses, describe(e));
        }
    }

    /*
     * Checks how often the heaviest key "zipf-0" occurs against its weight 1 / sum((i + 1)^-exponent),
     * within five standard deviations, so a driver that ignores the weights cannot pass on key names
     * alone.
     */
    static @Nullable String zipfHeadKeyMismatch(List<JsonNode> records, int keys, double exponent) {
        double total = 0;
        for (int i = 0; i < keys; i++) {
            total += Math.pow(i + 1.0, -exponent);
        }
        double p = 1.0 / total;
        long n = records.size();
        long head = records.stream().filter(r -> "zipf-0".equals(r.path("key").asString(""))).count();
        double expected = n * p;
        double tolerance = 5 * Math.sqrt(n * p * (1 - p)) + 1;
        if (Math.abs(head - expected) > tolerance) {
            return String.format(
                    Locale.ROOT,
                    "ZIPFIAN key zipf-0 occurred %d times in %d sends, expected %.1f +/- %.1f",
                    head,
                    n,
                    expected,
                    tolerance);
        }
        return null;
    }

    private static CheckResult captureFailure(List<String> clauses, String detail) {
        return CheckResult.fail(
                "sem-msg-capture",
                "Keys, headers, and weighted payloads verified via captureFile",
                clauses,
                detail);
    }

    // One producer's values: the first `period` are distinct, then each repeats the one a period back
    private static <T> boolean cyclesWithPeriod(List<T> values, int period) {
        if (values.size() <= period || new HashSet<>(values.subList(0, period)).size() != period) {
            return false;
        }
        for (int i = period; i < values.size(); i++) {
            if (!values.get(i).equals(values.get(i - period))) {
                return false;
            }
        }
        return true;
    }

    private List<JsonNode> runCaptureScenario(
            PluginBundle bundle,
            String captureName,
            ProducerWorkAssignment assignment,
            long minimumLoadSends)
            throws IOException, InterruptedException {
        try (DriverChildProcess child = DriverChildProcess.start(bundle, List.of(), STARTUP_TIMEOUT);
                ConformanceDriverClient client = clientFor(child)) {
            Path capture = child.workDir().resolve(captureName);
            client.initializeDriver(
                    ConformanceKit.loopbackYaml(
                            bundle, "mode: sync\ncaptureFile: " + capture.toAbsolutePath() + "\n"));
            List<String> topics = client.createTopics(new TopicsInfo(1, 1));
            setupTopic(client, topics.getFirst(), 1, false);
            client.resetStats();
            client.startLoad(assignment);
            Thread.sleep(250);
            // counters-stats messagesSent includes the one readiness probe
            long deadline = System.nanoTime() + SETTLE_TIMEOUT.toNanos();
            while (client.countersStats().messagesSent() <= minimumLoadSends) {
                if (System.nanoTime() >= deadline) {
                    throw new IllegalStateException(
                            "Timed out waiting for " + minimumLoadSends + " sends into " + captureName);
                }
                TimeUnit.MILLISECONDS.sleep(25);
            }
            client.setPhase(RunPhase.DELIVERY_DRAIN);
            Thread.sleep(100);
            client.stopAll();
            return readLoadCapture(capture);
        }
    }

    CheckResult checkPauseResumeBackpressure(PluginBundle bundle, String driverYaml) {
        List<String> clauses = List.of("SEM-MSG-08");
        try (DriverChildProcess child = DriverChildProcess.start(bundle, List.of(), STARTUP_TIMEOUT);
                ConformanceDriverClient client = clientFor(child)) {
            client.initializeDriver(driverYaml);
            List<String> topics = client.createTopics(new TopicsInfo(1, 1));
            // No readiness probe: a probe delivered after the pause would hold the paused callback
            // instead of a stamped load message
            setupTopicWithoutProbe(client, topics.getFirst(), 1, true);
            client.resetStats();
            CountersStats beforePause = client.countersStats();

            client.pauseConsumers();
            client.startLoad(
                    new ProducerWorkAssignment(
                            PayloadTemplates.of(List.of(new byte[32]), null),
                            40.0,
                            KeyDistributorType.NO_KEY,
                            null,
                            true));
            // SEM-MSG-08: the first load message to arrive is recorded, then delivery blocks. Counted by
            // delivered, which only stamped load messages raise, so a late readiness probe cannot pass
            awaitCounters(
                    client,
                    s -> s.delivered() > beforePause.delivered(),
                    SETTLE_TIMEOUT,
                    "a load message recorded while consumers are paused");
            // Concurrent callbacks may each record one arrival before blocking, so require delivery
            // to settle and then stay stopped, not a fixed bound on arrivals
            CountersStats paused = awaitStableReceived(client);
            // Load runs at 40 ops/s, so an unpaused consumer receives dozens of messages in this hold
            Thread.sleep(PAUSE_HOLD.toMillis());
            CountersStats stillPaused = client.countersStats();
            if (stillPaused.messagesReceived() != paused.messagesReceived()) {
                return CheckResult.fail(
                        "sem-pause-resume",
                        "Pause/resume consumer backpressure",
                        clauses,
                        "Consumer received messages while paused: " + paused + " -> " + stillPaused);
            }

            client.resumeConsumers();
            long resumedAt = System.nanoTime();
            awaitCounters(
                    client,
                    s -> s.messagesReceived() >= stillPaused.messagesReceived() + 5,
                    SETTLE_TIMEOUT,
                    "resume-consumers delivery flow");
            // The stopped-progress hold only proves a pause if unpaused delivery is clearly faster:
            // a driver whose messages naturally arrive further apart is inconclusive and fails
            long intervalMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - resumedAt) / 5;
            if (intervalMillis * 4 > PAUSE_HOLD.toMillis()) {
                return CheckResult.fail(
                        "sem-pause-resume",
                        "Pause/resume consumer backpressure",
                        clauses,
                        "Unpaused delivery interval "
                                + intervalMillis
                                + " ms is too slow to tell a pause from natural spacing within "
                                + PAUSE_HOLD.toMillis()
                                + " ms");
            }
            // Messages acknowledged while paused must still arrive once the backlog drains
            client.setPhase(RunPhase.DELIVERY_DRAIN);
            CountersStats drained =
                    awaitQuiescentStats(
                            client,
                            s -> s.verifiedSent() > 0 && s.delivered() >= s.verifiedSent(),
                            "pause/resume delivery drain");
            if (drained.delivered() != drained.verifiedSent() || drained.duplicated() != 0) {
                return CheckResult.fail(
                        "sem-pause-resume",
                        "Pause/resume consumer backpressure",
                        clauses,
                        "Messages lost or duplicated across pause/resume: " + drained);
            }
            client.stopAll();
            return CheckResult.pass(
                    "sem-pause-resume",
                    "Pause/resume consumer backpressure",
                    clauses,
                    "Delivery paused ("
                            + stillPaused.messagesReceived()
                            + "), resumed, and drained all "
                            + drained.verifiedSent()
                            + " verified sends");
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return CheckResult.fail(
                    "sem-pause-resume", "Pause/resume consumer backpressure", clauses, describe(e));
        }
    }

    CheckResult checkResetStatsAndAsyncSendErrors(PluginBundle bundle) {
        List<String> clauses =
                new ArrayList<>(
                        List.of(
                                "SEM-STAT-01",
                                "SEM-STAT-02",
                                "SEM-STAT-03",
                                "SEM-STAT-04",
                                "SEM-STAT-05",
                                "SEM-LAT-06",
                                "SEM-VER-04"));
        try (DriverChildProcess child = DriverChildProcess.start(bundle, List.of(), STARTUP_TIMEOUT);
                ConformanceDriverClient client = clientFor(child)) {
            String asyncYaml =
                    ConformanceKit.loopbackYaml(
                            bundle,
                            """
                            mode: async
                            queueCapacity: 1
                            threads: 1
                            delayMillis: 40
                            """);
            ConformanceDriverClient.HttpResult init =
                    client.rawPost(
                            "/initialize-driver",
                            client.bearer(),
                            ConformanceDriverClient.YAML_CONTENT_TYPE,
                            asyncYaml.getBytes(StandardCharsets.UTF_8));
            // A driver may reject async mode with 400 invalid_request; check the rest in sync mode
            boolean async = init.statusCode() != 400;
            if (!async) {
                ConformanceDriverClient.assertValidErrorResponse(
                        "POST", "/initialize-driver", init, 400, ErrorResponse.Kind.INVALID_REQUEST);
                clauses.remove("SEM-STAT-03");
                client.stopAll();
                client.initializeDriver(ConformanceKit.loopbackYaml(bundle, "mode: sync\n"));
            } else if (init.statusCode() != 200) {
                throw new IllegalStateException(
                        "POST /initialize-driver failed with status " + init.statusCode() + ": " + init.body());
            } else if (!init.schemaViolations().isEmpty()) {
                throw new IllegalStateException(
                        "POST /initialize-driver (200) violates the OpenAPI schema: "
                                + init.schemaViolations());
            }
            List<String> topics = client.createTopics(new TopicsInfo(1, 1));
            setupTopic(client, topics.getFirst(), 1, false);
            client.resetStats();

            client.startLoad(
                    // Stamped, so verifiedSent is checked against rejected sends (SEM-VER-04)
                    new ProducerWorkAssignment(
                            PayloadTemplates.of(List.of(new byte[32]), null),
                            500.0,
                            KeyDistributorType.NO_KEY,
                            null,
                            true));
            Thread.sleep(400);
            client.setPhase(RunPhase.DELIVERY_DRAIN);
            Thread.sleep(200);

            PeriodStats period1 = client.periodStats();
            if (period1.messagesSent() <= 0
                    || (async
                            && (period1.messageSendErrors() <= 0 || period1.sendErrorReasons().isEmpty()))) {
                return statsFailure(clauses, "Expected both sent and rejected async sends, got " + period1);
            }
            if (period1.publishLatency().getTotalCount() != period1.messagesSent()) {
                return statsFailure(
                        clauses,
                        "Failed sends must not record latency samples: samples="
                                + period1.publishLatency().getTotalCount()
                                + " sent="
                                + period1.messagesSent());
            }

            PeriodStats period2 = client.periodStats();
            if (period2.messagesSent() != 0
                    || period2.messageSendErrors() != 0
                    || (async && period2.sendErrorReasons().isEmpty())) {
                return statsFailure(
                        clauses,
                        "Second period should reset counters while keeping sendErrorReasons: " + period2);
            }

            CountersStats beforeReset = client.countersStats();
            // SEM-VER-04: only acknowledged stamped sends count, never submissions, rejections or the
            // readiness probe, which the period windows also leave out
            if (beforeReset.verifiedSent() != period1.messagesSent() + period2.messagesSent()) {
                return statsFailure(
                        clauses,
                        "verifiedSent must equal acknowledged sends and exclude "
                                + beforeReset.messageSendErrors()
                                + " rejected sends: "
                                + beforeReset);
            }
            client.resetStats();
            CountersStats afterReset = client.countersStats();
            if (!afterReset.equals(beforeReset)) {
                return statsFailure(
                        clauses,
                        "reset-stats altered CountersStats: before=" + beforeReset + " after=" + afterReset);
            }

            CumulativeLatencies afterResetLat = client.cumulativeLatencies();
            if (afterResetLat.publishLatency.getTotalCount() != 0
                    || afterResetLat.endToEndLatency.getTotalCount() != 0) {
                return statsFailure(clauses, "reset-stats did not clear cumulative histograms");
            }
            PeriodStats afterResetPeriod = client.periodStats();
            if (!afterResetPeriod.sendErrorReasons().isEmpty()) {
                return statsFailure(
                        clauses,
                        "reset-stats did not clear sendErrorReasons: " + afterResetPeriod.sendErrorReasons());
            }

            client.stopAll();
            client.initializeDriver(ConformanceKit.loopbackYaml(bundle, "mode: sync\n"));
            CountersStats afterStop = client.countersStats();
            PeriodStats afterStopPeriod = client.periodStats();
            CumulativeLatencies afterStopLat = client.cumulativeLatencies();
            if (afterStop.messagesSent() != 0
                    || afterStop.messageSendErrors() != 0
                    || !afterStopPeriod.sendErrorReasons().isEmpty()
                    || afterStopLat.publishLatency.getTotalCount() != 0) {
                return statsFailure(clauses, "stop-all did not reset stats cleanly: " + afterStop);
            }

            String unreadLost = unreadIntervalCountersLostOnReset(client);
            if (unreadLost != null) {
                return statsFailure(clauses, unreadLost);
            }
            client.stopAll();

            return CheckResult.pass(
                    "sem-stats-errors",
                    "Async send errors, sendErrorReasons retention, and reset-stats preservation",
                    clauses,
                    "sendErrors="
                            + beforeReset.messageSendErrors()
                            + ", sendErrorReasons retained across period-stats and cleared by reset-stats");
        } catch (IOException | InterruptedException | RuntimeException e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return statsFailure(clauses, describe(e));
        }
    }

    private static CheckResult statsFailure(List<String> clauses, String detail) {
        return CheckResult.fail(
                "sem-stats-errors",
                "Async send errors, sendErrorReasons retention, and reset-stats preservation",
                clauses,
                detail);
    }

    // SEM-STAT-04: interval message counters left unread across reset-stats must survive it
    private static @Nullable String unreadIntervalCountersLostOnReset(ConformanceDriverClient client)
            throws IOException, InterruptedException {
        List<String> topics = client.createTopics(new TopicsInfo(1, 1));
        setupTopic(client, topics.getFirst(), 1, false);
        // Readiness probes count in the totals but not in interval stats
        CountersStats beforeLoad = client.countersStats();
        client.startLoad(
                new ProducerWorkAssignment(List.of(new byte[32]), 200.0, KeyDistributorType.NO_KEY));
        Thread.sleep(300);
        client.setPhase(RunPhase.DELIVERY_DRAIN);
        CountersStats pending =
                awaitQuiescentStats(
                        client,
                        c -> c.messagesSent() > 0 && c.messagesReceived() >= c.messagesSent(),
                        "sends before reset-stats");
        client.resetStats();
        PeriodStats acrossReset = client.periodStats();
        if (acrossReset.messagesSent() != pending.messagesSent() - beforeLoad.messagesSent()
                || acrossReset.messagesReceived()
                        < pending.messagesReceived() - beforeLoad.messagesReceived()) {
            return "reset-stats cleared unread interval counters: counters="
                    + pending
                    + " period="
                    + acrossReset;
        }
        return null;
    }

    private CheckResult checkBrokerVerifyDeliverySmoke(PluginBundle bundle, String driverYaml) {
        List<String> clauses =
                List.of(
                        "SEM-VER-01",
                        "SEM-VER-02",
                        "SEM-VER-03",
                        "SEM-VER-04",
                        "SEM-VER-06",
                        "SEM-VER-08",
                        "SEM-LAT-05",
                        "SEM-MSG-07");
        // The validated client checks every live response the smoke run sees
        try (DriverChildProcess child = DriverChildProcess.start(bundle, List.of(), STARTUP_TIMEOUT);
                ConformanceDriverClient client = clientFor(child)) {
            client.initializeDriver(driverYaml);
            Worker worker = new ValidatedWorker(client);
            Workload workload = new Workload();
            workload.name = "conformance-broker-smoke";
            workload.topics = 1;
            workload.partitionsPerTopic = 1;
            workload.messageSize = 128;
            workload.producersPerTopic = 1;
            workload.subscriptionsPerTopic = 1;
            workload.consumerPerSubscription = 1;
            workload.producerRate = 50;
            workload.verifyDelivery = true;

            SmokeResult result = FunctionalSmoke.run(worker, workload, Duration.ofSeconds(30));
            long min = FunctionalSmoke.minimumMessages(workload);
            // FunctionalSmoke drains before stop-all, so every verified send must have arrived once
            if (result.messagesSent() < min
                    || result.messagesReceived() < min
                    || result.messageSendErrors() != 0
                    || result.verifiedSent() < min
                    // verifyDelivery stamps every load send, so none may hide among unstamped ones
                    || result.verifiedSent() != result.messagesSent()
                    || result.delivered() != result.verifiedSent()
                    || result.duplicated() != 0
                    || result.endToEndSamples() <= 0
                    || !Double.isFinite(result.endToEndLatencyMillis())
                    || result.endToEndLatencyMillis() < 0.0) {
                return CheckResult.fail(
                        "sem-broker-smoke",
                        "Broker verifyDelivery zero-loss/zero-duplicate and end-to-end latency sanity",
                        clauses,
                        "Unexpected smoke result: " + result);
            }
            return CheckResult.pass(
                    "sem-broker-smoke",
                    "Broker verifyDelivery zero-loss/zero-duplicate and end-to-end latency sanity",
                    clauses,
                    "sent="
                            + result.messagesSent()
                            + " verifiedSent="
                            + result.verifiedSent()
                            + " delivered="
                            + result.delivered()
                            + " duplicated="
                            + result.duplicated()
                            + " e2eMs="
                            + result.endToEndLatencyMillis());
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return CheckResult.fail(
                    "sem-broker-smoke",
                    "Broker verifyDelivery zero-loss/zero-duplicate and end-to-end latency sanity",
                    clauses,
                    describe(e));
        }
    }

    private CheckResult checkBrokerRateAdjustDrainAndReset(PluginBundle bundle, String driverYaml) {
        List<String> clauses = List.of("SEM-RATE-06", "SEM-RATE-07", "SEM-STAT-02", "SEM-STAT-04");
        try (DriverChildProcess child = DriverChildProcess.start(bundle, List.of(), STARTUP_TIMEOUT);
                ConformanceDriverClient client = clientFor(child)) {
            client.initializeDriver(driverYaml);
            List<String> topics = client.createTopics(new TopicsInfo(1, 1));
            setupTopic(client, topics.getFirst(), 1, true);
            client.resetStats();

            client.startLoad(
                    new ProducerWorkAssignment(
                            PayloadTemplates.of(List.of(new byte[64]), null),
                            5.0,
                            KeyDistributorType.NO_KEY,
                            null,
                            true));
            Thread.sleep(200);
            client.periodStats();
            Thread.sleep(1000);
            long before = client.periodStats().messagesSent();
            client.adjustPublishRate(20.0);
            Thread.sleep(1000);
            long after = client.periodStats().messagesSent();
            // Rates stay below a serial producer's capacity even with 30ms acknowledgements, so the
            // counts follow the schedule, and the upper bounds catch a schedule that runs too fast
            if (before < 2 || before > 9 || after < 10 || after > 30) {
                return CheckResult.fail(
                        "sem-broker-rate-reset",
                        "Broker rate adjustment, DELIVERY_DRAIN, and reset-stats preservation",
                        clauses,
                        "Expected ~5 sends/s before and ~20 after adjustPublishRate(20), got "
                                + before
                                + " and "
                                + after);
            }
            client.setPhase(RunPhase.DELIVERY_DRAIN);
            CountersStats beforeReset =
                    awaitQuiescentStats(
                            client,
                            s -> s.verifiedSent() > 0 && s.delivered() >= s.verifiedSent(),
                            "broker DELIVERY_DRAIN");
            client.resetStats();
            CountersStats afterReset = client.countersStats();
            if (!afterReset.equals(beforeReset)) {
                return CheckResult.fail(
                        "sem-broker-rate-reset",
                        "Broker rate adjustment, DELIVERY_DRAIN, and reset-stats preservation",
                        clauses,
                        "reset-stats changed CountersStats: " + beforeReset + " -> " + afterReset);
            }
            client.stopAll();
            return CheckResult.pass(
                    "sem-broker-rate-reset",
                    "Broker rate adjustment, DELIVERY_DRAIN, and reset-stats preservation",
                    clauses,
                    "sent=" + beforeReset.messagesSent() + " delivered=" + beforeReset.delivered());
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return CheckResult.fail(
                    "sem-broker-rate-reset",
                    "Broker rate adjustment, DELIVERY_DRAIN, and reset-stats preservation",
                    clauses,
                    describe(e));
        }
    }

    private CheckResult checkBrokerPartitionTelemetry(PluginBundle bundle, String driverYaml) {
        List<String> clauses = List.of("SEM-LAT-10");
        try (DriverChildProcess child = DriverChildProcess.start(bundle, List.of(), STARTUP_TIMEOUT);
                ConformanceDriverClient client = clientFor(child)) {
            client.initializeDriver(driverYaml);
            List<String> topics = client.createTopics(new TopicsInfo(1, 1));
            String topic = topics.getFirst();
            ConsumerAssignment consumers = new ConsumerAssignment();
            consumers.partitionTelemetry = true;
            consumers.topicsSubscriptions =
                    List.of(new TopicSubscription(topic, "pt-" + UUID.randomUUID()));
            client.createConsumers(consumers);
            client.createProducers(List.of(topic));
            client.probeProducers();
            client.resetStats();
            client.startLoad(
                    new ProducerWorkAssignment(
                            PayloadTemplates.of(List.of(new byte[64]), null),
                            40.0,
                            KeyDistributorType.NO_KEY,
                            null,
                            false,
                            null,
                            true));
            Thread.sleep(400);
            client.setPhase(RunPhase.DELIVERY_DRAIN);
            Thread.sleep(150);
            PeriodStats stats = client.periodStats();
            if (stats.partitions().isEmpty()) {
                return CheckResult.fail(
                        "sem-broker-partition-telemetry",
                        "Partition telemetry period emissions",
                        clauses,
                        "Expected non-empty partitions telemetry for active topic");
            }
            client.stopAll();
            return CheckResult.pass(
                    "sem-broker-partition-telemetry",
                    "Partition telemetry period emissions",
                    clauses,
                    "Reported " + stats.partitions().size() + " active partition period(s)");
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return CheckResult.fail(
                    "sem-broker-partition-telemetry",
                    "Partition telemetry period emissions",
                    clauses,
                    describe(e));
        }
    }

    private ConformanceDriverClient clientFor(DriverChildProcess child) {
        return new ConformanceDriverClient(
                "http://127.0.0.1:" + child.port(), child.token(), validator);
    }

    private static void setupTopic(
            ConformanceDriverClient client, String topic, int consumersCount, boolean verifyDelivery)
            throws IOException, InterruptedException {
        setupTopicWithoutProbe(client, topic, consumersCount, verifyDelivery);
        client.probeProducers();
    }

    private static void setupTopicWithoutProbe(
            ConformanceDriverClient client, String topic, int consumersCount, boolean verifyDelivery)
            throws IOException, InterruptedException {
        ConsumerAssignment consumers = new ConsumerAssignment();
        consumers.verifyDelivery = verifyDelivery;
        consumers.sharedSubscriptions = consumersCount > 1;
        String subscription = "conf-sub-" + UUID.randomUUID();
        for (int i = 0; i < consumersCount; i++) {
            consumers.topicsSubscriptions.add(new TopicSubscription(topic, subscription));
        }
        client.createConsumers(consumers);
        client.createProducers(List.of(topic));
    }

    private static List<JsonNode> readLoadCapture(Path capture) throws IOException {
        List<JsonNode> records = new ArrayList<>();
        for (String line : Files.readAllLines(capture)) {
            if (line.isBlank()) {
                continue;
            }
            JsonNode node = JSON.readTree(line);
            boolean isProbe =
                    "key".equals(node.path("key").asString(null))
                            && node.path("payloadLength").asInt() == 10
                            && "00000000000000000000".equals(node.path("stampHex").asString());
            if (!isProbe) {
                records.add(node);
            }
        }
        return records;
    }

    private static CountersStats awaitQuiescentStats(
            ConformanceDriverClient client, Predicate<CountersStats> settled, String description)
            throws IOException, InterruptedException {
        long deadline = System.nanoTime() + SETTLE_TIMEOUT.toNanos();
        CountersStats previous = null;
        while (System.nanoTime() < deadline) {
            CountersStats current = client.countersStats();
            if (settled.test(current) && current.equals(previous)) {
                return current;
            }
            previous = current;
            TimeUnit.MILLISECONDS.sleep(100);
        }
        throw new IllegalStateException("Timed out waiting for " + description);
    }

    private static CountersStats awaitStableReceived(ConformanceDriverClient client)
            throws IOException, InterruptedException {
        long deadline = System.nanoTime() + SETTLE_TIMEOUT.toNanos();
        CountersStats previous = client.countersStats();
        while (true) {
            Thread.sleep(200);
            CountersStats current = client.countersStats();
            if (current.messagesReceived() == previous.messagesReceived()) {
                return current;
            }
            if (System.nanoTime() >= deadline) {
                throw new IllegalStateException(
                        "Consumer kept receiving while paused: " + previous + " -> " + current);
            }
            previous = current;
        }
    }

    // Validation and transport failures propagate, so one bad response cannot be hidden by a later
    // good one
    private static void awaitCounters(
            ConformanceDriverClient client,
            Predicate<CountersStats> condition,
            Duration timeout,
            String description)
            throws IOException, InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.test(client.countersStats())) {
            if (System.nanoTime() >= deadline) {
                throw new IllegalStateException("Timed out waiting for " + description);
            }
            TimeUnit.MILLISECONDS.sleep(25);
        }
    }

    private static String describe(Throwable error) {
        String message = error.getMessage();
        return message == null || message.isBlank() ? error.toString() : message;
    }
}
