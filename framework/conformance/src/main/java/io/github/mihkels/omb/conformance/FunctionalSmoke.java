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
import io.github.mihkels.omb.utils.payload.PayloadTemplates;
import io.github.mihkels.omb.worker.ProcessWorker;
import io.github.mihkels.omb.worker.Worker;
import io.github.mihkels.omb.worker.commands.ConsumerAssignment;
import io.github.mihkels.omb.worker.commands.CountersStats;
import io.github.mihkels.omb.worker.commands.ProducerWorkAssignment;
import io.github.mihkels.omb.worker.commands.RunPhase;
import io.github.mihkels.omb.worker.commands.TopicSubscription;
import io.github.mihkels.omb.worker.commands.TopicsInfo;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.HdrHistogram.Histogram;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.dataformat.yaml.YAMLFactory;

/** Sends a small number of messages through the same isolated worker used by the benchmark. */
public final class FunctionalSmoke {
    private static final int MESSAGES_PER_TOPIC = 10;
    private static final Duration DELIVERY_TIMEOUT = Duration.ofSeconds(30);
    private static final Duration DRAIN_TIMEOUT = Duration.ofSeconds(10);
    private static final ObjectMapper YAML = new ObjectMapper(new YAMLFactory());
    private static final ObjectMapper JSON = new ObjectMapper();

    private FunctionalSmoke() {}

    /**
     * Runs a functional smoke test from the command line.
     *
     * @param args {@code <driverConfig> <workloadConfig> <outputJson>}
     * @throws Exception if setup, execution, or output writing fails
     */
    public static void main(String[] args) throws Exception {
        if (args.length != 3) {
            throw new IllegalArgumentException("Expected driver config, workload and output paths");
        }
        Workload workload = YAML.readValue(Path.of(args[1]).toFile(), Workload.class);
        SmokeResult result;
        try (ProcessWorker worker = new ProcessWorker()) {
            worker.initializeDriver(Path.of(args[0]));
            result = run(worker, workload);
        }
        Files.writeString(Path.of(args[2]), JSON.writeValueAsString(result));
    }

    /**
     * Executes a smoke run against an initialized worker with the default 30-second timeout.
     *
     * @param worker initialized worker
     * @param workload smoke workload definition
     * @return smoke totals
     * @throws IOException if any worker communication fails
     * @throws InterruptedException if interrupted while waiting
     */
    public static SmokeResult run(Worker worker, Workload workload)
            throws IOException, InterruptedException {
        return run(worker, workload, DELIVERY_TIMEOUT);
    }

    /**
     * Executes a smoke run against an initialized worker.
     *
     * @param worker initialized worker
     * @param workload smoke workload definition
     * @param timeout maximum wait for probes and the minimum message delivery; the delivery drain
     *     that follows has its own budget of up to 10 seconds, so a run that reaches the minimum near
     *     the deadline still gets to count in-flight messages instead of reporting them lost
     * @return smoke totals
     * @throws IOException if any worker communication fails
     * @throws InterruptedException if interrupted while waiting
     */
    public static SmokeResult run(Worker worker, Workload workload, Duration timeout)
            throws IOException, InterruptedException {
        if (workload.topics <= 0
                || workload.partitionsPerTopic <= 0
                || workload.producersPerTopic <= 0
                || workload.subscriptionsPerTopic <= 0
                || workload.consumerPerSubscription <= 0
                || workload.messageSize <= 0
                || workload.producerRate <= 0
                || (workload.useRandomizedPayloads
                        && (workload.randomizedPayloadPoolSize <= 0
                                || !Double.isFinite(workload.randomBytesRatio)
                                || workload.randomBytesRatio < 0
                                || workload.randomBytesRatio > 1))
                || timeout.isZero()
                || timeout.isNegative()) {
            throw new IllegalArgumentException("Invalid smoke workload settings or timeout");
        }

        try {
            List<String> topics =
                    worker.createTopics(new TopicsInfo(workload.topics, workload.partitionsPerTopic));
            if (topics.size() != workload.topics) {
                throw new IllegalStateException(
                        "Expected " + workload.topics + " topics but the worker created " + topics.size());
            }
            ConsumerAssignment consumers = new ConsumerAssignment();
            consumers.verifyDelivery = workload.verifyDelivery;
            List<String> producers = new ArrayList<>();
            for (String topic : topics) {
                for (int i = 0; i < workload.subscriptionsPerTopic; i++) {
                    String subscription = "smoke-" + i + "-" + UUID.randomUUID();
                    for (int j = 0; j < workload.consumerPerSubscription; j++) {
                        consumers.topicsSubscriptions.add(new TopicSubscription(topic, subscription));
                    }
                }
                for (int i = 0; i < workload.producersPerTopic; i++) {
                    producers.add(topic);
                }
            }
            worker.createConsumers(consumers);
            worker.createProducers(producers);
            long deadline = System.nanoTime() + timeout.toNanos();
            worker.probeProducers();
            CountersStats baseline =
                    awaitMessages(
                            worker,
                            new CountersStats(),
                            producers.size(),
                            (long) producers.size() * workload.subscriptionsPerTopic,
                            deadline,
                            "readiness probes");
            worker.resetStats();
            worker.startLoad(
                    new ProducerWorkAssignment(
                            PayloadTemplates.of(payloads(workload), null),
                            workload.producerRate,
                            workload.keyDistributor,
                            workload.keyDistribution,
                            workload.verifyDelivery));

            long minimumSent = minimumMessages(workload);
            long minimumReceived = minimumSent * workload.subscriptionsPerTopic;
            awaitMessages(worker, baseline, minimumSent, minimumReceived, deadline, "smoke messages");
            // Stop new sends and let in-flight ones arrive, so the totals can be compared for loss
            worker.setPhase(RunPhase.DELIVERY_DRAIN);
            CountersStats stats = awaitDrain(worker, workload);
            Histogram endToEnd = worker.getCumulativeLatencies().endToEndLatency;
            return new SmokeResult(
                    stats.messagesSent() - baseline.messagesSent(),
                    stats.messageSendErrors() - baseline.messageSendErrors(),
                    stats.messagesReceived() - baseline.messagesReceived(),
                    endToEnd.getMean() / 1000.0,
                    stats.delivered() - baseline.delivered(),
                    stats.duplicated() - baseline.duplicated(),
                    stats.verifiedSent() - baseline.verifiedSent(),
                    endToEnd.getTotalCount());
        } finally {
            worker.stopAll();
        }
    }

    // Waits until the counters settle with every send received, or DRAIN_TIMEOUT; never fails, so
    // callers see what was lost
    @SuppressWarnings("java:S2925") // polls remote worker counters; no completion signal exists
    private static CountersStats awaitDrain(Worker worker, Workload workload)
            throws InterruptedException {
        long deadline = System.nanoTime() + DRAIN_TIMEOUT.toNanos();
        CountersStats previous = worker.getCountersStats();
        while (System.nanoTime() < deadline) {
            TimeUnit.MILLISECONDS.sleep(100);
            CountersStats current = worker.getCountersStats();
            boolean received =
                    workload.verifyDelivery
                            ? current.delivered() >= current.verifiedSent() * workload.subscriptionsPerTopic
                            : current.messagesReceived()
                                    >= current.messagesSent() * workload.subscriptionsPerTopic;
            if (received && current.equals(previous)) {
                return current;
            }
            previous = current;
        }
        return previous;
    }

    @SuppressWarnings("java:S2925") // polls remote worker counters; no completion signal exists
    private static CountersStats awaitMessages(
            Worker worker,
            CountersStats baseline,
            long minimumSent,
            long minimumReceived,
            long deadline,
            String phase)
            throws IOException, InterruptedException {
        CountersStats stats;
        do {
            stats = worker.getCountersStats();
            if (stats.messageSendErrors() != baseline.messageSendErrors()) {
                throw new IllegalStateException("Smoke run encountered publish errors: " + stats);
            }
            if (stats.messagesSent() - baseline.messagesSent() >= minimumSent
                    && stats.messagesReceived() - baseline.messagesReceived() >= minimumReceived) {
                return stats;
            }
            TimeUnit.MILLISECONDS.sleep(100);
        } while (System.nanoTime() < deadline);
        throw new IllegalStateException(
                "Timed out waiting for "
                        + minimumSent
                        + " published and "
                        + minimumReceived
                        + " delivered "
                        + phase
                        + "; baseline: "
                        + baseline
                        + ", last counters: "
                        + stats);
    }

    /**
     * Minimum published message count expected by {@link #run(Worker, Workload)}.
     *
     * @param workload smoke workload
     * @return minimum sent count
     */
    public static long minimumMessages(Workload workload) {
        return (long) MESSAGES_PER_TOPIC * workload.topics;
    }

    private static List<byte[]> payloads(Workload workload) {
        int count =
                workload.useRandomizedPayloads ? Math.max(1, workload.randomizedPayloadPoolSize) : 1;
        List<byte[]> payloads = new ArrayList<>();
        Random random = new Random(0);
        for (int i = 0; i < count; i++) {
            byte[] payload = new byte[workload.messageSize];
            if (workload.useRandomizedPayloads) {
                int randomBytes = (int) (workload.messageSize * workload.randomBytesRatio);
                byte[] prefix = new byte[randomBytes];
                random.nextBytes(prefix);
                System.arraycopy(prefix, 0, payload, 0, prefix.length);
            }
            payloads.add(payload);
        }
        return payloads;
    }
}
