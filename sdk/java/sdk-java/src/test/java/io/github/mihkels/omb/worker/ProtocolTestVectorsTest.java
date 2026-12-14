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
import static org.assertj.core.api.Assertions.within;

import io.github.mihkels.omb.driver.BenchmarkDriver;
import io.github.mihkels.omb.driver.BenchmarkProducer;
import io.github.mihkels.omb.driver.ConsumerCallback;
import io.github.mihkels.omb.driver.ResourceNames;
import io.github.mihkels.omb.utils.UniformRateLimiter;
import io.github.mihkels.omb.utils.distributor.KeyDistribution;
import io.github.mihkels.omb.utils.distributor.KeyDistributor;
import io.github.mihkels.omb.utils.distributor.KeyDistributorType;
import io.github.mihkels.omb.utils.payload.MessageHeaders;
import io.github.mihkels.omb.utils.payload.MessageSizeDistribution;
import io.github.mihkels.omb.utils.payload.PayloadTemplates;
import io.github.mihkels.omb.worker.DeliveryVerifier.SequenceWindow;
import io.github.mihkels.omb.worker.commands.CountersStats;
import io.github.mihkels.omb.worker.commands.ProducerWorkAssignment;
import io.github.mihkels.omb.worker.commands.TopicsInfo;
import io.github.mihkels.omb.worker.jackson.HistogramSerializer;
import io.github.mihkels.omb.worker.jackson.ObjectMappers;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.random.RandomGenerator;
import java.util.zip.DataFormatException;
import org.HdrHistogram.Histogram;
import org.assertj.core.data.Offset;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * Verifies the Java SDK and {@code worker-protocol} implementations against the shared
 * language-neutral JSON test vectors in {@code
 * sdk/java/worker-protocol/src/test/resources/golden/driver-protocol/vectors/}.
 */
class ProtocolTestVectorsTest {
    private static final ObjectMapper JSON = ObjectMappers.DEFAULT.mapper();
    private static final HexFormat HEX = HexFormat.of();

    private static JsonNode loadVector(String name) throws IOException {
        Path relative =
                Path.of(
                        "sdk",
                        "java",
                        "worker-protocol",
                        "src",
                        "test",
                        "resources",
                        "golden",
                        "driver-protocol",
                        "vectors",
                        name);
        Path dir = Path.of("").toAbsolutePath();
        while (dir != null) {
            Path candidate = dir.resolve(relative);
            if (Files.exists(candidate)) {
                return JSON.readTree(candidate);
            }
            dir = dir.getParent();
        }
        throw new IOException("Cannot locate vector file: " + relative);
    }

    // SEM-RATE-02: slot spacing uses half-up rounding of 1_000_000_000.0 / opsPerSec
    @Test
    void semRate02MatchesRateLimiterSlotVectors() throws IOException {
        JsonNode root = loadVector("rate-limiter-slots.json");
        for (JsonNode c : root.path("cases")) {
            double opsPerSec = c.path("opsPerSec").asDouble();
            long expectedIntervalNs = c.path("expectedIntervalNs").asLong();
            assertThat(new UniformRateLimiter(opsPerSec).getIntervalNs())
                    .as("case %s (opsPerSec=%s)", c.path("name").asString(), opsPerSec)
                    .isEqualTo(expectedIntervalNs);
        }
    }

    // SEM-VER-03, SEM-VER-05: 20-byte big-endian OMBV stamp layout and short/non-magic rejection
    @Test
    void semVer03And05MatchDeliveryStampVectors() throws IOException {
        JsonNode root = loadVector("delivery-stamp.json");
        for (JsonNode c : root.path("cases")) {
            String name = c.path("name").asString();
            String kind = c.path("kind").asString();
            byte[] expectedBytes = Base64.getDecoder().decode(c.path("payloadBase64").asString());
            assertThat(HEX.formatHex(expectedBytes))
                    .as("%s hex", name)
                    .isEqualTo(c.path("payloadHex").asString());

            if ("roundTrip".equals(kind)) {
                long producerId = c.path("producerId").asLong();
                long sequence = c.path("sequence").asLong();
                byte[] template = Base64.getDecoder().decode(c.path("templateBase64").asString());
                byte[] templateCopy = template.clone();
                byte[] stamped = new DeliveryStamp(producerId, sequence).stamp(template);
                assertThat(template).as("%s template untouched", name).containsExactly(templateCopy);
                assertThat(stamped).as("%s stamped bytes", name).containsExactly(expectedBytes);
            }

            boolean expectedStamped = c.path("expectedIsStamped").asBoolean();
            assertThat(DeliveryStamp.isStamped(expectedBytes))
                    .as("%s byte[] isStamped", name)
                    .isEqualTo(expectedStamped);
            ByteBuffer leBuffer = ByteBuffer.wrap(expectedBytes).order(ByteOrder.LITTLE_ENDIAN);
            assertThat(DeliveryStamp.isStamped(leBuffer))
                    .as("%s ByteBuffer isStamped", name)
                    .isEqualTo(expectedStamped);
            if (expectedStamped) {
                long expectedPid = c.path("expectedProducerId").asLong();
                long expectedSeq = c.path("expectedSequence").asLong();
                assertThat(DeliveryStamp.producerId(expectedBytes))
                        .as("%s producerId", name)
                        .isEqualTo(expectedPid);
                assertThat(DeliveryStamp.sequence(expectedBytes))
                        .as("%s sequence", name)
                        .isEqualTo(expectedSeq);
                assertThat(DeliveryStamp.producerId(leBuffer))
                        .as("%s buffer producerId", name)
                        .isEqualTo(expectedPid);
                assertThat(DeliveryStamp.sequence(leBuffer))
                        .as("%s buffer sequence", name)
                        .isEqualTo(expectedSeq);
            }
        }
    }

    // SEM-VER-07, SEM-VER-08, SEM-VER-05: 65536-entry sliding window outcomes and verification
    // counters
    @Test
    void semVer07And08MatchDeliveryVerifierVectors() throws IOException {
        JsonNode root = loadVector("delivery-verifier.json");
        ConsumerCallback noop =
                new ConsumerCallback() {
                    @Override
                    public void messageReceived(byte[] payload, long publishTimestamp) {}

                    @Override
                    public void messageReceived(ByteBuffer payload, long publishTimestamp) {}
                };
        for (JsonNode c : root.path("cases")) {
            String name = c.path("name").asString();
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            try {
                WorkerStats stats = new WorkerStats(registry);
                DeliveryVerifier verifier = new DeliveryVerifier(stats);
                Map<String, SequenceWindow> windows = new HashMap<>();
                for (JsonNode evt : c.path("events")) {
                    String topic = evt.path("topic").asString();
                    String sub = evt.path("subscription").asString();
                    byte[] payload = Base64.getDecoder().decode(evt.path("payloadBase64").asString());
                    String expectedOutcome = evt.path("expectedOutcome").asString();

                    verifier.callback(topic, sub, noop).messageReceived(payload, 1L);

                    if ("IGNORED".equals(expectedOutcome)) {
                        assertThat(DeliveryStamp.isStamped(payload)).as("%s ignored", name).isFalse();
                    } else {
                        long producerId = DeliveryStamp.producerId(payload);
                        long sequence = DeliveryStamp.sequence(payload);
                        SequenceWindow window =
                                windows.computeIfAbsent(
                                        topic + "\0" + sub + "\0" + producerId, k -> new SequenceWindow());
                        assertThat(window.record(sequence).name())
                                .as("%s outcome for seq=%d", name, sequence)
                                .isEqualTo(expectedOutcome);
                    }
                }
                JsonNode expectedCounters = c.path("expectedCounters");
                CountersStats actual = stats.toCountersStats();
                assertThat(actual.delivered())
                        .as("%s delivered", name)
                        .isEqualTo(expectedCounters.path("delivered").asLong());
                assertThat(actual.duplicated())
                        .as("%s duplicated", name)
                        .isEqualTo(expectedCounters.path("duplicated").asLong());
                assertThat(actual.outOfOrder())
                        .as("%s outOfOrder", name)
                        .isEqualTo(expectedCounters.path("outOfOrder").asLong());
            } finally {
                registry.close();
            }
        }
    }

    // SEM-LAT-05, SEM-LAT-06, SEM-LAT-07: 4-digit HdrHistogram clamping, skew handling, and V2 base64
    @Test
    void semLat05And06And07MatchHistogramClampVectors() throws Exception {
        JsonNode root = loadVector("histogram-clamps.json");
        for (JsonNode c : root.path("cases")) {
            String name = c.path("name").asString();
            long maxMicros = c.path("highestTrackableMicros").asLong();
            boolean skipNegatives = c.path("skipNegatives").asBoolean();
            long inputMicros = c.path("inputMicros").asLong();

            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            try {
                LatencyMetric metric =
                        skipNegatives
                                ? LatencyMetric.skewTolerant(maxMicros, "m", "d", registry)
                                : LatencyMetric.clamped(maxMicros, "m", "d", registry);
                metric.record(inputMicros);
                Histogram interval = metric.takeInterval();
                assertThat(interval.getNumberOfSignificantValueDigits())
                        .as("%s sigDigits", name)
                        .isEqualTo(c.path("significantDigits").asInt());
                assertThat(interval.getTotalCount())
                        .as("%s totalCount", name)
                        .isEqualTo(c.path("expectedTotalCount").asLong());
                assertThat(interval.getMinValue())
                        .as("%s minValue", name)
                        .isEqualTo(c.path("expectedMinValue").asLong());
                assertThat(interval.getMaxValue())
                        .as("%s maxValue", name)
                        .isEqualTo(c.path("expectedMaxValue").asLong());

                // Decoded, because the compressed bytes depend on the zlib implementation and level
                assertThat(decodeHistogram(HistogramSerializer.encode(interval, 64 * 1024)))
                        .as("%s encoded histogram", name)
                        .isEqualTo(
                                decodeHistogram(
                                        Base64.getDecoder().decode(c.path("expectedHdrHistogramV2Base64").asString())));
            } finally {
                registry.close();
            }
        }
    }

    private static Histogram decodeHistogram(byte[] encoded) throws DataFormatException {
        return Histogram.decodeFromCompressedByteBuffer(ByteBuffer.wrap(encoded), Long.MIN_VALUE);
    }

    // SEM-MSG-03: Zipfian normalized probabilities, key formatting, and parameter bounds
    @Test
    void semMsg03MatchesZipfianWeightVectors() throws IOException {
        JsonNode root = loadVector("zipfian-weights.json");
        for (JsonNode c : root.path("cases")) {
            String name = c.path("name").asString();
            int keys = c.path("keys").asInt();
            double exponent = c.path("exponent").asDouble();
            boolean valid = c.path("valid").asBoolean();
            if (!valid) {
                assertThatThrownBy(() -> new KeyDistribution(keys, exponent))
                        .as("%s invalid Zipfian params", name)
                        .isInstanceOf(IllegalArgumentException.class);
                continue;
            }
            KeyDistribution kd = new KeyDistribution(keys, exponent);
            KeyDistributor distributor = KeyDistributor.build(KeyDistributorType.ZIPFIAN, kd);
            List<String> expectedKeys = new ArrayList<>();
            c.path("expectedKeys").forEach(k -> expectedKeys.add(k.asString()));

            int samples = 1_000_000;
            Map<String, Integer> counts = new HashMap<>();
            for (int s = 0; s < samples; s++) {
                counts.merge(distributor.next().orElseThrow(), 1, Integer::sum);
            }
            assertThat(expectedKeys).as("%s keys", name).containsAll(counts.keySet());
            // Five standard deviations of a share at most, and half of what an exponent off by 2% shifts
            // the first key
            Offset<Double> tolerance = within(0.0025);
            double cumulative = 0;
            for (int i = 0; i < keys; i++) {
                double share = (double) counts.getOrDefault(expectedKeys.get(i), 0) / samples;
                cumulative += share;
                assertThat(share)
                        .as("%s share[%d]", name, i)
                        .isCloseTo(c.path("expectedProbabilities").get(i).asDouble(), tolerance);
                assertThat(cumulative)
                        .as("%s cumulative share[%d]", name, i)
                        .isCloseTo(c.path("expectedCdf").get(i).asDouble(), tolerance);
            }
        }
    }

    // SEM-MSG-04: deterministic header keys, 64-entry pool, ASCII alphanumeric values, send cycling
    @Test
    void semMsg04MatchesHeaderKeyVectors(@TempDir Path tempDir) throws Exception {
        JsonNode root = loadVector("header-keys.json");
        SecureRandom random = new SecureRandom();
        for (JsonNode c : root.path("cases")) {
            String name = c.path("name").asString();
            int count = c.path("count").asInt();
            int valueSize = c.path("valueSize").asInt();
            if (!c.path("valid").asBoolean()) {
                assertThatThrownBy(() -> new MessageHeaders(count, valueSize))
                        .as("%s invalid headers", name)
                        .isInstanceOf(IllegalArgumentException.class);
                continue;
            }
            MessageHeaders headers = new MessageHeaders(count, valueSize);
            List<Map<String, byte[]>> pool = headers.pool(random);
            assertThat(pool).as("%s pool size", name).hasSize(c.path("expectedPoolSize").asInt());

            List<String> expectedKeys = new ArrayList<>();
            c.path("expectedKeys").forEach(k -> expectedKeys.add(k.asString()));
            String alphabet = c.path("allowedAlphabet").asString();

            for (Map<String, byte[]> entry : pool) {
                assertThat(entry).as("%s keys", name).containsOnlyKeys(expectedKeys);
                for (byte[] val : entry.values()) {
                    assertThat(val).hasSize(valueSize);
                    String str = new String(val, StandardCharsets.US_ASCII);
                    for (int i = 0; i < str.length(); i++) {
                        assertThat(alphabet.indexOf(str.charAt(i)))
                                .as("%s char %s in alphabet", name, str.charAt(i))
                                .isGreaterThanOrEqualTo(0);
                    }
                }
            }

            JsonNode sends = c.path("sampleSendIndices");
            JsonNode poolIndices = c.path("expectedPoolIndices");
            List<Map<String, byte[]>> sent = sendHeadersWithLocalWorker(tempDir, headers, 128);
            // By identity: each pool entry is its own map, also when the values are equal
            Set<Map<String, byte[]>> distinct = Collections.newSetFromMap(new IdentityHashMap<>());
            distinct.addAll(sent);
            assertThat(distinct).as("%s header sets sent", name).hasSize(pool.size());
            for (int i = 0; i < sends.size(); i++) {
                assertThat(sent.get(sends.get(i).asInt()))
                        .as("%s headers of send %d", name, sends.get(i).asInt())
                        .isSameAs(sent.get(poolIndices.get(i).asInt()));
            }
        }
    }

    // The headers of the first sends of one producer, in send order
    private static List<Map<String, byte[]>> sendHeadersWithLocalWorker(
            Path tempDir, MessageHeaders headers, int count) throws Exception {
        Path config =
                Files.writeString(
                        tempDir.resolve("header-driver.yaml"),
                        "driverClass: " + HeaderCapturingDriver.class.getName() + "\n");
        BlockingQueue<Map<String, byte[]>> captured = new LinkedBlockingQueue<>();
        HeaderCapturingDriver.captured = captured;
        List<Map<String, byte[]>> sent = new ArrayList<>();
        try (LocalWorker worker = new LocalWorker()) {
            worker.initializeDriver(config);
            worker.createProducers(worker.createTopics(new TopicsInfo(1, 1)));
            worker.startLoad(
                    new ProducerWorkAssignment(
                            PayloadTemplates.of(List.of(new byte[8]), null),
                            10_000,
                            KeyDistributorType.NO_KEY,
                            null,
                            false,
                            headers));
            while (sent.size() < count) {
                Map<String, byte[]> next = captured.poll(10, TimeUnit.SECONDS);
                assertThat(next).as("send %d", sent.size()).isNotNull();
                sent.add(next);
            }
        }
        return sent;
    }

    // SEM-MSG-05: payload weight validation and boundary ticket-to-bucket mapping
    @Test
    void semMsg05MatchesPayloadWeightVectors() throws IOException {
        JsonNode root = loadVector("payload-weights.json");
        for (JsonNode c : root.path("cases")) {
            String name = c.path("name").asString();
            int count = c.path("payloadCount").asInt();
            List<byte[]> templates = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                templates.add(new byte[] {(byte) i});
            }
            int[] weights = toIntArray(c.get("weights"));

            if (!c.path("valid").asBoolean()) {
                assertThatThrownBy(
                                () -> {
                                    PayloadTemplates pt = PayloadTemplates.of(templates, weights);
                                    PayloadSampler.of(pt.templates(), pt.weights());
                                })
                        .as("%s invalid payload weights", name)
                        .isInstanceOf(IllegalArgumentException.class);
                continue;
            }

            PayloadTemplates pt = PayloadTemplates.of(templates, weights);
            PayloadSampler sampler = PayloadSampler.of(pt.templates(), pt.weights());
            if (c.path("uniform").asBoolean()) {
                assertThat(sampler.next(new java.util.Random(1))).isIn(templates);
                continue;
            }

            int[] expectedCumulative = toIntArray(c.get("expectedCumulativeWeights"));
            for (JsonNode draw : c.path("draws")) {
                int ticket = draw.path("ticket").asInt();
                int expectedBucket = draw.path("expectedBucket").asInt();
                assertThat(MessageSizeDistribution.bucketIndexForTicket(ticket, expectedCumulative))
                        .as("%s ticket %d", name, ticket)
                        .isEqualTo(expectedBucket);
                RandomGenerator fixedTicket =
                        new RandomGenerator() {
                            @Override
                            public long nextLong() {
                                return ticket;
                            }

                            @Override
                            public int nextInt(int bound) {
                                return ticket;
                            }
                        };
                assertThat(sampler.next(fixedTicket))
                        .as("%s sampler ticket %d", name, ticket)
                        .isSameAs(pt.templates().get(expectedBucket));
            }
        }
    }

    // SEM-MSG-06: topic naming pattern <prefix>-<7-digit index>-<7 random chars>
    @Test
    void semMsg06MatchesTopicNameVectors(@TempDir Path tempDir) throws Exception {
        JsonNode root = loadVector("topic-names.json");
        for (JsonNode c : root.path("cases")) {
            String name = c.path("name").asString();
            String prefix = c.path("prefix").asString();
            int count = c.path("numberOfTopics").asInt();
            List<String> created = generateTopicsWithLocalWorker(tempDir, prefix, count);
            assertThat(created).hasSize(count);
            for (int i = 0; i < count; i++) {
                String pattern = c.path("expectedPatterns").get(i).asString();
                assertThat(created.get(i)).as("%s topic %d", name, i).matches(pattern);
            }
        }
        assertThat(ResourceNames.randomSuffix()).matches("^[A-Za-z0-9_-]{7}$");
    }

    private static List<String> generateTopicsWithLocalWorker(Path tempDir, String prefix, int count)
            throws Exception {
        Path config =
                Files.writeString(
                        tempDir.resolve("topic-driver-" + prefix + ".yaml"),
                        "driverClass: " + PrefixDriver.class.getName() + "\nprefix: " + prefix + "\n");
        try (LocalWorker worker = new LocalWorker()) {
            worker.initializeDriver(config);
            return worker.createTopics(new TopicsInfo(count, 1));
        }
    }

    public static final class HeaderCapturingDriver extends PrefixDriver {
        private static volatile Queue<Map<String, byte[]>> captured = new LinkedBlockingQueue<>();

        @Override
        public boolean supportsHeaders() {
            return true;
        }

        @Override
        public CompletableFuture<BenchmarkProducer> createProducer(String topic) {
            return CompletableFuture.completedFuture(
                    new BenchmarkProducer() {
                        @Override
                        public CompletableFuture<Void> sendAsync(Optional<String> key, byte[] payload) {
                            throw new AssertionError("sent without headers");
                        }

                        @Override
                        public CompletableFuture<Void> sendAsync(
                                Optional<String> key, byte[] payload, Map<String, byte[]> headers) {
                            captured.add(headers);
                            return CompletableFuture.completedFuture(null);
                        }

                        @Override
                        public void close() {}
                    });
        }
    }

    public static class PrefixDriver implements BenchmarkDriver {
        private String prefix = "synthetic";

        @Override
        public void initialize(Path configurationFile, MeterRegistry statsLogger) throws IOException {
            for (String line : Files.readAllLines(configurationFile)) {
                if (line.startsWith("prefix:")) {
                    prefix = line.substring("prefix:".length()).strip();
                }
            }
        }

        @Override
        public String getTopicNamePrefix() {
            return prefix;
        }

        @Override
        public CompletableFuture<Void> createTopic(String topic, int partitions) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<BenchmarkProducer> createProducer(String topic) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CompletableFuture<io.github.mihkels.omb.driver.BenchmarkConsumer> createConsumer(
                String topic, String subscriptionName, ConsumerCallback consumerCallback) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() {}
    }

    private static int @Nullable [] toIntArray(@Nullable JsonNode node) {
        if (node == null || node.isNull()) {
            return null;
        }
        int[] values = new int[node.size()];
        for (int i = 0; i < node.size(); i++) {
            values[i] = node.get(i).asInt();
        }
        return values;
    }
}
