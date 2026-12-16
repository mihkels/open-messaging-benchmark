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

import com.fasterxml.jackson.annotation.JsonValue;
import io.github.mihkels.omb.utils.distributor.KeyDistribution;
import io.github.mihkels.omb.utils.distributor.KeyDistributorType;
import io.github.mihkels.omb.utils.payload.MessageHeaders;
import java.time.Duration;
import java.util.List;
import org.jspecify.annotations.Nullable;

/**
 * Workload matrix exercised when comparing a candidate driver bundle against the Java reference
 * loopback bundle.
 */
public enum CrossSdkScenario {
    STEADY_LOOPBACK("steady-loopback", "Steady-rate loopback workload", false, 1),
    INJECTED_STALL(
            "injected-stall", "Loopback workload with external SIGSTOP/SIGCONT stall", false, 1),
    ADJUST_PUBLISH_RATE("adjust-publish-rate", "Mid-run POST /adjust-publish-rate step", false, 1),
    VERIFY_DELIVERY(
            "verify-delivery", "Delivery verification exact-once and ordering counters", true, 2),
    KEYS_AND_HEADERS("keys-and-headers", "KEY_ROUND_ROBIN, ZIPFIAN, and message headers", false, 1),
    MULTI_TOPIC_PARTITION(
            "multi-topic-partition", "Multiple topics and multiple partitions per topic", false, 2);

    private final String id;
    private final String description;
    private final boolean verifyDelivery;
    private final int subscriptionsPerTopic;

    CrossSdkScenario(
            String id, String description, boolean verifyDelivery, int subscriptionsPerTopic) {
        this.id = id;
        this.description = description;
        this.verifyDelivery = verifyDelivery;
        this.subscriptionsPerTopic = subscriptionsPerTopic;
    }

    /**
     * Resolves a scenario by its kebab-case {@link #id()}.
     *
     * @param id scenario identifier
     * @return matching scenario
     * @throws IllegalArgumentException if unknown
     */
    public static CrossSdkScenario fromId(String id) {
        for (CrossSdkScenario scenario : values()) {
            if (scenario.id.equals(id)) {
                return scenario;
            }
        }
        throw new IllegalArgumentException("Unknown cross-SDK scenario: " + id);
    }

    /**
     * Stable kebab-case scenario identifier.
     *
     * @return scenario identifier
     */
    @JsonValue
    public String id() {
        return id;
    }

    /**
     * Human-readable scenario summary.
     *
     * @return scenario description
     */
    public String description() {
        return description;
    }

    /**
     * Whether this scenario enables {@code verifyDelivery}.
     *
     * @return {@code true} if delivery verification is enabled
     */
    public boolean verifyDelivery() {
        return verifyDelivery;
    }

    /**
     * Subscriptions per topic in the scenario.
     *
     * @return subscriptions per topic
     */
    public int subscriptionsPerTopic() {
        return subscriptionsPerTopic;
    }

    List<PhaseSpec> phases() {
        return switch (this) {
            case STEADY_LOOPBACK ->
                    List.of(
                            PhaseSpec.steady(
                                    new TopologySpec(1, 1, 2, 1, 2, 256, false),
                                    2_000.0,
                                    Duration.ofMillis(200),
                                    Duration.ofMillis(1_000),
                                    KeyDistributorType.NO_KEY,
                                    null,
                                    null));
            case INJECTED_STALL ->
                    List.of(
                            new PhaseSpec(
                                    new TopologySpec(1, 1, 2, 1, 1, 128, false),
                                    500.0,
                                    0.0,
                                    Duration.ofMillis(200),
                                    Duration.ofMillis(200),
                                    Duration.ofMillis(250),
                                    Duration.ofMillis(550),
                                    KeyDistributorType.NO_KEY,
                                    null,
                                    null));
            case ADJUST_PUBLISH_RATE ->
                    List.of(
                            new PhaseSpec(
                                    new TopologySpec(1, 1, 2, 1, 1, 128, false),
                                    1_000.0,
                                    3_000.0,
                                    Duration.ofMillis(200),
                                    Duration.ofMillis(500),
                                    Duration.ZERO,
                                    Duration.ofMillis(500),
                                    KeyDistributorType.NO_KEY,
                                    null,
                                    null));
            case VERIFY_DELIVERY ->
                    List.of(
                            PhaseSpec.steady(
                                    new TopologySpec(1, 1, 2, 2, 2, 128, true),
                                    2_000.0,
                                    Duration.ofMillis(200),
                                    Duration.ofMillis(1_000),
                                    KeyDistributorType.NO_KEY,
                                    null,
                                    null));
            case KEYS_AND_HEADERS ->
                    List.of(
                            PhaseSpec.steady(
                                    new TopologySpec(1, 1, 2, 1, 1, 128, false),
                                    2_000.0,
                                    Duration.ofMillis(150),
                                    Duration.ofMillis(500),
                                    KeyDistributorType.KEY_ROUND_ROBIN,
                                    null,
                                    new MessageHeaders(3, 8)),
                            PhaseSpec.steady(
                                    new TopologySpec(1, 1, 2, 1, 1, 128, false),
                                    2_000.0,
                                    Duration.ofMillis(150),
                                    Duration.ofMillis(500),
                                    KeyDistributorType.ZIPFIAN,
                                    new KeyDistribution(100, 0.99),
                                    new MessageHeaders(3, 8)));
            case MULTI_TOPIC_PARTITION ->
                    List.of(
                            PhaseSpec.steady(
                                    new TopologySpec(3, 4, 2, 2, 2, 256, false),
                                    2_000.0,
                                    Duration.ofMillis(200),
                                    Duration.ofMillis(1_000),
                                    KeyDistributorType.NO_KEY,
                                    null,
                                    null));
        };
    }

    record TopologySpec(
            int topics,
            int partitionsPerTopic,
            int producersPerTopic,
            int subscriptionsPerTopic,
            int consumersPerSubscription,
            int payloadSize,
            boolean verifyDelivery) {}

    record PhaseSpec(
            TopologySpec topology,
            double initialRate,
            double adjustedRate,
            Duration warmup,
            Duration beforeAction,
            Duration stallDuration,
            Duration afterAction,
            KeyDistributorType keyDistributorType,
            @Nullable KeyDistribution keyDistribution,
            @Nullable MessageHeaders headers) {

        static PhaseSpec steady(
                TopologySpec topology,
                double rate,
                Duration warmup,
                Duration measure,
                KeyDistributorType keyDistributorType,
                @Nullable KeyDistribution keyDistribution,
                @Nullable MessageHeaders headers) {
            return new PhaseSpec(
                    topology,
                    rate,
                    0.0,
                    warmup,
                    measure,
                    Duration.ZERO,
                    Duration.ZERO,
                    keyDistributorType,
                    keyDistribution,
                    headers);
        }
    }
}
