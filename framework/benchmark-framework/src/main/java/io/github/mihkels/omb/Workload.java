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
package io.github.mihkels.omb;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonSetter;
import com.fasterxml.jackson.annotation.Nulls;
import io.github.mihkels.omb.utils.distributor.KeyDistribution;
import io.github.mihkels.omb.utils.distributor.KeyDistributorType;
import io.github.mihkels.omb.utils.payload.MessageHeaders;
import io.github.mihkels.omb.utils.payload.MessageSizeDistribution;
import io.github.mihkels.omb.utils.payload.PayloadGenerator;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.jspecify.annotations.Nullable;

public class Workload {
    /** Protocol delivery stamp header bytes written at the start of stamped payloads. */
    static final int DELIVERY_STAMP_LENGTH = 20;

    public @Nullable String name;

    /** Number of topics to create in the test. */
    public int topics;

    /** Number of partitions each topic will contain. */
    public int partitionsPerTopic;

    public KeyDistributorType keyDistributor = KeyDistributorType.NO_KEY;

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public @Nullable KeyDistribution keyDistribution;

    public int messageSize;

    /** Optional weighted size buckets; when configured, this takes precedence over messageSize. */
    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    @JsonSetter(nulls = Nulls.AS_EMPTY)
    public Map<String, Integer> messageSizeDistribution = Map.of();

    public boolean usesMessageSizeDistribution() {
        return !messageSizeDistribution.isEmpty();
    }

    public boolean useRandomizedPayloads;
    public double randomBytesRatio;
    public int randomizedPayloadPoolSize;

    public @Nullable String payloadFile;

    /** Optional generated payloads with a target compression ratio; excludes the other sources. */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public @Nullable PayloadGenerator payloadGenerator;

    /** Optional generated headers sent with every message; needs a driver that supports them. */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public @Nullable MessageHeaders headers;

    public int subscriptionsPerTopic;

    public int producersPerTopic;

    public int consumerPerSubscription;

    public int producerRate;

    /**
     * If the consumer backlog is > 0, the generator will accumulate messages until the requested
     * amount of storage is retained and then it will start the consumers to drain it.
     *
     * <p>The testDurationMinutes will be overruled to allow the test to complete when the consumer
     * has drained all the backlog and it's on par with the producer
     */
    public long consumerBacklogSizeGB = 0;

    /**
     * The ratio of the backlog that can remain and yet the backlog still be considered empty, and
     * thus the workload can complete at the end of the configured duration. In some systems it is not
     * feasible for the backlog to be drained fully and thus the workload will run indefinitely. In
     * such circumstances, one may be content to achieve a partial drain such as 99% of the backlog.
     * The value should be on somewhere between 0.0 and 1.0, where 1.0 indicates that the backlog
     * should be fully drained, and 0.0 indicates a best effort, where the workload will complete
     * after the specified time irrespective of how much of the backlog has been drained.
     */
    public double backlogDrainRatio = 1.0;

    public int testDurationMinutes;

    public int warmupDurationMinutes = 1;

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public @Nullable Thresholds thresholds;

    /**
     * Times to run the workload with each driver; {@code --repeat} overrides it. Absent runs once.
     */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public @Nullable Integer repeat;

    /**
     * Stamps each message with its producer and sequence number in the first {@value
     * #DELIVERY_STAMP_LENGTH} payload bytes, and counts lost, duplicated and reordered messages. Off
     * by default, which leaves payloads untouched.
     */
    @JsonInclude(JsonInclude.Include.NON_DEFAULT)
    public boolean verifyDelivery;

    /**
     * Reports per-partition traffic and latency and consumer rebalances, summarized per period as
     * {@code partitionSkew} and {@code rebalanceEvents} in the result. Needs a driver that supports
     * partition telemetry. Off by default, which keeps the send and receive paths unchanged.
     */
    @JsonInclude(JsonInclude.Include.NON_DEFAULT)
    public boolean partitionTelemetry;

    /** Optional limits for the built-in run checks; absent uses the defaults. */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public @Nullable RunChecks checks;

    /**
     * One step of a rate profile: the rate moves linearly from the previous stage's target to this
     * one over the duration. The first stage starts at its own target, so it holds.
     *
     * @param durationMinutes the stage length; 0 jumps straight to the target
     * @param targetRate the total msg/s across all producers at the end of the stage
     */
    public record Stage(int durationMinutes, int targetRate) {}

    /** Optional rate profile replacing {@link #producerRate} and {@link #testDurationMinutes}. */
    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    @JsonSetter(nulls = Nulls.AS_EMPTY)
    public List<Stage> stages = List.of();

    public boolean usesStages() {
        return !stages.isEmpty();
    }

    /**
     * A window of the measured run in which consumers stop while producers keep publishing.
     *
     * @param afterMinutes minutes into the measured run before consumers pause
     * @param durationMinutes how long consumers stay paused
     */
    public record ConsumerPause(int afterMinutes, int durationMinutes) {}

    /** Optional mid-run consumer pause; the catch-up after it is timed in the result. */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public @Nullable ConsumerPause consumerPause;

    /**
     * The measured window length.
     *
     * @return the sum of the stage durations, or {@link #testDurationMinutes}
     */
    public int measuredMinutes() {
        return usesStages()
                ? stages.stream().mapToInt(Stage::durationMinutes).sum()
                : testDurationMinutes;
    }

    /**
     * The message size used for backlog and result calculations.
     *
     * @return the distribution's weighted average size, or {@link #messageSize}
     */
    public int effectiveMessageSize() {
        return usesMessageSizeDistribution()
                ? new MessageSizeDistribution(messageSizeDistribution).getAvgSize()
                : messageSize;
    }

    /**
     * Rejects settings that would otherwise fail only after broker resources are created.
     *
     * @throws IllegalArgumentException if the workload is invalid
     */
    public void validate() {
        if (producerRate < 0) {
            throw new IllegalArgumentException("producerRate must not be negative");
        }
        if (warmupDurationMinutes < 0) {
            throw new IllegalArgumentException("warmupDurationMinutes must not be negative");
        }
        if (consumerBacklogSizeGB < 0) {
            throw new IllegalArgumentException("consumerBacklogSizeGB must not be negative");
        }
        if (Double.isNaN(backlogDrainRatio) || backlogDrainRatio < 0.0 || backlogDrainRatio > 1.0) {
            throw new IllegalArgumentException("backlogDrainRatio must be between 0.0 and 1.0");
        }
        if (repeat != null && repeat < 1) {
            throw new IllegalArgumentException("repeat must be at least 1");
        }
        if (thresholds != null) {
            thresholds.validate(this);
        }
        if (checks != null) {
            checks.validate();
        }
        validatePayloads();
        if (usesStages()) {
            validateStages(stages);
        }
        ConsumerPause pause = consumerPause;
        if (pause != null) {
            validatePause(pause);
        }
        if (consumerBacklogSizeGB > 0) {
            validateBacklog();
        }
        if (verifyDelivery) {
            validateVerifyDelivery();
        }
    }

    private void validateVerifyDelivery() {
        if (producersPerTopic <= 0 || subscriptionsPerTopic <= 0) {
            throw new IllegalArgumentException(
                    "verifyDelivery needs at least one producer and one subscription per topic");
        }
        if (usesMessageSizeDistribution()) {
            for (int size : new MessageSizeDistribution(messageSizeDistribution).getBucketSizes()) {
                if (size < DELIVERY_STAMP_LENGTH) {
                    throw new IllegalArgumentException(
                            "verifyDelivery needs payloads of at least "
                                    + DELIVERY_STAMP_LENGTH
                                    + " bytes, got "
                                    + size);
                }
            }
            return;
        }
        if (messageSize < DELIVERY_STAMP_LENGTH) {
            throw new IllegalArgumentException(
                    "verifyDelivery needs payloads of at least "
                            + DELIVERY_STAMP_LENGTH
                            + " bytes, got "
                            + messageSize);
        }
    }

    private void validatePayloads() {
        PayloadGenerator generator = payloadGenerator;
        if (generator != null) {
            validatePayloadGenerator(generator);
        }
        if (useRandomizedPayloads && !usesMessageSizeDistribution() && randomizedPayloadPoolSize <= 0) {
            throw new IllegalArgumentException("Randomized payload pool size must be positive");
        }
        if (usesMessageSizeDistribution()) {
            new MessageSizeDistribution(messageSizeDistribution);
        }
    }

    /**
     * Whether a correct driver keeps each producer's messages in order for every subscription: a
     * single partition read by a single consumer.
     *
     * @return true if reordering is a defect rather than expected
     */
    public boolean expectsOrdering() {
        return partitionsPerTopic <= 1 && consumerPerSubscription <= 1;
    }

    private void validatePayloadGenerator(PayloadGenerator generator) {
        if (payloadFile != null) {
            throw new IllegalArgumentException("payloadGenerator and payloadFile are mutually exclusive");
        }
        if (useRandomizedPayloads) {
            throw new IllegalArgumentException(
                    "payloadGenerator and useRandomizedPayloads are mutually exclusive");
        }
        if (!usesMessageSizeDistribution()) {
            if (messageSize <= 0) {
                throw new IllegalArgumentException("Message size must be positive with payloadGenerator");
            }
            return;
        }
        // Each bucket's weight is repeated for its poolSize payloads, and the sampler sums them as int
        int totalWeight =
                Arrays.stream(new MessageSizeDistribution(messageSizeDistribution).getWeights()).sum();
        try {
            Math.multiplyExact(totalWeight, generator.poolSize());
        } catch (ArithmeticException e) {
            throw new IllegalArgumentException(
                    "payloadGenerator poolSize times the distribution weights exceeds the supported total",
                    e);
        }
    }

    private void validateStages(List<Stage> profile) {
        if (producerRate != 0) {
            throw new IllegalArgumentException("stages and producerRate are mutually exclusive");
        }
        if (testDurationMinutes != 0) {
            throw new IllegalArgumentException("stages and testDurationMinutes are mutually exclusive");
        }
        if (consumerBacklogSizeGB > 0) {
            throw new IllegalArgumentException("stages cannot be combined with a consumer backlog");
        }
        for (Stage stage : profile) {
            if (stage.targetRate() <= 0) {
                throw new IllegalArgumentException("Stage targetRate must be positive");
            }
            if (stage.durationMinutes() < 0) {
                throw new IllegalArgumentException("Stage durationMinutes must not be negative");
            }
        }
        if (measuredMinutes() <= 0) {
            throw new IllegalArgumentException("stages must last at least one minute in total");
        }
    }

    private void validatePause(ConsumerPause pause) {
        if (consumerBacklogSizeGB > 0) {
            throw new IllegalArgumentException(
                    "consumerPause cannot be combined with a consumer backlog");
        }
        if (producerRate == 0 && !usesStages()) {
            throw new IllegalArgumentException("consumerPause requires a fixed producerRate or stages");
        }
        if (pause.afterMinutes() < 0) {
            throw new IllegalArgumentException("consumerPause afterMinutes must not be negative");
        }
        if (pause.durationMinutes() <= 0) {
            throw new IllegalArgumentException("consumerPause durationMinutes must be positive");
        }
        // Strict, so some of the run is left to time the drain
        if ((long) pause.afterMinutes() + pause.durationMinutes() >= measuredMinutes()) {
            throw new IllegalArgumentException("consumerPause must end before the measured run ends");
        }
    }

    private void validateBacklog() {
        if (producerRate == 0) {
            throw new IllegalArgumentException(
                    "Cannot probe producer sustainable rate when building backlog");
        }
        if (effectiveMessageSize() <= 0) {
            throw new IllegalArgumentException("Message size must be positive when building a backlog");
        }
    }
}
