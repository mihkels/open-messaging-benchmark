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

import io.github.mihkels.omb.worker.commands.ConsumerAssignment;
import io.github.mihkels.omb.worker.commands.CountersStats;
import io.github.mihkels.omb.worker.commands.CumulativeLatencies;
import io.github.mihkels.omb.worker.commands.DriverInfo;
import io.github.mihkels.omb.worker.commands.PeriodStats;
import io.github.mihkels.omb.worker.commands.ProducerWorkAssignment;
import io.github.mihkels.omb.worker.commands.RunContext;
import io.github.mihkels.omb.worker.commands.RunPhase;
import io.github.mihkels.omb.worker.commands.TopicsInfo;
import io.github.mihkels.omb.worker.commands.WorkerHealth;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;

public interface Worker extends AutoCloseable {

    default void setRunContext(RunContext run) {}

    default void setPhase(RunPhase phase) {}

    /**
     * Initializes the driver selected by a driver configuration file. Where the driver is loaded from
     * is decided by the worker itself, for example by {@link ProcessWorker}'s driver location.
     *
     * @param driverConfigFile the driver configuration file
     * @throws Exception if the driver cannot be initialized
     */
    @SuppressWarnings("java:S112") // Driver SPI initialize() is declared as throws Exception
    void initializeDriver(Path driverConfigFile) throws Exception;

    List<String> createTopics(TopicsInfo topicsInfo);

    void createProducers(List<String> topics);

    void createConsumers(ConsumerAssignment consumerAssignment);

    void probeProducers();

    void startLoad(ProducerWorkAssignment producerWorkAssignment);

    void adjustPublishRate(double publishRate);

    void pauseConsumers();

    void resumeConsumers();

    CountersStats getCountersStats();

    PeriodStats getPeriodStats();

    CumulativeLatencies getCumulativeLatencies();

    void resetStats();

    void stopAll();

    /**
     * Whether cleanup has left this worker in a known state suitable for another driver. The
     * conservative default prevents reusing remote or custom workers after a cleanup failure.
     *
     * @return true only when reuse after a failed cleanup is known to be safe
     */
    default boolean canReuseAfterFailure() {
        return false;
    }

    /**
     * Reports whether this worker and its driver are alive. Must answer quickly and never block on a
     * driver call, since the coordinator's watchdog and Kubernetes probes poll it.
     *
     * @return the health; by default a worker whose driver is always running
     */
    default WorkerHealth health() {
        return WorkerHealth.RUNNING;
    }

    /**
     * Returns metadata about the worker's protocol version, SDK, runtime, client library, and driver
     * capabilities.
     *
     * @return the driver metadata, or empty when unavailable (before initialization or on older
     *     workers)
     */
    default Optional<DriverInfo> info() {
        return Optional.empty();
    }

    /**
     * Returns {@link #info()} with capabilities scoped to the workers that would receive producers
     * when {@link #createProducers} is called with {@code plannedProducers} topics.
     *
     * @param plannedProducers the number of producers the workload will create
     * @return the driver metadata, or empty when unavailable
     */
    default Optional<DriverInfo> info(int plannedProducers) {
        return info();
    }

    String id();
}
