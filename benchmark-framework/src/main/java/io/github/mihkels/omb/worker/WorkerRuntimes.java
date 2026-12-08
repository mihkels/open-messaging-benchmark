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

import io.github.mihkels.omb.worker.commands.DriverInfo;
import io.github.mihkels.omb.worker.commands.SdkInfo;
import io.github.mihkels.omb.worker.commands.WorkerHealth;
import java.util.List;
import java.util.Optional;
import java.util.SortedSet;
import java.util.TreeSet;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Names the worker implementations, SDKs, and client libraries of a run, so results from different
 * client stacks are never compared without the reader knowing (ADR 0021, ADR 0023).
 */
public final class WorkerRuntimes {
    /** The runtime recorded when a remote worker cannot be asked. */
    static final String UNKNOWN = "unknown";

    private static final Logger log = LoggerFactory.getLogger(WorkerRuntimes.class);

    private WorkerRuntimes() {}

    /**
     * The stack of a run.
     *
     * @param runtime the distinct runtimes, sorted and comma-separated, such as {@code java} or
     *     {@code java,rust}
     * @param client the distinct client libraries that workers report, sorted and comma-separated,
     *     such as {@code librdkafka 2.16.0}, or {@code null} when no worker reports one
     * @param sdk the distinct SDKs that workers report, sorted and comma-separated, such as {@code
     *     java 0.6.0}, or {@code null} when no worker reports one
     */
    public record Stack(String runtime, @Nullable String client, @Nullable String sdk) {
        /**
         * Creates a stack without SDK metadata, for callers predating {@code /info}.
         *
         * @param runtime the distinct runtimes
         * @param client the distinct client libraries, or {@code null} when none
         */
        public Stack(String runtime, @Nullable String client) {
            this(runtime, client, null);
        }
    }

    /**
     * Formats an {@link SdkInfo} as {@code "<language> <version>"}.
     *
     * @param sdk the SDK metadata to format
     * @return the formatted SDK string
     */
    public static String formatSdk(SdkInfo sdk) {
        return sdk.language() + " " + sdk.version();
    }

    /**
     * Asks every worker for its stack via {@link Worker#info()}, falling back to {@link
     * Worker#health()} when {@code info()} is empty (such as older supervisors returning 404).
     *
     * @param worker the run's worker
     * @return the run's runtimes, client libraries, and SDKs
     */
    public static Stack of(Worker worker) {
        List<Worker> targets =
                worker instanceof DistributedWorkersEnsemble ensemble
                        ? ensemble.workers()
                        : List.of(worker);
        SortedSet<String> runtimes = new TreeSet<>();
        SortedSet<String> clients = new TreeSet<>();
        SortedSet<String> sdks = new TreeSet<>();
        for (Worker target : targets) {
            try {
                Optional<DriverInfo> maybeInfo = target.info();
                if (maybeInfo.isPresent()) {
                    DriverInfo info = maybeInfo.get();
                    runtimes.add(info.runtime());
                    addIfPresent(clients, info.client());
                    sdks.add(formatSdk(info.sdk()));
                } else {
                    WorkerHealth health = target.health();
                    String runtime = health == null ? null : health.runtime();
                    runtimes.add(runtime == null || runtime.isBlank() ? WorkerHealth.JAVA_RUNTIME : runtime);
                    addIfPresent(clients, health == null ? null : health.client());
                }
            } catch (RuntimeException e) {
                // Best effort, like the clock probe: the run is not failed for a label
                log.atWarn()
                        .setMessage("Cannot ask worker {} for its runtime: {}")
                        .addArgument(target::id)
                        .addArgument(e::toString)
                        .log();
                runtimes.add(UNKNOWN);
            }
        }
        return new Stack(
                String.join(",", runtimes),
                clients.isEmpty() ? null : String.join(",", clients),
                sdks.isEmpty() ? null : String.join(",", sdks));
    }

    private static void addIfPresent(SortedSet<String> values, @Nullable String value) {
        if (value != null && !value.isBlank()) {
            values.add(value);
        }
    }
}
