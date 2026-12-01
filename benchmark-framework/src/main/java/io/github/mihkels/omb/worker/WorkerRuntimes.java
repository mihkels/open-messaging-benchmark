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

import io.github.mihkels.omb.worker.commands.WorkerHealth;
import java.util.SortedSet;
import java.util.TreeSet;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Names the worker implementations and client libraries of a run, so results from different client
 * stacks are never compared without the reader knowing (ADR 0021).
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
     */
    public record Stack(String runtime, @Nullable String client) {}

    /**
     * Asks every remote worker for its {@code runtime} and {@code client} on {@code /health}. A
     * worker that does not report a runtime is a Java worker from before the field; in-process and
     * local driver process workers are Java. Java workers report no client.
     *
     * @param worker the run's worker
     * @return the run's runtimes and client libraries
     */
    public static Stack of(Worker worker) {
        if (!(worker instanceof DistributedWorkersEnsemble ensemble)) {
            return new Stack(WorkerHealth.JAVA_RUNTIME, null);
        }
        SortedSet<String> runtimes = new TreeSet<>();
        SortedSet<String> clients = new TreeSet<>();
        for (Worker remote : ensemble.workers()) {
            try {
                WorkerHealth health = remote.health();
                String runtime = health.runtime();
                runtimes.add(runtime == null ? WorkerHealth.JAVA_RUNTIME : runtime);
                String client = health.client();
                if (client != null) {
                    clients.add(client);
                }
            } catch (RuntimeException e) {
                // Best effort, like the clock probe: the run is not failed for a label
                log.atWarn()
                        .setMessage("Cannot ask worker {} for its runtime: {}")
                        .addArgument(remote::id)
                        .addArgument(e::toString)
                        .log();
                runtimes.add(UNKNOWN);
            }
        }
        return new Stack(
                String.join(",", runtimes), clients.isEmpty() ? null : String.join(",", clients));
    }
}
