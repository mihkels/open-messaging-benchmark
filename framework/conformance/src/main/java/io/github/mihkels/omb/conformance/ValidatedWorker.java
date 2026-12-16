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

import io.github.mihkels.omb.worker.Worker;
import io.github.mihkels.omb.worker.commands.ConsumerAssignment;
import io.github.mihkels.omb.worker.commands.CountersStats;
import io.github.mihkels.omb.worker.commands.CumulativeLatencies;
import io.github.mihkels.omb.worker.commands.PeriodStats;
import io.github.mihkels.omb.worker.commands.ProducerWorkAssignment;
import io.github.mihkels.omb.worker.commands.RunPhase;
import io.github.mihkels.omb.worker.commands.TopicsInfo;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

/**
 * A {@link Worker} over the conformance client, so scenarios written against {@code Worker}, such
 * as {@link FunctionalSmoke}, check every live response against the OpenAPI schema. The caller owns
 * the driver process and the client.
 */
final class ValidatedWorker implements Worker {
    private final ConformanceDriverClient client;

    ValidatedWorker(ConformanceDriverClient client) {
        this.client = client;
    }

    @FunctionalInterface
    private interface Call<T> {
        T call() throws IOException, InterruptedException;
    }

    @FunctionalInterface
    private interface Action {
        void run() throws IOException, InterruptedException;
    }

    private static void run(Action action) {
        unchecked(() -> {
            action.run();
            return Boolean.TRUE;
        });
    }

    private static <T> T unchecked(Call<T> call) {
        try {
            return call.call();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted", e);
        }
    }

    @Override
    public void initializeDriver(Path driverConfigFile) throws IOException, InterruptedException {
        client.initializeDriver(Files.readString(driverConfigFile, StandardCharsets.UTF_8));
    }

    @Override
    public void setPhase(RunPhase phase) {
        run(() -> client.setPhase(phase));
    }

    @Override
    public List<String> createTopics(TopicsInfo topicsInfo) {
        return unchecked(() -> client.createTopics(topicsInfo));
    }

    @Override
    public void createProducers(List<String> topics) {
        run(() -> client.createProducers(topics));
    }

    @Override
    public void createConsumers(ConsumerAssignment consumerAssignment) {
        run(() -> client.createConsumers(consumerAssignment));
    }

    @Override
    public void probeProducers() {
        run(() -> client.probeProducers());
    }

    @Override
    public void startLoad(ProducerWorkAssignment producerWorkAssignment) {
        run(() -> client.startLoad(producerWorkAssignment));
    }

    @Override
    public void adjustPublishRate(double publishRate) {
        run(() -> client.adjustPublishRate(publishRate));
    }

    @Override
    public void pauseConsumers() {
        run(() -> client.pauseConsumers());
    }

    @Override
    public void resumeConsumers() {
        run(() -> client.resumeConsumers());
    }

    @Override
    public CountersStats getCountersStats() {
        return unchecked(client::countersStats);
    }

    @Override
    public PeriodStats getPeriodStats() {
        return unchecked(client::periodStats);
    }

    @Override
    public CumulativeLatencies getCumulativeLatencies() {
        return unchecked(client::cumulativeLatencies);
    }

    @Override
    public void resetStats() {
        run(() -> client.resetStats());
    }

    @Override
    public void stopAll() {
        run(() -> client.stopAll());
    }

    @Override
    public String id() {
        return "conformance";
    }

    @Override
    public void close() {
        // The caller closes the client and the driver process
    }
}
