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
package io.github.mihkels.omb.driver.bookkeeper;

import dlshade.org.apache.bookkeeper.stats.NullStatsLogger;
import dlshade.org.apache.distributedlog.DLSN;
import dlshade.org.apache.distributedlog.DistributedLogConfiguration;
import dlshade.org.apache.distributedlog.api.AsyncLogWriter;
import dlshade.org.apache.distributedlog.api.DistributedLogManager;
import dlshade.org.apache.distributedlog.api.LogReader;
import dlshade.org.apache.distributedlog.api.namespace.Namespace;
import dlshade.org.apache.distributedlog.api.namespace.NamespaceBuilder;
import io.github.mihkels.omb.driver.BenchmarkConsumer;
import io.github.mihkels.omb.driver.BenchmarkDriver;
import io.github.mihkels.omb.driver.BenchmarkProducer;
import io.github.mihkels.omb.driver.ClientLibraries;
import io.github.mihkels.omb.driver.ConsumerCallback;
import io.github.mihkels.omb.driver.DriverConfigs;
import io.github.mihkels.omb.driver.ResourceCreator;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.IOException;
import java.io.StringReader;
import java.net.URI;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;
import org.apache.commons.configuration2.PropertiesConfiguration;
import org.apache.commons.configuration2.ex.ConfigurationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Benchmark driver testing distributedlog. */
public class DlogBenchmarkDriver implements BenchmarkDriver {

    private static final Logger log = LoggerFactory.getLogger(DlogBenchmarkDriver.class);

    private Namespace namespace;
    private final Set<List<String>> subscriptions = ConcurrentHashMap.newKeySet();

    public DlogBenchmarkDriver() {}

    DlogBenchmarkDriver(Namespace namespace) {
        this.namespace = namespace;
    }

    /**
     * Parses {@code dlogConf} with interpolation off. It arrives over the worker API, and
     * commons-configuration2 would otherwise expand {@code ${file:...}}, {@code ${env:...}} and
     * similar references into values such as {@code zkAclId} that are sent to the ZooKeeper in {@code
     * dlogUri}. The driver process also turns these lookups off for every configuration.
     *
     * @param dlogConf the {@code dlogConf} properties text
     * @return the DistributedLog configuration
     * @throws IOException if the text is not valid properties
     */
    static DistributedLogConfiguration dlogConfiguration(String dlogConf) throws IOException {
        DistributedLogConfiguration conf = new DistributedLogConfiguration();
        // Without an interpolator, values are returned as written
        conf.setInterpolator(null);
        try {
            PropertiesConfiguration propsConf = new PropertiesConfiguration();
            propsConf.setInterpolator(null);
            propsConf.read(new StringReader(dlogConf));
            conf.loadConf(propsConf);
        } catch (ConfigurationException e) {
            // dlogConf may hold bkDigestPW, so never log or echo it.
            throw new IOException("Failed to load dlog configuration", e);
        }
        return conf;
    }

    @Override
    public void initialize(Path configurationFile, MeterRegistry meterRegistry) throws IOException {
        Config config = DriverConfigs.read(configurationFile, Config.class);

        DistributedLogConfiguration conf = dlogConfiguration(config.dlogConf);
        if (config.dlogUri == null) {
            throw new IllegalArgumentException("BookKeeper config needs dlogUri");
        }
        URI dlogUri = URI.create(config.dlogUri);

        // BookKeeper client metrics are not exported.
        namespace =
                NamespaceBuilder.newBuilder()
                        .conf(conf)
                        .uri(dlogUri)
                        .statsLogger(NullStatsLogger.INSTANCE)
                        .build();

        log.info("Initialized distributedlog namespace at {}", dlogUri);
    }

    @Override
    public String getTopicNamePrefix() {
        return "test-stream";
    }

    @Override
    public Optional<String> clientLibrary() {
        return ClientLibraries.fromClass(
                "distributedlog-core-shaded",
                NamespaceBuilder.class,
                "org.apache.distributedlog",
                "distributedlog-core-shaded");
    }

    @Override
    public boolean supportsSharedSubscriptions() {
        return false;
    }

    @Override
    public CompletableFuture<Void> createTopic(String topic, int partitions) {
        if (partitions > 1) {
            // Producers and consumers open a single log per topic, so extra partitions would sit unused.
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException(
                            "DistributedLog driver supports one partition per topic, but the workload asks for "
                                    + partitions
                                    + " (set partitionsPerTopic: 1)"));
        }
        return CompletableFuture.runAsync(() -> {
            try {
                namespace.createLog(topic);
                log.info("Successfully created topic {}", topic);
            } catch (IOException ioe) {
                log.error("Failed to create topic {}", topic, ioe);
                throw new RuntimeException(ioe);
            }
        });
    }

    @Override
    public CompletableFuture<BenchmarkProducer> createProducer(String topic) {
        CompletableFuture<DistributedLogManager> manager = openLog(topic);
        CompletableFuture<AsyncLogWriter> writer =
                manager.thenComposeAsync(DistributedLogManager::openAsyncLogWriter);
        CompletableFuture<AutoCloseable> ownedManager = manager.thenApply(dlm -> dlm);
        // Abandoned writer cleanup must not block a DistributedLog completion thread.
        CompletableFuture<AutoCloseable> ownedWriter = writer.thenApplyAsync(OwnedWriter::new);
        return ResourceCreator.compose(
                CompletableFuture.completedFuture(List.of(ownedManager, ownedWriter)),
                Function.identity(),
                resources ->
                        new DlogBenchmarkProducer(
                                (DistributedLogManager) resources.get(0),
                                ((OwnedWriter) resources.get(1)).writer()));
    }

    @Override
    public CompletableFuture<BenchmarkConsumer> createConsumer(
            String topic, String subscriptionName, ConsumerCallback consumerCallback) {
        if (!subscriptions.add(List.of(topic, subscriptionName))) {
            // Every reader replays the whole log, so a second consumer would double the received count.
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException(
                            "DistributedLog driver does not support shared subscriptions: subscription "
                                    + subscriptionName
                                    + " on topic "
                                    + topic
                                    + " already has a consumer (set consumerPerSubscription: 1)"));
        }
        CompletableFuture<DistributedLogManager> manager = openLog(topic);
        CompletableFuture<LogReader> initialReader =
                manager.thenApplyAsync(dlm -> {
                    try {
                        return Objects.requireNonNull(
                                dlm.openLogReader(DLSN.InitialDLSN), "initial log reader");
                    } catch (IOException e) {
                        throw new CompletionException(e);
                    }
                });
        CompletableFuture<AutoCloseable> ownedManager = manager.thenApply(dlm -> dlm);
        CompletableFuture<AutoCloseable> ownedReader = initialReader.thenApply(reader -> reader);
        return ResourceCreator.compose(
                CompletableFuture.completedFuture(List.of(ownedManager, ownedReader)),
                Function.identity(),
                resources ->
                        new DlogBenchmarkConsumer(
                                (DistributedLogManager) resources.get(0),
                                (LogReader) resources.get(1),
                                consumerCallback));
    }

    private CompletableFuture<DistributedLogManager> openLog(String topic) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                return Objects.requireNonNull(namespace.openLog(topic), "log manager");
            } catch (IOException e) {
                throw new CompletionException(e);
            }
        });
    }

    private record OwnedWriter(AsyncLogWriter writer) implements AutoCloseable {
        private OwnedWriter {
            Objects.requireNonNull(writer, "log writer");
        }

        @Override
        public void close() throws ExecutionException, InterruptedException {
            writer.asyncClose().get();
        }
    }

    @Override
    public void close() throws Exception {
        log.info("Shutting down BookKeeper benchmark driver");

        if (null != namespace) {
            namespace.close();
        }

        log.info("BookKeeper benchmark driver successfully shut down");
    }
}
