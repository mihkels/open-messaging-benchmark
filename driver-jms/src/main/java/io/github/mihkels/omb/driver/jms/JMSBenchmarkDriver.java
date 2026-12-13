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
package io.github.mihkels.omb.driver.jms;

import io.github.mihkels.omb.driver.BenchmarkConsumer;
import io.github.mihkels.omb.driver.BenchmarkDriver;
import io.github.mihkels.omb.driver.BenchmarkProducer;
import io.github.mihkels.omb.driver.ClientLibraries;
import io.github.mihkels.omb.driver.ConfiguredClasses;
import io.github.mihkels.omb.driver.ConsumerCallback;
import io.github.mihkels.omb.driver.DriverConfigs;
import io.github.mihkels.omb.driver.Failures;
import io.github.mihkels.omb.driver.jms.config.JMSConfig;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.IOException;
import java.io.InputStream;
import java.io.StringReader;
import java.lang.reflect.Constructor;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.CodeSource;
import java.util.Enumeration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.regex.Pattern;
import javax.jms.Connection;
import javax.jms.ConnectionFactory;
import javax.jms.Destination;
import javax.jms.MessageConsumer;
import javax.jms.Session;
import javax.jms.Topic;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.ObjectMapper;

public class JMSBenchmarkDriver implements BenchmarkDriver {

    private @Nullable ConnectionFactory connectionFactory;
    private @Nullable Connection connection;
    private JMSConfig config = new JMSConfig();
    private @Nullable BenchmarkDriver delegateForAdminOperations;
    private final Set<List<String>> subscriptions = ConcurrentHashMap.newKeySet();

    @Override
    public void initialize(Path configurationFile, MeterRegistry statsLogger)
            throws IOException, InterruptedException {
        this.config = readConfig(configurationFile);
        // Before the admin delegate connects anywhere
        checkFactoryConfiguration(config.connectionFactoryConfigurationParam);
        try {
            if (!config.delegateForAdminOperationsClassName.isEmpty()) {
                log.info(
                        "Initializing Driver for Admin operations {}",
                        config.delegateForAdminOperationsClassName);
                delegateForAdminOperations =
                        ConfiguredClasses.load(
                                        config.delegateForAdminOperationsClassName,
                                        BenchmarkDriver.class,
                                        JMSBenchmarkDriver.class.getClassLoader())
                                .getConstructor()
                                .newInstance();
                delegateForAdminOperations.initialize(configurationFile, statsLogger);
            }

            connectionFactory = buildConnectionFactory();
            connection = connectionFactory.createConnection();
            connection.start();
        } catch (Exception t) {
            try {
                close();
            } catch (Exception closeFailure) {
                if (closeFailure != t) {
                    t.addSuppressed(closeFailure);
                }
            }
            if (t instanceof InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw interrupted;
            }
            throw new IOException("Cannot initialize JMS benchmark driver", t);
        }
    }

    // A file: URI where a value starts, a ${...} placeholder (Kafka config providers in the client
    // bundled with older Kafka JMS providers) or a JAAS login module that performs JNDI lookups
    private static final Pattern LOCAL_REFERENCE =
            Pattern.compile("(?i)(?<![a-z0-9])file:|\\$\\{|JndiLoginModule|LdapLoginModule");

    /**
     * Checks the provider configuration from the driver config before the provider sees it. It
     * arrives over the worker API and is passed whole to the provider's client, whose own settings
     * can read local files and send them to the broker the caller chooses: Pulsar JMS {@code
     * authParams: file:...}, or {@code config.providers} placeholders in the old kafka-clients that
     * Kafka JMS jars bundle, which predates the driver process's protection.
     *
     * @param configuration the connection factory configuration, or {@code null}
     */
    static void checkFactoryConfiguration(@Nullable String configuration) {
        if (configuration != null && LOCAL_REFERENCE.matcher(configuration).find()) {
            throw new IllegalArgumentException(
                    "connectionFactoryConfigurationParam must not reference local files (file:),"
                            + " contain ${...} placeholders or JNDI login modules; give values inline");
        }
    }

    private ConnectionFactory buildConnectionFactory() throws ReflectiveOperationException {
        Class<? extends ConnectionFactory> clazz =
                ConfiguredClasses.load(
                        config.connectionFactoryClassName,
                        ConnectionFactory.class,
                        Thread.currentThread().getContextClassLoader());

        // constructor with a String (like DataStax Pulsar JMS)
        try {
            Constructor<? extends ConnectionFactory> constructor = clazz.getConstructor(String.class);
            return constructor.newInstance(config.connectionFactoryConfigurationParam);
        } catch (NoSuchMethodException _) {
            // No String constructor: try the Properties one
        }

        // constructor with Properties (like Confluent Kafka)
        try {
            Constructor<? extends ConnectionFactory> constructor = clazz.getConstructor(Properties.class);
            Properties props = new Properties();
            ObjectMapper mapper = new ObjectMapper();
            Map map =
                    mapper.readValue(new StringReader(config.connectionFactoryConfigurationParam), Map.class);
            props.putAll(map);
            return constructor.newInstance(props);
        } catch (NoSuchMethodException _) {
            // No Properties constructor either: reported below
        }

        throw new IllegalArgumentException(
                "Connection factory "
                        + clazz.getName()
                        + " has neither a String nor a Properties constructor");
    }

    @Override
    public boolean supportsHeaders() {
        return true;
    }

    @Override
    public boolean supportsSharedSubscriptions() {
        return config.use20api;
    }

    @Override
    public String getTopicNamePrefix() {
        BenchmarkDriver delegate = delegateForAdminOperations;
        if (delegate != null) {
            return delegate.getTopicNamePrefix();
        }
        return config.topicNamePrefix;
    }

    @Override
    public Optional<String> clientLibrary() {
        ConnectionFactory factory = connectionFactory;
        if (factory != null) {
            Optional<String> provider = detectProviderLibrary(factory.getClass());
            if (provider.isPresent()) {
                return provider;
            }
        }
        return ClientLibraries.fromClass(
                "jakarta.jms-api", ConnectionFactory.class, "jakarta.jms", "jakarta.jms-api");
    }

    private static Optional<String> detectProviderLibrary(Class<?> factoryClass) {
        Package pkg = factoryClass.getPackage();
        String title = null;
        String version = null;
        if (pkg != null) {
            title = normalizeToken(pkg.getImplementationTitle());
            version = normalizeToken(pkg.getImplementationVersion());
            if (title != null && version != null) {
                return ClientLibraries.format(title, version);
            }
        }
        return detectProviderFromJar(factoryClass, title, version);
    }

    private static Optional<String> detectProviderFromJar(
            Class<?> factoryClass, @Nullable String title, @Nullable String version) {
        CodeSource source = factoryClass.getProtectionDomain().getCodeSource();
        if (source == null || source.getLocation() == null) {
            return Optional.empty();
        }
        try {
            Path location = Path.of(source.getLocation().toURI());
            if (!Files.isRegularFile(location)) {
                return Optional.empty();
            }
            try (JarFile jar = new JarFile(location.toFile())) {
                Enumeration<JarEntry> entries = jar.entries();
                while (entries.hasMoreElements()) {
                    JarEntry entry = entries.nextElement();
                    String entryName = entry.getName();
                    if (entryName.startsWith("META-INF/maven/") && entryName.endsWith("/pom.properties")) {
                        Properties props = new Properties();
                        try (InputStream in = jar.getInputStream(entry)) {
                            props.load(in);
                        }
                        String name = title != null ? title : normalizeToken(props.getProperty("artifactId"));
                        String resolvedVersion =
                                version != null ? version : normalizeToken(props.getProperty("version"));
                        if (name != null && resolvedVersion != null) {
                            return ClientLibraries.format(name, resolvedVersion);
                        }
                    }
                }
            }
        } catch (IOException | URISyntaxException | RuntimeException e) {
            log.debug("Failed to inspect JMS provider metadata for {}", factoryClass.getName(), e);
        }
        return Optional.empty();
    }

    private static @Nullable String normalizeToken(@Nullable String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.strip();
        return trimmed.isEmpty() || "unknown".equalsIgnoreCase(trimmed) ? null : trimmed;
    }

    @Override
    public CompletableFuture<Void> createTopic(String topic, int partitions) {
        BenchmarkDriver delegate = delegateForAdminOperations;
        if (delegate != null) {
            return delegate.createTopic(topic, partitions);
        }
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletableFuture<BenchmarkProducer> createProducer(String topic) {
        Connection connection = this.connection;
        if (connection == null) {
            return CompletableFuture.failedFuture(closedFailure());
        }
        Session session = null;
        try {
            if (config.sendWithTransactions) {
                return CompletableFuture.completedFuture(
                        JMSBenchmarkTransactionProducer.create(
                                connection, topic, config.use20api, config.properties));
            } else {
                session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
                Destination destination = session.createTopic(topic);
                return CompletableFuture.completedFuture(
                        JMSBenchmarkProducer.create(session, destination, config.use20api, config.properties));
            }
        } catch (Exception err) {
            Failures.closeAfterFailure(err, session);
            return CompletableFuture.failedFuture(err);
        }
    }

    @Override
    public CompletableFuture<BenchmarkConsumer> createConsumer(
            String topic, String subscriptionName, ConsumerCallback consumerCallback) {
        if (!config.use20api && !subscriptions.add(List.of(topic, subscriptionName))) {
            // Each 1.1 consumer is its own subscriber, so a second one would receive every message again.
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException(
                            "JMS driver with use20api: false creates a non-shared subscriber per consumer:"
                                    + " subscription "
                                    + subscriptionName
                                    + " on topic "
                                    + topic
                                    + " already has a consumer (set consumerPerSubscription: 1 or"
                                    + " use20api: true)"));
        }
        ConnectionFactory factory = connectionFactory;
        if (factory == null) {
            return CompletableFuture.failedFuture(closedFailure());
        }
        Connection consumerConnection = null;
        Session session = null;
        MessageConsumer durableConsumer = null;
        try {
            String selector = config.messageSelector.isEmpty() ? null : config.messageSelector;
            consumerConnection = factory.createConnection();
            session = consumerConnection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            Topic destination = session.createTopic(topic);
            if (config.use20api) {
                durableConsumer =
                        session.createSharedDurableConsumer(destination, subscriptionName, selector);
            } else {
                // in JMS 1.0 we should use session.createDurableSubscriber()
                // but it is not supported in Confluent Kafka JMS client
                durableConsumer = session.createConsumer(destination, selector);
            }
            return CompletableFuture.completedFuture(
                    JMSBenchmarkConsumer.create(
                            consumerConnection, durableConsumer, consumerCallback, config.use20api));
        } catch (Exception err) {
            Failures.closeAfterFailure(err, durableConsumer, session, consumerConnection);
            return CompletableFuture.failedFuture(err);
        }
    }

    @Override
    public synchronized void close() throws Exception {
        log.info("Shutting down JMS benchmark driver");
        Connection producerConnection = connection;
        ConnectionFactory factory = connectionFactory;
        BenchmarkDriver delegate = delegateForAdminOperations;
        connection = null;
        connectionFactory = null;
        delegateForAdminOperations = null;

        Failures failures = new Failures();
        failures.closeRestoringInterruptNow(producerConnection);
        if (factory instanceof AutoCloseable closeable) {
            failures.closeRestoringInterruptNow(closeable);
        }
        failures.closeRestoringInterruptNow(delegate);
        failures.throwIfAny();
        log.info("JMS benchmark driver successfully shut down");
    }

    private static IllegalStateException closedFailure() {
        return new IllegalStateException("JMS benchmark driver is not initialized or already closed");
    }

    private static JMSConfig readConfig(Path configurationFile) throws IOException {
        return DriverConfigs.read(configurationFile, JMSConfig.class);
    }

    private static final Logger log = LoggerFactory.getLogger(JMSBenchmarkDriver.class);
}
