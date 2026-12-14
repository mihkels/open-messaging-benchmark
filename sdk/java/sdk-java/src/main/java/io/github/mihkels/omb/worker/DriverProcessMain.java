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

import io.github.mihkels.omb.metrics.otlp.OtlpExport;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Entry point of a driver process started by {@code ProcessWorker}. Runs a {@link LocalWorker} on
 * the driver's own classpath and serves it over HTTP on a loopback port, which is written to the
 * file given with {@code --port-file}. Every request must carry the token the supervisor wrote to
 * the file given with {@code --token-file}, which is deleted once read. Each {@code --tag
 * key=value} becomes a common tag of every metric. The process exits when its standard input is
 * closed, so it never outlives its supervisor.
 */
public final class DriverProcessMain {

    private static final Logger log = LoggerFactory.getLogger(DriverProcessMain.class);
    private static final Duration SHUTDOWN_TIMEOUT = Duration.ofSeconds(10);
    static final String KAFKA_CONFIG_PROVIDERS = "org.apache.kafka.automatic.config.providers";
    static final String CONFIGURATION2_LOOKUPS =
            "org.apache.commons.configuration2.interpol.ConfigurationInterpolator.defaultPrefixLookups";

    private DriverProcessMain() {}

    /**
     * Driver configs arrive over the worker API, so client libraries must not expand references that
     * read local files, environment variables or system properties: a client then sends them to a
     * broker of the caller's choice. This turns off Kafka {@code config.providers} and the {@code
     * ${file:...}}, {@code ${env:...}} and similar lookups of commons-configuration2, which
     * BookKeeper (DistributedLog) uses for {@code dlogConf}. An operator can still opt in by setting
     * either property in {@code OMB_DRIVER_JVM_OPTS}.
     */
    static void disableConfigFileLookups() {
        if (System.getProperty(KAFKA_CONFIG_PROVIDERS) == null) {
            System.setProperty(KAFKA_CONFIG_PROVIDERS, "none");
        }
        if (System.getProperty(CONFIGURATION2_LOOKUPS) == null) {
            // An empty list turns every default lookup off
            System.setProperty(CONFIGURATION2_LOOKUPS, "");
        }
    }

    /**
     * Parses a flag that may appear only once. The supervisor writes its own {@code --port-file} and
     * {@code --token-file} first, so a repeated one can only come from a forged argument.
     *
     * @param current the value parsed so far, or {@code null}
     * @param flag the flag name, for the error message
     * @param value the flag's argument
     * @return the parsed path
     * @throws IllegalArgumentException if the flag was already given
     */
    private static Path once(@Nullable Path current, String flag, String value) {
        if (current != null) {
            throw new IllegalArgumentException(flag + " given more than once");
        }
        return Path.of(value);
    }

    record Arguments(Path portFile, Path tokenFile, Tags tags) {}

    /**
     * Parses the launch flags. Unknown arguments are ignored.
     *
     * @param args the command line
     * @return the parsed flags
     * @throws IllegalArgumentException if a required flag is missing, a file flag is repeated or a
     *     tag is malformed
     */
    static Arguments parse(String... args) {
        Path portFile = null;
        Path tokenFile = null;
        List<String> tags = new ArrayList<>();
        int i = 0;
        while (i < args.length) {
            if ("--port-file".equals(args[i]) && i + 1 < args.length) {
                portFile = once(portFile, "--port-file", args[i + 1]);
                i += 2;
            } else if ("--token-file".equals(args[i]) && i + 1 < args.length) {
                tokenFile = once(tokenFile, "--token-file", args[i + 1]);
                i += 2;
            } else if ("--tag".equals(args[i]) && i + 1 < args.length) {
                tags.add(args[i + 1]);
                i += 2;
            } else {
                i++;
            }
        }
        if (portFile == null || tokenFile == null) {
            throw new IllegalArgumentException("--port-file and --token-file are required");
        }
        return new Arguments(portFile, tokenFile, commonTags(tags));
    }

    // DriverProcessServer lives for the whole process; closed by the shutdown hook
    @SuppressWarnings("java:S2095")
    public static void main(String[] args) throws Exception {
        disableConfigFileLookups();
        Arguments arguments;
        try {
            arguments = parse(args);
        } catch (IllegalArgumentException e) {
            System.err.println(e.getMessage());
            System.err.println(
                    "Usage: DriverProcessMain --port-file <file> --token-file <file> [--tag <key>=<value>]...");
            System.exit(2);
            return;
        }
        Path portFile = arguments.portFile();
        String token = DriverProcessServer.readToken(arguments.tokenFile());

        Thread supervisorMonitor =
                Thread.ofPlatform()
                        .daemon()
                        .name("driver-supervisor-monitor")
                        .start(DriverProcessMain::exitWhenSupervisorDisconnects);

        PrometheusMeterRegistry prometheus = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        MeterRegistry registry = OtlpExport.withOtlp(prometheus, System.getenv());
        // Common tags only reach meters registered after them, so they are set before any meter
        registry.config().commonTags(arguments.tags());
        new JvmResourceMetrics().bindTo(registry, "driver");
        LocalWorker worker = new LocalWorker(registry);
        DriverProcessServer server = new DriverProcessServer(worker, prometheus::scrape, token);
        server.start("127.0.0.1", 0);
        int port = server.port();

        Runnable shutdown =
                () -> {
                    // Closing the server closes the worker (stopping the driver) and stops HTTP
                    try {
                        server.close();
                    } catch (Exception e) {
                        log.warn("Failed to close worker", e);
                    }
                    // Publishes the last OTLP step of a short run
                    registry.close();
                };
        Runtime.getRuntime().addShutdownHook(new Thread(shutdown, "driver-process-shutdown"));

        Path tmp = portFile.resolveSibling(portFile.getFileName() + ".tmp");
        Files.writeString(tmp, Integer.toString(port), StandardCharsets.US_ASCII);
        Files.move(tmp, portFile, StandardCopyOption.ATOMIC_MOVE);
        log.info("Driver process listening on 127.0.0.1:{}", port);

        supervisorMonitor.join();
    }

    /**
     * Parses {@code key=value} tag arguments.
     *
     * @param tags the arguments
     * @return the tags
     * @throws IllegalArgumentException if an argument has no {@code =} or an empty key
     */
    static Tags commonTags(List<String> tags) {
        Tags result = Tags.empty();
        for (String tag : tags) {
            int separator = tag.indexOf('=');
            if (separator <= 0) {
                throw new IllegalArgumentException("Tag must be key=value: " + tag);
            }
            result = result.and(tag.substring(0, separator), tag.substring(separator + 1));
        }
        return result;
    }

    // DriverProcessMain is excluded from coverage, so renaming the unused catch variable would add
    // a new line that can never be covered
    @SuppressWarnings("java:S7467")
    private static void exitWhenSupervisorDisconnects() {
        try {
            // The supervisor never writes; EOF means it closed the pipe or died
            int read = 0;
            while (read != -1) {
                read = System.in.read();
            }
        } catch (IOException e) {
            log.debug("Supervisor pipe failed", e);
        }
        log.info("Supervisor disconnected, stopping driver process");
        Thread.ofPlatform()
                .daemon()
                .name("driver-shutdown-watchdog")
                .start(() -> {
                    try {
                        Thread.sleep(SHUTDOWN_TIMEOUT);
                    } catch (InterruptedException _) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    log.error("Driver shutdown exceeded {}; forcing exit", SHUTDOWN_TIMEOUT);
                    Runtime.getRuntime().halt(1);
                });
        System.exit(0);
    }
}
