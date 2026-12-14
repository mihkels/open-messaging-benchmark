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

import static io.github.mihkels.omb.plugin.PluginFixtures.driverSource;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.mihkels.omb.plugin.PluginBundle;
import io.github.mihkels.omb.plugin.PluginFixtures;
import io.github.mihkels.omb.plugin.PluginRegistry;
import io.github.mihkels.omb.worker.commands.TopicsInfo;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

/**
 * Verifies that the Java bundle launcher {@code bin/run.sh} produces the same effective JVM flags
 * as the previous {@code java @java.args} invocation and honors {@code OMB_DRIVER_JVM_OPTS}, bundle
 * config-lookup defaults, {@code OMB_LOG_DIR}, and {@code OMB_LOG_FORMAT}.
 */
@ResourceLock(Resources.SYSTEM_PROPERTIES)
class BundleLauncherParityTest {

    private static final String KAFKA_PROP = "org.apache.kafka.automatic.config.providers";
    private static final String BOOKKEEPER_PROP =
            "org.apache.commons.configuration2.interpol.ConfigurationInterpolator.defaultPrefixLookups";

    @TempDir Path dir;

    @Test
    void bundleLauncherMatchesPreviousJavaArgsFileEffectiveFlags() throws Exception {
        Path bundleDir = dir.resolve("parity");
        String driverClass = "fixture.parity.ParityDriver";
        PluginFixtures.v2JavaBundle(
                bundleDir,
                "parity",
                List.of("-XX:+PrintCommandLineFlags"),
                Map.of(driverClass, driverSource(driverClass, "\"parity\"", "")),
                List.of());

        Path argsFile = dir.resolve("java.args");
        List<String> javaArgsEntries = new ArrayList<>();
        javaArgsEntries.add("-XX:+PrintCommandLineFlags");
        javaArgsEntries.addAll(JvmOptions.DEFAULTS);
        javaArgsEntries.add("-Domb.log.name=benchmark-driver");
        javaArgsEntries.add("-cp");
        javaArgsEntries.add(".:lib/*:ext/*");
        javaArgsEntries.add("io.github.mihkels.omb.worker.DriverProcessMain");
        Files.writeString(argsFile, String.join("\n", javaArgsEntries) + "\n");

        Path launcherWork = Files.createDirectories(dir.resolve("launcher-work"));
        Path argsWork = Files.createDirectories(dir.resolve("args-work"));
        Files.writeString(launcherWork.resolve("token"), "parity-token");
        Files.writeString(argsWork.resolve("token"), "parity-token");

        String launcherFlags =
                runDriverProcessMain(
                        bundleDir,
                        List.of(
                                bundleDir.resolve("bin/run.sh").toString(),
                                "-XX:+PrintCommandLineFlags",
                                "--port-file",
                                launcherWork.resolve("port").toString(),
                                "--token-file",
                                launcherWork.resolve("token").toString()));
        String javaArgsFlags =
                runDriverProcessMain(
                        bundleDir,
                        List.of(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "@" + argsFile,
                                "--port-file",
                                argsWork.resolve("port").toString(),
                                "--token-file",
                                argsWork.resolve("token").toString()));

        assertThat(launcherFlags).contains("-XX:+UseG1GC").isEqualTo(javaArgsFlags);
    }

    @Test
    void driverJvmOptsOverridesBundleDefaultsAndConfigLookupProperties() throws Exception {
        Path plugins = dir.resolve("plugins");
        String probeExpr =
                "\"kafka=\" + System.getProperty(\""
                        + KAFKA_PROP
                        + "\", \"unset\")"
                        + " + \"|bk=\" + System.getProperty(\""
                        + BOOKKEEPER_PROP
                        + "\", \"unset\")"
                        + " + \"|args=\" + String.join(\",\", "
                        + "java.lang.management.ManagementFactory.getRuntimeMXBean().getInputArguments())";

        String kafkaDriver = "fixture.kafka.ProbeDriver";
        PluginFixtures.v2JavaBundle(
                plugins.resolve("kafka"),
                "kafka",
                List.of("-D" + KAFKA_PROP + "=none"),
                Map.of(kafkaDriver, driverSource(kafkaDriver, probeExpr, "")),
                List.of());

        String bkDriver = "fixture.bk.ProbeDriver";
        PluginFixtures.v2JavaBundle(
                plugins.resolve("bookkeeper"),
                "bookkeeper",
                List.of("-D" + BOOKKEEPER_PROP + "="),
                Map.of(bkDriver, driverSource(bkDriver, probeExpr, "")),
                List.of());

        Path kafkaConfig =
                Files.writeString(
                        dir.resolve("kafka.yaml"),
                        "name: kafka\ndriver: kafka\ndriverClass: " + kafkaDriver + "\n");
        Path bkConfig =
                Files.writeString(
                        dir.resolve("bookkeeper.yaml"),
                        "name: bk\ndriver: bookkeeper\ndriverClass: " + bkDriver + "\n");

        String oldOptions = System.getProperty(ProcessWorker.JVM_OPTS_PROPERTY);
        try (ProcessWorker worker =
                new ProcessWorker(() -> PluginRegistry.discover(List.of(plugins)))) {
            System.clearProperty(ProcessWorker.JVM_OPTS_PROPERTY);

            worker.initializeDriver(kafkaConfig);
            String kafkaDefault = worker.createTopics(new TopicsInfo(1, 1)).getFirst();
            assertThat(kafkaDefault).contains("kafka=none|");
            for (String flag : JvmOptions.DEFAULTS) {
                assertThat(kafkaDefault).contains(flag);
            }

            System.setProperty(ProcessWorker.JVM_OPTS_PROPERTY, "-Xmx256m -D" + KAFKA_PROP + "=file,env");
            worker.initializeDriver(kafkaConfig);
            String kafkaOverride = worker.createTopics(new TopicsInfo(1, 1)).getFirst();
            assertThat(kafkaOverride)
                    .contains("kafka=file,env|")
                    .contains("-Xmx256m")
                    .doesNotContain("-XX:+UseG1GC")
                    .doesNotContain("-Dio.netty.leakDetection.level=disabled");

            System.clearProperty(ProcessWorker.JVM_OPTS_PROPERTY);
            worker.initializeDriver(bkConfig);
            String bkDefault = worker.createTopics(new TopicsInfo(1, 1)).getFirst();
            assertThat(bkDefault).contains("|bk=|");

            System.setProperty(ProcessWorker.JVM_OPTS_PROPERTY, "-Xmx256m -D" + BOOKKEEPER_PROP + "=env");
            worker.initializeDriver(bkConfig);
            String bkOverride = worker.createTopics(new TopicsInfo(1, 1)).getFirst();
            assertThat(bkOverride).contains("|bk=env|");
        } finally {
            if (oldOptions == null) {
                System.clearProperty(ProcessWorker.JVM_OPTS_PROPERTY);
            } else {
                System.setProperty(ProcessWorker.JVM_OPTS_PROPERTY, oldOptions);
            }
        }
    }

    @Test
    void honorsLogDirAndLogFormatEnvironmentVariables() throws Exception {
        Path plugins = dir.resolve("log-plugins");
        String logDriver = "fixture.log.LogDriver";
        PluginFixtures.v2JavaBundle(
                plugins.resolve("log"),
                "log",
                List.of(),
                Map.of(
                        logDriver,
                        driverSource(
                                logDriver,
                                "System.getProperty(\"omb.log.name\")"
                                        + " + \"|\" + System.getProperty(\"omb.log.format\", \"unset\")",
                                "")),
                List.of());
        Path logDir = Files.createDirectories(dir.resolve("driver-logs"));
        PluginBundle bundle = PluginBundle.load(plugins.resolve("log"));

        Path work = Files.createDirectories(dir.resolve("log-work"));
        Files.writeString(work.resolve("token"), "log-token");
        ProcessBuilder builder =
                new ProcessBuilder(
                                bundle.executable().toString(),
                                "--port-file",
                                work.resolve("port").toString(),
                                "--token-file",
                                work.resolve("token").toString())
                        .directory(bundle.directory().toFile())
                        .redirectInput(ProcessBuilder.Redirect.from(new File("/dev/null")))
                        .redirectErrorStream(true);
        builder.environment().put("OMB_JAVA_HOME", System.getProperty("java.home"));
        builder.environment().remove(JvmOptions.ENV);
        builder.environment().put("OMB_LOG_DIR", logDir.toString());
        builder.environment().put("OMB_LOG_FORMAT", "json");
        Process process = builder.start();
        String output;
        try {
            output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            assertThat(process.waitFor(30, TimeUnit.SECONDS)).isTrue();
            assertThat(process.exitValue()).as(output).isZero();
        } finally {
            process.destroyForcibly();
        }
        Path logFile = logDir.resolve("benchmark-driver.log");
        assertThat(logFile).isRegularFile();
        String logContents = Files.readString(logFile);
        assertThat(logContents).contains("\"@timestamp\"");
    }

    @Test
    void passesLibThenExtJarsInSortedOrder() throws Exception {
        Path plugins = dir.resolve("classpath-plugins");
        Path bundleDir = plugins.resolve("order");
        String driverClass = "fixture.order.OrderDriver";
        PluginFixtures.v2JavaBundle(
                bundleDir,
                "order",
                List.of(),
                Map.of(
                        driverClass,
                        driverSource(driverClass, "System.getProperty(\"java.class.path\") + \":\"", "")),
                List.of());
        for (String jar : List.of("lib/b.jar", "lib/a.jar", "lib/a-b.jar", "lib/Z.jar", "ext/a.jar")) {
            PluginFixtures.writeJar(bundleDir.resolve(jar), Map.of());
        }
        Path config =
                Files.writeString(
                        dir.resolve("order.yaml"),
                        "name: order\ndriver: order\ndriverClass: " + driverClass + "\n");
        List<String> expected = new ArrayList<>(List.of("."));
        try (Stream<Path> lib = Files.list(bundleDir.resolve("lib"))) {
            lib.map(jar -> "lib/" + jar.getFileName()).sorted().forEach(expected::add);
        }
        expected.add("ext/a.jar");

        try (ProcessWorker worker =
                new ProcessWorker(() -> PluginRegistry.discover(List.of(plugins)))) {
            worker.initializeDriver(config);

            assertThat(worker.createTopics(new TopicsInfo(1, 1)).getFirst())
                    .startsWith(String.join(":", expected) + ":");
        }
    }

    private static String runDriverProcessMain(Path bundleDir, List<String> command)
            throws IOException, InterruptedException {
        ProcessBuilder builder =
                new ProcessBuilder(command)
                        .directory(bundleDir.toFile())
                        .redirectInput(ProcessBuilder.Redirect.from(new File("/dev/null")))
                        .redirectErrorStream(true);
        builder.environment().put("OMB_JAVA_HOME", System.getProperty("java.home"));
        builder.environment().remove(JvmOptions.ENV);
        builder.environment().remove("OMB_LOG_DIR");
        builder.environment().remove("OMB_LOG_FORMAT");
        Process process = builder.start();
        try {
            String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            assertThat(process.waitFor(30, TimeUnit.SECONDS)).as(output).isTrue();
            assertThat(process.exitValue()).as(output).isZero();
            return output
                    .lines()
                    .filter(line -> line.startsWith("-XX:"))
                    .findFirst()
                    .orElseThrow(
                            () -> new AssertionError("Missing -XX:+PrintCommandLineFlags output in:\n" + output));
        } finally {
            process.destroyForcibly();
        }
    }
}
