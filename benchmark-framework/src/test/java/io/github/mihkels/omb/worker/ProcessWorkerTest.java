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

import static io.github.mihkels.omb.plugin.PluginFixtures.compileJar;
import static io.github.mihkels.omb.plugin.PluginFixtures.descriptor;
import static io.github.mihkels.omb.plugin.PluginFixtures.driverSource;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import io.github.mihkels.omb.plugin.HostRuntime;
import io.github.mihkels.omb.plugin.PluginBundle;
import io.github.mihkels.omb.plugin.PluginException;
import io.github.mihkels.omb.plugin.PluginFixtures;
import io.github.mihkels.omb.plugin.PluginRegistry;
import io.github.mihkels.omb.utils.Failures;
import io.github.mihkels.omb.worker.commands.DriverCapabilities;
import io.github.mihkels.omb.worker.commands.DriverInfo;
import io.github.mihkels.omb.worker.commands.RunContext;
import io.github.mihkels.omb.worker.commands.RunPhase;
import io.github.mihkels.omb.worker.commands.SdkInfo;
import io.github.mihkels.omb.worker.commands.TopicsInfo;
import io.github.mihkels.omb.worker.commands.WorkerHealth;
import io.github.mihkels.omb.worker.commands.WorkerHealth.DriverState;
import io.github.mihkels.omb.worker.jackson.ObjectMappers;
import io.javalin.Javalin;
import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.jupiter.api.parallel.ResourceAccessMode;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.ResourceLockTarget;
import org.junit.jupiter.api.parallel.Resources;

/** Runs drivers in real child JVMs built from plugin bundles with conflicting library versions. */
// Methods mostly wait on child JVMs, so they run concurrently. Each one reads the driver JVM
// options and classpath properties; the few that change them take the lock exclusively.
@Execution(ExecutionMode.CONCURRENT)
@ResourceLock(
        value = Resources.SYSTEM_PROPERTIES,
        mode = ResourceAccessMode.READ,
        target = ResourceLockTarget.CHILDREN)
class ProcessWorkerTest {

    private static final String LIB = "fixture.lib.Lib";

    @TempDir static Path dir;
    private static Path plugins;

    @BeforeAll
    static void buildPlugins() throws IOException {
        plugins = dir.resolve("plugins with spaces");
        Path lib1 = compileJar(dir.resolve("v1/shared-lib.jar"), Map.of(LIB, lib("1")), List.of());
        Path lib2 = compileJar(dir.resolve("v2/shared-lib.jar"), Map.of(LIB, lib("2")), List.of());

        bundle(
                "alpha",
                "fixture.alpha.AlphaDriver",
                "\"alpha-v\" + " + isolation(),
                "if (!registry.getClass().getName().equals("
                        + "\"io.micrometer.prometheusmetrics.PrometheusMeterRegistry\"))"
                        + " throw new java.io.IOException(\"expected Prometheus registry\");"
                        + " registry.counter(\"fixture.driver.initialized\").increment();",
                lib1);
        bundle("beta", "fixture.beta.BetaDriver", "\"beta-v\" + " + isolation(), "", lib2);
        bundle("crash", "fixture.crash.CrashDriver", "\"crash\"", "", lib1);
        bundle(
                "late-crash",
                "fixture.latecrash.LateCrashDriver",
                "\"late-crash\"",
                "Thread.ofPlatform().start(() -> {"
                        + " try { Thread.sleep(1000); } catch (InterruptedException e) { return; }"
                        + " Runtime.getRuntime().halt(43); });",
                lib1);
        bundle(
                "options",
                "fixture.options.OptionsDriver",
                "System.getProperty(\"fixture.option\")",
                "",
                lib1);
        bundle(
                "zone", "fixture.zone.ZoneDriver", "System.getProperty(\"zone.id\", \"unset\")", "", lib1);
        bundle(
                "yamlcopy",
                "fixture.yamlcopy.YamlCopyDriver",
                "\"yamlcopy\"",
                "String body = java.nio.file.Files.readString(config);"
                        + " if (!body.contains(\"customSetting: transferred-over-http\"))"
                        + " throw new java.io.IOException(\"missing yaml body\");"
                        + " if (java.nio.file.Files.exists(config.toAbsolutePath().resolveSibling(\"driver-sibling\")))"
                        + " throw new java.io.IOException(\"unexpected sibling access\");",
                lib1);
        bundle(
                "hung",
                "fixture.hung.HungDriver",
                "\"hung\"",
                "java.nio.file.Files.writeString(java.nio.file.Path.of("
                        + "System.getProperty(\"fixture.marker\") + \".tmp\"),"
                        + " Long.toString(ProcessHandle.current().pid()));"
                        + " java.nio.file.Files.move(java.nio.file.Path.of("
                        + "System.getProperty(\"fixture.marker\") + \".tmp\"),"
                        + " java.nio.file.Path.of(System.getProperty(\"fixture.marker\")),"
                        + " java.nio.file.StandardCopyOption.ATOMIC_MOVE);"
                        + " while (true) { java.util.concurrent.locks.LockSupport.parkNanos(1000000000L); }",
                lib1);
        bundle(
                "hung-close",
                "fixture.hungclose.HungCloseDriver",
                "\"hung-close\"",
                "java.nio.file.Files.writeString(java.nio.file.Path.of("
                        + "System.getProperty(\"fixture.marker\") + \".tmp\"),"
                        + " Long.toString(ProcessHandle.current().pid()));"
                        + " java.nio.file.Files.move(java.nio.file.Path.of("
                        + "System.getProperty(\"fixture.marker\") + \".tmp\"),"
                        + " java.nio.file.Path.of(System.getProperty(\"fixture.marker\")),"
                        + " java.nio.file.StandardCopyOption.ATOMIC_MOVE);",
                "while (true) { java.util.concurrent.locks.LockSupport.parkNanos(1000000000L); }",
                lib1);
        bundle(
                "slow-close",
                "fixture.slowclose.SlowCloseDriver",
                "\"slow-close\"",
                "",
                "while (true) { java.util.concurrent.locks.LockSupport.parkNanos(1000000000L); }",
                lib1);
        bundle(
                "broken",
                "fixture.broken.BrokenDriver",
                "\"broken\"",
                "throw new java.io.IOException(\"broken driver configuration\");",
                lib1);
        bundle(
                "failing-close",
                "fixture.failingclose.FailingCloseDriver",
                "\"failing-close\"",
                "",
                "throw new IllegalStateException(\"fixture close failure\");",
                lib1);
        bundle(
                "broken-close",
                "fixture.brokenclose.BrokenCloseDriver",
                "\"broken-close\"",
                "throw new java.io.IOException(\"fixture initialization failure\");",
                "throw new IllegalStateException(\"fixture initialization cleanup failure\");",
                lib1);
    }

    @Test
    void runsEachDriverInItsOwnProcessWithItsOwnLibraries() throws Exception {
        try (ProcessWorker worker = newWorker()) {
            assertThat(worker.info()).isEmpty();
            // A run id set before a driver process exists is passed to the next one that starts
            worker.setRunContext(new RunContext("run-before-start", "workload-alpha"));
            worker.setPhase(RunPhase.WARMUP);
            worker.initializeDriver(config("fixture.alpha.AlphaDriver"));
            DriverInfo alphaInfo = worker.info().orElseThrow();
            assertThat(alphaInfo.protocolVersion()).isEqualTo(DriverInfo.CURRENT_PROTOCOL_VERSION);
            assertThat(alphaInfo.sdk().language()).isEqualTo("java");
            assertThat(alphaInfo.runtime()).isEqualTo(WorkerHealth.JAVA_RUNTIME);
            assertThat(alphaInfo.capabilities()).isEqualTo(new DriverCapabilities(false, false, true));
            worker.setRunContext(new RunContext("run-beta", "workload-beta"));
            long alphaPid = worker.pid().orElseThrow();
            assertThat(worker.createTopics(new TopicsInfo(1, 1)))
                    .singleElement()
                    .asString()
                    .startsWith("alpha-v1-isolated-");
            assertThat(worker.scrapeMetrics())
                    .contains(
                            "messages_sent_total",
                            "fixture_driver_initialized_total",
                            "e2e_latency_seconds_bucket{")
                    .containsPattern("benchmark_phase\\{[^}]*phase=\"warmup\"[^}]*} 1\\.0")
                    // The run id is a launch tag; a later setRunContext does not retag the running driver
                    .containsPattern(
                            "messages_sent_total\\{[^}]*driver=\"test\"[^}]*run_id=\"run-before-start\""
                                    + "[^}]*workload=\"workload-alpha\"");
            worker.stopAll();
            assertThat(worker.pid()).hasValue(alphaPid);
            assertThat(worker.info()).contains(alphaInfo);

            worker.initializeDriver(config("fixture.beta.BetaDriver"));
            long betaPid = worker.pid().orElseThrow();
            assertThat(betaPid).isNotEqualTo(alphaPid);
            assertThat(isAlive(alphaPid)).isFalse();
            assertThat(worker.createTopics(new TopicsInfo(1, 1)))
                    .singleElement()
                    .asString()
                    .startsWith("beta-v2-isolated-");
            // The next driver process carries the run context set since
            assertThat(worker.scrapeMetrics())
                    .containsPattern(
                            "messages_sent_total\\{[^}]*run_id=\"run-beta\"[^}]*workload=\"workload-beta\"")
                    .doesNotContain("run-before-start");

            worker.close();
            assertThat(worker.pid()).isEmpty();
            assertThat(worker.info()).isEmpty();
            assertThat(isAlive(betaPid)).isFalse();
        }
        assertThatThrownBy(() -> Class.forName(LIB)).isInstanceOf(ClassNotFoundException.class);
    }

    @Test
    void reportsDriverInitializationFailures() {
        try (ProcessWorker worker = newWorker()) {
            assertThatThrownBy(() -> worker.initializeDriver(config("fixture.broken.BrokenDriver")))
                    .hasMessageContaining("fixture.broken.BrokenDriver")
                    .hasMessageContaining("broken driver configuration");
            assertThat(worker.pid()).isEmpty();

            assertThatThrownBy(() -> worker.initializeDriver(config("fixture.missing.MissingDriver")))
                    .hasMessageContaining("fixture.missing.MissingDriver")
                    .hasMessageContaining("fixture.alpha.AlphaDriver");
        }
    }

    @Test
    @ResourceLock(Resources.SYSTEM_PROPERTIES)
    void cleansUpFailedChildJvmStartupAndAllowsRestart() throws Exception {
        String oldOptions = System.getProperty(ProcessWorker.JVM_OPTS_PROPERTY);
        try (ProcessWorker worker = newWorker()) {
            Path alphaConfig = config("fixture.alpha.AlphaDriver");
            System.setProperty(ProcessWorker.JVM_OPTS_PROPERTY, "-XX:+DefinitelyInvalidOption");
            assertThatThrownBy(() -> worker.initializeDriver(alphaConfig))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("Failed to initialize driver")
                    .hasMessageContaining("exited during startup");
            assertThat(worker.pid()).isEmpty();
            assertThat(worker.canReuseAfterFailure()).isTrue();

            System.clearProperty(ProcessWorker.JVM_OPTS_PROPERTY);
            worker.initializeDriver(config("fixture.alpha.AlphaDriver"));
            assertThat(worker.createTopics(new TopicsInfo(1, 1))).hasSize(1);
        } finally {
            if (oldOptions == null) {
                System.clearProperty(ProcessWorker.JVM_OPTS_PROPERTY);
            } else {
                System.setProperty(ProcessWorker.JVM_OPTS_PROPERTY, oldOptions);
            }
        }
    }

    @Test
    void preservesCleanupFailureWhenInitializationFails() {
        try (ProcessWorker worker = newWorker()) {
            assertThatThrownBy(
                            () -> worker.initializeDriver(config("fixture.brokenclose.BrokenCloseDriver")))
                    .hasMessageContaining("fixture initialization failure")
                    .hasStackTraceContaining("fixture initialization cleanup failure");
            assertThat(worker.pid()).isEmpty();
        }
    }

    @Test
    void reportsStopFailureAndCanReplaceTheTerminatedDriverProcess() throws Exception {
        try (ProcessWorker worker = newWorker()) {
            worker.initializeDriver(config("fixture.failingclose.FailingCloseDriver"));
            long failedPid = worker.pid().orElseThrow();
            assertThatThrownBy(worker::stopAll).hasMessageContaining("fixture close failure");
            assertThat(worker.pid()).isEmpty();
            assertThat(isAlive(failedPid)).isFalse();
            worker.initializeDriver(config("fixture.alpha.AlphaDriver"));
            assertThat(worker.createTopics(new TopicsInfo(1, 1))).hasSize(1);
        }
    }

    @Test
    void killedDriverWithHungCloseLeavesTheWorkerReusable() throws Exception {
        try (ProcessWorker worker = newWorker()) {
            worker.initializeDriver(config("fixture.slowclose.SlowCloseDriver"));
            long hungPid = worker.pid().orElseThrow();
            Path alpha = config("fixture.alpha.AlphaDriver");

            // Replacing the driver reports the forced stop, but the killed child frees the worker
            assertThatThrownBy(() -> worker.initializeDriver(alpha))
                    .hasStackTraceContaining("did not stop");
            assertThat(isAlive(hungPid)).isFalse();
            assertThat(worker.health().ready()).isTrue();
            worker.initializeDriver(alpha);
            assertThat(worker.createTopics(new TopicsInfo(1, 1))).hasSize(1);
        }
    }

    @Test
    void directCloseReportsDriverCleanupFailure() throws Exception {
        ProcessWorker worker = newWorker();
        worker.initializeDriver(config("fixture.failingclose.FailingCloseDriver"));
        assertThatThrownBy(worker::close).hasMessageContaining("Failed to close ProcessWorker");
        assertThat(worker.pid()).isEmpty();
        worker.close();
    }

    @Test
    @SuppressWarnings("java:S2925") // waits for a crash in another JVM process
    void stopAllSucceedsAfterACrashNoDriverCallReported() throws Exception {
        try (ProcessWorker worker = newWorker()) {
            worker.initializeDriver(config("fixture.latecrash.LateCrashDriver"));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (worker.health().driver() != DriverState.EXITED && System.nanoTime() < deadline) {
                Thread.sleep(50);
            }
            assertThat(worker.health().exitCode()).isEqualTo(43);

            // Only health() saw the crash; stopAll must not fail on it, or the run stops early
            worker.stopAll();
            assertThat(worker.pid()).isEmpty();
            worker.initializeDriver(config("fixture.alpha.AlphaDriver"));
            assertThat(worker.createTopics(new TopicsInfo(1, 1))).hasSize(1);
        }
    }

    @Test
    void reportsCrashedDriverProcesses() throws Exception {
        try (ProcessWorker worker = newWorker()) {
            worker.initializeDriver(config("fixture.crash.CrashDriver"));
            TopicsInfo topics = new TopicsInfo(1, 1);

            assertThatThrownBy(() -> worker.createTopics(topics))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("exited with code 42");
            assertThatThrownBy(worker::getCountersStats).hasMessageContaining("exited with code 42");
            assertThat(worker.scrapeMetrics()).isEmpty();
            WorkerHealth crashed = worker.health();
            assertThat(crashed.ready()).isTrue();
            assertThat(crashed.driver()).isEqualTo(DriverState.EXITED);
            assertThat(crashed.exitCode()).isEqualTo(42);
            assertThat(crashed.lastError()).contains("exited with code 42");

            worker.initializeDriver(config("fixture.alpha.AlphaDriver"));
            assertThat(worker.health()).isEqualTo(WorkerHealth.RUNNING);
            assertThat(worker.createTopics(new TopicsInfo(1, 1))).hasSize(1);
        }
    }

    @Test
    void reportsHealthBeforeStartAndAfterClose() {
        ProcessWorker worker = newWorker();
        assertThat(worker.health())
                .isEqualTo(new WorkerHealth(true, DriverState.NOT_STARTED, null, null));
        worker.close();
        assertThat(worker.health().ready()).isFalse();
    }

    @Test
    void cleansUpWhenDriverStartupIsInterrupted() throws Exception {
        Path driverConfig = config("fixture.alpha.AlphaDriver");
        try (ProcessWorker worker = newWorker()) {
            try {
                Thread.currentThread().interrupt();
                assertThatThrownBy(() -> worker.initializeDriver(driverConfig))
                        .isInstanceOf(InterruptedException.class);
                assertThat(worker.pid()).isEmpty();
            } finally {
                Thread.interrupted();
            }
        }
    }

    @Test
    void cannotReinitializeClosedWorker() throws IOException {
        Path alphaConfig = config("fixture.alpha.AlphaDriver");
        ProcessWorker worker = newWorker();
        worker.close();
        assertThatThrownBy(() -> worker.initializeDriver(alphaConfig))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("closed ProcessWorker");
    }

    @Test
    void rejectsDriverConfigurationsWithoutADriverOrDriverClass() throws Exception {
        Path missing = Files.writeString(Files.createTempFile(dir, "missing", ".yaml"), "name: test\n");
        Path blankDriver =
                Files.writeString(Files.createTempFile(dir, "blank-driver", ".yaml"), "driver: ' '\n");
        Path blankClass =
                Files.writeString(Files.createTempFile(dir, "blank-class", ".yaml"), "driverClass: ' '\n");
        ProcessWorker worker = newWorker();
        try {
            assertThatThrownBy(() -> worker.initializeDriver(missing))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("must specify a driver");
            assertThatThrownBy(() -> worker.initializeDriver(blankDriver))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("non-blank driver");
            assertThatThrownBy(() -> worker.initializeDriver(blankClass))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("non-blank driverClass");
            assertThat(worker.canReuseAfterFailure()).isTrue();
        } finally {
            worker.close();
        }
        assertThat(worker.canReuseAfterFailure()).isFalse();
    }

    @Test
    void launchesV2BundleByDriverIdAndDriverLocationOverride() throws Exception {
        Path v2Plugins = Files.createTempDirectory(dir, "v2-plugins");
        Path v2Bundle = v2Plugins.resolve("v2-alpha");
        String testClasspath =
                System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        String absoluteClasspath =
                Arrays.stream(testClasspath.split(Pattern.quote(File.pathSeparator)))
                        .map(entry -> Path.of(entry).toAbsolutePath().normalize().toString())
                        .collect(Collectors.joining(File.pathSeparator));
        String script =
                """
                #!/bin/sh
                set -eu
                exec "$OMB_JAVA_HOME/bin/java" -Xmx128m -cp '%s' '%s' "$@"
                """
                        .formatted(absoluteClasspath, DriverProcessTest.CommandServerMain.class.getName());
        PluginFixtures.executableScript(v2Bundle.resolve("bin/run"), script);
        PluginFixtures.v2Descriptor(v2Bundle, "v2-alpha", List.of("bin/run"), "");

        Path v2DriverYaml = Files.createTempFile(dir, "v2-driver", ".yaml");
        Files.writeString(v2DriverYaml, "name: v2-alpha\ndriver: v2-alpha\n");

        try (ProcessWorker worker =
                new ProcessWorker(
                        () -> PluginRegistry.discover(List.of(v2Plugins)),
                        () -> {
                            throw new AssertionError("v2 launch must not compose HostRuntime");
                        })) {
            worker.initializeDriver(v2DriverYaml);
            DriverInfo info = worker.info().orElseThrow();
            assertThat(info.sdk().language()).isEqualTo("shell-fixture");
            assertThat(info.client()).isEqualTo("fixture-client 1.0");
            assertThat(info.capabilities()).isEqualTo(new DriverCapabilities(true, false, true));
            worker.stopAll();
        }

        // --driver-location accepts matching driver id, or driverClass-only config without driver id,
        // and rejects mismatched id
        Path overrideBundle = Files.createTempDirectory(dir, "v2-override");
        PluginFixtures.executableScript(overrideBundle.resolve("bin/run"), script);
        PluginFixtures.v2Descriptor(overrideBundle, "v2-override", List.of("bin/run"), "");

        Path matchingOverrideYaml = Files.createTempFile(dir, "v2-override-match", ".yaml");
        Files.writeString(matchingOverrideYaml, "name: override\ndriver: v2-override\n");
        Path classOnlyYaml = Files.createTempFile(dir, "v1-style", ".yaml");
        Files.writeString(classOnlyYaml, "name: legacy\ndriverClass: fixture.LegacyDriver\n");

        try (ProcessWorker overrideWorker =
                new ProcessWorker(
                        overrideBundle,
                        () -> PluginRegistry.discover(List.of(v2Plugins)),
                        () -> {
                            throw new AssertionError("v2 override launch must not compose HostRuntime");
                        })) {
            overrideWorker.initializeDriver(matchingOverrideYaml);
            assertThat(overrideWorker.info()).isPresent();
            overrideWorker.initializeDriver(classOnlyYaml);
            assertThat(overrideWorker.info()).isPresent();
            assertThatThrownBy(() -> overrideWorker.initializeDriver(v2DriverYaml))
                    .isInstanceOf(PluginException.class)
                    .hasMessageContaining("has id 'v2-override'")
                    .hasMessageContaining("expected 'v2-alpha'");
        }
    }

    @Test
    void reportsMissingDriverLocationOverride() {
        try (ProcessWorker worker =
                new ProcessWorker(
                        dir.resolve("no-such-driver"),
                        () -> PluginRegistry.discover(List.of(plugins)),
                        HostRuntime::current)) {
            assertThatThrownBy(() -> worker.initializeDriver(config("fixture.alpha.AlphaDriver")))
                    .hasMessageContaining("does not exist");
        }
    }

    @Test
    void operationsWithoutADriverProcessAreRejectedOrNoOps() {
        try (ProcessWorker worker = newWorker()) {
            assertThat(worker.scrapeMetrics()).isEmpty();
            assertThat(worker.info()).isEmpty();
            worker.stopAll();
            assertThatThrownBy(worker::getPeriodStats)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("No driver process is running");
        }
    }

    @Test
    void rejectsMissingOrUnsupportedProtocolVersionBeforeInitializingDriverAndUpdatesPostInitInfo()
            throws Exception {
        AtomicInteger protocolVersion = new AtomicInteger(DriverInfo.CURRENT_PROTOCOL_VERSION);
        AtomicBoolean serveInfo = new AtomicBoolean(false);
        AtomicBoolean initialized = new AtomicBoolean(false);
        AtomicBoolean stopped = new AtomicBoolean(false);
        DriverInfo preInit =
                new DriverInfo(DriverInfo.CURRENT_PROTOCOL_VERSION, new SdkInfo("rust", "0.1.0"), "rust");
        DriverInfo postInit =
                new DriverInfo(
                        DriverInfo.CURRENT_PROTOCOL_VERSION,
                        new SdkInfo("rust", "0.1.0"),
                        "rust",
                        "librdkafka 2.16.0",
                        new DriverCapabilities(true, false, true));

        Javalin fakeChild =
                Javalin.create(config -> {
                    config.startup.showJavalinBanner = false;
                    config.routes.get(
                            WorkerHandler.INFO,
                            ctx -> {
                                if (!serveInfo.get()) {
                                    ctx.status(404);
                                    return;
                                }
                                int ver = protocolVersion.get();
                                DriverInfo body =
                                        initialized.get()
                                                ? postInit
                                                : new DriverInfo(ver, preInit.sdk(), preInit.runtime());
                                ctx.contentType("application/json")
                                        .result(ObjectMappers.DEFAULT.writer().writeValueAsString(body));
                            });
                    config.routes.post(WorkerHandler.INITIALIZE_DRIVER, ctx -> initialized.set(true));
                    config.routes.post(WorkerHandler.STOP_ALL, ctx -> stopped.set(true));
                });
        fakeChild.start("127.0.0.1", 0);
        String host = "http://127.0.0.1:" + fakeChild.port();

        List<StubDriverProcess> created = new ArrayList<>();
        try (ProcessWorker worker =
                new ProcessWorker(
                        null,
                        () -> PluginRegistry.discover(List.of(plugins)),
                        HostRuntime::current,
                        desc -> {
                            StubDriverProcess p = new StubDriverProcess(desc, host);
                            created.add(p);
                            return p;
                        })) {
            Path alphaConfig = config("fixture.alpha.AlphaDriver");

            // Case 1: missing /info (404)
            assertThatThrownBy(() -> worker.initializeDriver(alphaConfig))
                    .isInstanceOf(IllegalStateException.class)
                    .hasCauseInstanceOf(WorkerRejectedException.class)
                    .hasMessageContaining("did not serve GET /info");
            assertThat(initialized).isFalse();
            assertThat(stopped).isFalse();
            assertThat(created.getLast().isStopped()).isTrue();
            assertThat(worker.info()).isEmpty();

            // Case 2: unsupported protocolVersion
            serveInfo.set(true);
            protocolVersion.set(DriverInfo.CURRENT_PROTOCOL_VERSION + 1);
            assertThatThrownBy(() -> worker.initializeDriver(alphaConfig))
                    .isInstanceOf(IllegalStateException.class)
                    .hasCauseInstanceOf(WorkerRejectedException.class)
                    .hasMessageContaining("unsupported protocolVersion");
            assertThat(initialized).isFalse();
            assertThat(stopped).isFalse();
            assertThat(created.getLast().isStopped()).isTrue();
            assertThat(worker.info()).isEmpty();

            // Case 3: post-init /info omitting capabilities is rejected and cleans up child
            AtomicReference<DriverInfo> postInitResponse = new AtomicReference<>(preInit);
            AtomicBoolean missingCapsStopped = new AtomicBoolean();
            Javalin missingCapsChild =
                    Javalin.create(config -> {
                        config.startup.showJavalinBanner = false;
                        config.routes.get(
                                WorkerHandler.INFO,
                                ctx ->
                                        ctx.contentType("application/json")
                                                .result(
                                                        ObjectMappers.DEFAULT
                                                                .writer()
                                                                .writeValueAsString(postInitResponse.get())));
                        config.routes.post(
                                WorkerHandler.INITIALIZE_DRIVER, ctx -> postInitResponse.set(preInit));
                        config.routes.post(WorkerHandler.STOP_ALL, ctx -> missingCapsStopped.set(true));
                    });
            missingCapsChild.start("127.0.0.1", 0);
            String missingCapsHost = "http://127.0.0.1:" + missingCapsChild.port();
            try (ProcessWorker missingCapsWorker =
                    new ProcessWorker(
                            null,
                            () -> PluginRegistry.discover(List.of(plugins)),
                            HostRuntime::current,
                            desc -> new StubDriverProcess(desc, missingCapsHost))) {
                assertThatThrownBy(() -> missingCapsWorker.initializeDriver(alphaConfig))
                        .isInstanceOf(IllegalStateException.class)
                        .hasCauseInstanceOf(WorkerRejectedException.class)
                        .hasMessageContaining("omitted capabilities in GET /info after initialization");
                assertThat(missingCapsStopped).as("post-init rejection stops the child driver").isTrue();
                assertThat(missingCapsWorker.info()).isEmpty();
            } finally {
                missingCapsChild.stop();
            }

            // Case 4: supported protocolVersion -> initialize -> post-init /info retained across stopAll
            protocolVersion.set(DriverInfo.CURRENT_PROTOCOL_VERSION);
            worker.initializeDriver(alphaConfig);
            assertThat(initialized).isTrue();
            assertThat(worker.info()).contains(postInit);
            worker.stopAll();
            assertThat(stopped).isTrue();
            assertThat(worker.info()).contains(postInit);
        } finally {
            fakeChild.stop();
        }
    }

    private static final class StubDriverProcess extends DriverProcess {
        private final String host;
        private volatile HttpWorkerClient client;
        private volatile boolean stopped;

        StubDriverProcess(String description, String host) {
            super(description);
            this.host = host;
        }

        @Override
        void start(
                PluginBundle bundle,
                Map<String, String> metricTags,
                java.util.function.BooleanSupplier closed) {
            client = new HttpWorkerClient(host);
        }

        @Override
        void start(
                List<Path> classpath,
                Map<String, String> metricTags,
                java.util.function.BooleanSupplier closed) {
            client = new HttpWorkerClient(host);
        }

        @Override
        Optional<HttpWorkerClient> client() {
            return Optional.ofNullable(client);
        }

        @Override
        void stop(Failures failures) {
            HttpWorkerClient c = client;
            if (c != null) {
                client = null;
                failures.close(c);
            }
            stopped = true;
        }

        @Override
        boolean isStopped() {
            return stopped;
        }

        // The parent reads its own process and client fields, which this stub never sets
        @Override
        boolean isRunning() {
            return client != null && !stopped;
        }
    }

    @Test
    void isReusableAfterCleanStopAllAndNotWhileRunning() throws Exception {
        ProcessWorker worker = newWorker();
        try {
            assertThat(worker.canReuseAfterFailure()).isTrue();
            worker.initializeDriver(config("fixture.alpha.AlphaDriver"));
            assertThat(worker.canReuseAfterFailure()).isFalse();

            worker.stopAll();
            assertThat(worker.pid()).isPresent();
            assertThat(worker.canReuseAfterFailure()).isTrue();

            worker.initializeDriver(config("fixture.alpha.AlphaDriver"));
            assertThat(worker.canReuseAfterFailure()).isFalse();
            assertThat(worker.createTopics(new TopicsInfo(1, 1))).hasSize(1);
        } finally {
            worker.close();
        }
        assertThat(worker.canReuseAfterFailure()).isFalse();
    }

    @Test
    void doesNotLeakRunPhaseAcrossRuns() throws Exception {
        try (ProcessWorker worker = newWorker()) {
            worker.setRunContext(new RunContext("run-1", "workload-a"));
            worker.initializeDriver(config("fixture.alpha.AlphaDriver"));
            worker.setPhase(RunPhase.MEASURE);
            assertThat(phaseMetricLine(worker.scrapeMetrics(), "measure")).endsWith(" 1.0");

            worker.stopAll();
            worker.setRunContext(new RunContext("run-2", "workload-b"));
            worker.initializeDriver(config("fixture.alpha.AlphaDriver"));
            assertThat(phaseMetricLine(worker.scrapeMetrics(), "measure")).endsWith(" 0.0");

            // A phase set after setRunContext and before initializeDriver applies to the next child,
            // and the subsequent setRunContext clears it again.
            worker.stopAll();
            worker.setRunContext(new RunContext("run-3", "workload-c"));
            worker.setPhase(RunPhase.WARMUP);
            worker.initializeDriver(config("fixture.alpha.AlphaDriver"));
            assertThat(phaseMetricLine(worker.scrapeMetrics(), "warmup")).endsWith(" 1.0");

            worker.stopAll();
            worker.setRunContext(new RunContext("run-4", "workload-d"));
            worker.initializeDriver(config("fixture.alpha.AlphaDriver"));
            assertThat(phaseMetricLine(worker.scrapeMetrics(), "warmup")).endsWith(" 0.0");

            // Even if a prior driver was replaced without stopAll() or setRunContext(), its phase
            // does not carry over to the next driver process.
            worker.setPhase(RunPhase.MEASURE);
            assertThat(phaseMetricLine(worker.scrapeMetrics(), "measure")).endsWith(" 1.0");
            worker.initializeDriver(config("fixture.alpha.AlphaDriver"));
            assertThat(phaseMetricLine(worker.scrapeMetrics(), "measure")).endsWith(" 0.0");
        }
    }

    private static String phaseMetricLine(String metrics, String phase) {
        return metrics
                .lines()
                .filter(line ->
                        !line.startsWith("#")
                                && line.contains("benchmark_phase{")
                                && line.contains("phase=\"" + phase + "\""))
                .findFirst()
                .orElseThrow(() -> new AssertionError("Missing benchmark_phase gauge for " + phase));
    }

    @Test
    @ResourceLock(Resources.SYSTEM_PROPERTIES)
    void passesQuotedJvmOptionsToDriverProcess() throws Exception {
        String oldOptions = System.getProperty(ProcessWorker.JVM_OPTS_PROPERTY);
        try {
            System.setProperty(
                    ProcessWorker.JVM_OPTS_PROPERTY, "-Xmx256m -Dfixture.option=\"hello world\"");
            try (ProcessWorker worker = newWorker()) {
                worker.initializeDriver(config("fixture.options.OptionsDriver"));
                assertThat(worker.createTopics(new TopicsInfo(1, 1)))
                        .singleElement()
                        .asString()
                        .startsWith("hello world-");
            }
        } finally {
            if (oldOptions == null) {
                System.clearProperty(ProcessWorker.JVM_OPTS_PROPERTY);
            } else {
                System.setProperty(ProcessWorker.JVM_OPTS_PROPERTY, oldOptions);
            }
        }
    }

    @Test
    @ResourceLock(Resources.SYSTEM_PROPERTIES)
    @SuppressWarnings("java:S2925") // polls for a marker file written by the driver JVM process
    void scrapesMetricsWhileDriverInitializationHangs() throws Exception {
        Path marker = dir.resolve("hung-scrape.pid");
        String oldOptions = System.getProperty(ProcessWorker.JVM_OPTS_PROPERTY);
        try {
            System.setProperty(
                    ProcessWorker.JVM_OPTS_PROPERTY, "-Xmx256m -Dfixture.marker=\"" + marker + "\"");
            ProcessWorker worker = newWorker();
            Thread initializer =
                    Thread.ofPlatform()
                            .start(() -> {
                                try {
                                    worker.initializeDriver(config("fixture.hung.HungDriver"));
                                } catch (Exception expected) {
                                    // close() aborts the hanging initialization
                                }
                            });
            try {
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                while (!Files.exists(marker) && initializer.isAlive() && System.nanoTime() < deadline) {
                    Thread.sleep(25);
                }
                assertThat(marker).exists();
                assertThat(worker.health().driver()).isEqualTo(DriverState.INITIALIZING);

                // initializeDriver holds the worker monitor; the scrape must not wait for it
                assertTimeoutPreemptively(Duration.ofSeconds(10), worker::scrapeMetrics);
            } finally {
                worker.close();
                initializer.join(TimeUnit.SECONDS.toMillis(30));
            }
        } finally {
            if (oldOptions == null) {
                System.clearProperty(ProcessWorker.JVM_OPTS_PROPERTY);
            } else {
                System.setProperty(ProcessWorker.JVM_OPTS_PROPERTY, oldOptions);
            }
        }
    }

    @Test
    @ResourceLock(Resources.SYSTEM_PROPERTIES)
    void forwardsZoneIdAndAllowsDriverJvmOptionsToOverrideIt() throws Exception {
        String oldZone = System.getProperty("zone.id");
        String oldOptions = System.getProperty(ProcessWorker.JVM_OPTS_PROPERTY);
        try {
            System.setProperty("zone.id", "supervisor-zone");
            System.clearProperty(ProcessWorker.JVM_OPTS_PROPERTY);
            try (ProcessWorker worker = newWorker()) {
                worker.initializeDriver(config("fixture.zone.ZoneDriver"));
                assertThat(worker.createTopics(new TopicsInfo(1, 1)))
                        .singleElement()
                        .asString()
                        .startsWith("supervisor-zone-");

                System.setProperty(ProcessWorker.JVM_OPTS_PROPERTY, "-Xmx256m -Dzone.id=driver-zone");
                worker.initializeDriver(config("fixture.zone.ZoneDriver"));
                assertThat(worker.createTopics(new TopicsInfo(1, 1)))
                        .singleElement()
                        .asString()
                        .startsWith("driver-zone-");
            }
        } finally {
            if (oldZone == null) {
                System.clearProperty("zone.id");
            } else {
                System.setProperty("zone.id", oldZone);
            }
            if (oldOptions == null) {
                System.clearProperty(ProcessWorker.JVM_OPTS_PROPERTY);
            } else {
                System.setProperty(ProcessWorker.JVM_OPTS_PROPERTY, oldOptions);
            }
        }
    }

    @Test
    void sendsDriverConfigurationYamlOverHttp() throws Exception {
        Files.writeString(dir.resolve("driver-sibling"), "fixture");
        Path file = Files.createTempFile(dir, "driver-yamlcopy", ".yaml");
        Files.writeString(
                file,
                "name: test\ndriverClass: fixture.yamlcopy.YamlCopyDriver\ncustomSetting: transferred-over-http\n");
        try (ProcessWorker worker = newWorker()) {
            worker.initializeDriver(file);
            assertThat(worker.createTopics(new TopicsInfo(1, 1))).hasSize(1);
        }
    }

    @Test
    void remoteSupervisorPropagatesResultsAndReportsDriverCrashes() throws Exception {
        ProcessWorker worker = newWorker();
        WorkerHandler handler = new WorkerHandler(worker);
        Javalin app =
                Javalin.create(config -> {
                    config.startup.showJavalinBanner = false;
                    handler.configure(config);
                    config.routes.get("/metrics", ctx -> ctx.result(worker.scrapeMetrics()));
                });
        try (worker;
                handler) {
            app.start("127.0.0.1", 0);
            String host = "http://127.0.0.1:" + app.port();
            try (HttpWorkerClient remote = new HttpWorkerClient(host);
                    HttpClient metrics = HttpClient.newHttpClient()) {
                remote.initializeDriver(config("fixture.alpha.AlphaDriver"));
                assertThat(remote.createTopics(new TopicsInfo(1, 1)))
                        .singleElement()
                        .asString()
                        .startsWith("alpha-v1-isolated-");
                HttpRequest metricsRequest = HttpRequest.newBuilder(URI.create(host + "/metrics")).build();
                HttpResponse<String> healthy =
                        metrics.send(metricsRequest, HttpResponse.BodyHandlers.ofString());
                assertThat(healthy.statusCode()).isEqualTo(200);
                assertThat(healthy.body()).contains("messages_sent_total");

                remote.initializeDriver(config("fixture.crash.CrashDriver"));
                assertThatThrownBy(() -> remote.createTopics(new TopicsInfo(1, 1)))
                        .hasMessageContaining("exited with code 42");
                HttpResponse<String> crashed =
                        metrics.send(metricsRequest, HttpResponse.BodyHandlers.ofString());
                assertThat(crashed.statusCode()).isEqualTo(200);
                assertThat(crashed.body()).isEmpty();
            }
        } finally {
            app.stop();
        }
    }

    @Test
    void terminatesSupervisorAndDriverWhenInitializationHangs() throws Exception {
        verifySupervisorExit(ExitMode.TERMINATE, "fixture.hung.HungDriver");
    }

    @Test
    void terminatesDriverWhenSupervisorIsKilledDuringInitialization() throws Exception {
        verifySupervisorExit(ExitMode.KILL, "fixture.hung.HungDriver");
    }

    @Test
    void terminatesDriverWhenSupervisorIsKilledAndDriverCloseHangs() throws Exception {
        verifySupervisorExit(ExitMode.KILL, "fixture.hungclose.HungCloseDriver");
    }

    @Test
    void closesWorkerWhenDriverInitializationHangs() throws Exception {
        verifySupervisorExit(ExitMode.CLOSE, "fixture.hung.HungDriver");
    }

    private enum ExitMode {
        TERMINATE,
        KILL,
        CLOSE
    }

    @SuppressWarnings("java:S2925") // polls for a marker file written by another JVM process
    private static void verifySupervisorExit(ExitMode mode, String driverClass) throws Exception {
        String suffix = driverClass + "-" + mode;
        Path marker = dir.resolve("hung-" + suffix + ".pid");
        Path output = dir.resolve("hung-" + suffix + ".log");
        Path driverConfig = config(driverClass);
        List<String> command =
                new ArrayList<>(
                        List.of(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "-cp",
                                System.getProperty("java.class.path"),
                                BlockingSupervisor.class.getName(),
                                plugins.toString(),
                                driverConfig.toString()));
        if (mode == ExitMode.CLOSE) {
            command.add(marker.toString());
        }
        ProcessBuilder builder =
                new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(output.toFile());
        builder
                .environment()
                .put("OMB_DRIVER_JVM_OPTS", "-Xmx256m -Dfixture.marker=\"" + marker + "\"");
        Process supervisor = builder.start();
        long driverPid = -1;
        try {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (!Files.exists(marker) && supervisor.isAlive() && System.nanoTime() < deadline) {
                Thread.sleep(50);
            }
            assertThat(Files.exists(marker))
                    .as("Supervisor output: %s", Files.readString(output))
                    .isTrue();
            driverPid = Long.parseLong(Files.readString(marker));
            if (mode == ExitMode.KILL) {
                supervisor.destroyForcibly();
            } else if (mode == ExitMode.TERMINATE) {
                supervisor.destroy();
            }
            assertThat(supervisor.waitFor(20, TimeUnit.SECONDS))
                    .as("Supervisor output: %s", Files.readString(output))
                    .isTrue();
            if (mode == ExitMode.CLOSE) {
                assertThat(supervisor.exitValue())
                        .as("Supervisor output: %s", Files.readString(output))
                        .isZero();
            }
            assertThat(isAlive(driverPid)).as("Driver process must not outlive its supervisor").isFalse();
        } finally {
            supervisor.destroyForcibly();
            if (driverPid != -1) {
                ProcessHandle.of(driverPid)
                        .filter(ProcessHandle::isAlive)
                        .ifPresent(ProcessHandle::destroyForcibly);
            }
            supervisor.waitFor(5, TimeUnit.SECONDS);
        }
    }

    public static final class BlockingSupervisor {
        @SuppressWarnings("java:S2925") // polls for a marker file written by the driver JVM process
        public static void main(String[] args) throws Exception {
            Path location = Path.of(args[0]);
            try (ProcessWorker worker =
                    new ProcessWorker(
                            () -> PluginRegistry.discover(List.of(location)), HostRuntime::current)) {
                if (args.length == 2) {
                    worker.initializeDriver(Path.of(args[1]));
                    new CountDownLatch(1).await();
                } else {
                    AtomicReference<Exception> failure = new AtomicReference<>();
                    Thread initializer =
                            Thread.ofPlatform()
                                    .start(() -> {
                                        try {
                                            worker.initializeDriver(Path.of(args[1]));
                                        } catch (Exception e) {
                                            failure.set(e);
                                        }
                                    });
                    Path marker = Path.of(args[2]);
                    while (!Files.exists(marker) && initializer.isAlive()) {
                        Thread.sleep(25);
                    }
                    worker.close();
                    initializer.join();
                    if (failure.get() == null) {
                        throw new IllegalStateException("Hanging initialization unexpectedly succeeded");
                    }
                }
            }
        }
    }

    private static ProcessWorker newWorker() {
        return new ProcessWorker(() -> PluginRegistry.discover(List.of(plugins)), HostRuntime::current);
    }

    private static Path config(String driverClass) throws IOException {
        Path file = Files.createTempFile(dir, "driver", ".yaml");
        Files.writeString(file, "name: test\ndriverClass: " + driverClass + "\n");
        return file;
    }

    private static boolean isAlive(long pid) {
        Optional<ProcessHandle> handle = ProcessHandle.of(pid);
        if (handle.isEmpty()) {
            return false;
        }
        handle
                .get()
                .onExit()
                .completeOnTimeout(null, Duration.ofSeconds(15).toMillis(), TimeUnit.MILLISECONDS)
                .join();
        return handle.get().isAlive();
    }

    private static void bundle(
            String id, String driverClass, String prefix, String initializeBody, Path library)
            throws IOException {
        bundle(id, driverClass, prefix, initializeBody, "", library);
    }

    private static void bundle(
            String id,
            String driverClass,
            String prefix,
            String initializeBody,
            String closeBody,
            Path library)
            throws IOException {
        Path bundle = descriptor(plugins.resolve(id), id, List.of(driverClass), "");
        compileJar(
                bundle.resolve("driver " + id + ".jar"),
                Map.of(driverClass, driverSource(driverClass, prefix, initializeBody, closeBody)),
                List.of(library));
        Files.createDirectories(bundle.resolve("lib"));
        Files.copy(library, bundle.resolve("lib").resolve(library.getFileName()));
    }

    private static String lib(String version) {
        return "package fixture.lib;\npublic class Lib {\n"
                + "  public static String version() { return \""
                + version
                + "\"; }\n}\n";
    }

    // Expression telling whether classes of the other test plugins are visible to a driver
    private static String isolation() {
        return "fixture.lib.Lib.version() + (Thread.currentThread().getContextClassLoader()"
                + ".getResource(\"fixture/alpha/AlphaDriver.class\") != null"
                + " && Thread.currentThread().getContextClassLoader()"
                + ".getResource(\"fixture/beta/BetaDriver.class\") != null ? \"-leaked\" : \"-isolated\")";
    }
}
