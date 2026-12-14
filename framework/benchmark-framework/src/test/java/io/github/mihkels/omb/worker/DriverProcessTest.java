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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.github.mihkels.omb.plugin.PluginBundle;
import io.github.mihkels.omb.plugin.PluginDescriptor;
import io.github.mihkels.omb.plugin.PluginException;
import io.github.mihkels.omb.plugin.PluginFixtures;
import io.github.mihkels.omb.utils.Failures;
import io.github.mihkels.omb.worker.commands.DriverCapabilities;
import io.github.mihkels.omb.worker.commands.DriverInfo;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class DriverProcessTest {

    @TempDir Path dir;

    @Test
    void driverLogFollowsTheSupervisorLogDirectory() {
        assertThat(DriverProcess.driverLogName(null)).isEqualTo("benchmark-driver");
        assertThat(DriverProcess.driverLogName("benchmark-worker")).isEqualTo("benchmark-driver");
        assertThat(DriverProcess.driverLogName("/tmp/benchmark-worker"))
                .isEqualTo(Path.of("/tmp", "benchmark-driver").toString());
    }

    @Test
    void reportsACrashAfterAConcurrentStopHasFinished() throws Exception {
        Process exited =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-version")
                        .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                        .redirectError(ProcessBuilder.Redirect.DISCARD)
                        .start();
        assertThat(exited.waitFor(30, TimeUnit.SECONDS)).isTrue();
        DriverProcess driverProcess = new DriverProcess("fixture driver", exited);

        // The interleaving of a call that fails while terminate() stops the same process
        Failures stopFailures = new Failures();
        driverProcess.stop(stopFailures);
        assertThat(driverProcess.isStopped()).isTrue();
        assertThat(driverProcess.pid()).isEmpty();

        IllegalStateException callFailure = new IllegalStateException("connection refused");
        assertThat(driverProcess.awaitExit(Duration.ofMillis(10))).isTrue();
        assertThat(driverProcess.crashed(callFailure))
                .hasMessage("Driver process for fixture driver exited with code 0")
                .hasCause(callFailure);
        assertThat(driverProcess.describeFailure(callFailure))
                .isEqualTo("connection refused (driver process exited with code 0)");
        assertThat(stopFailures.hasFailure()).isFalse();
    }

    @Test
    void escalatesShutdownAfterTimeoutAndReportsTheForcedExit() {
        TimedOutProcess process = new TimedOutProcess();
        DriverProcess driverProcess = new DriverProcess("fixture driver", process);
        Failures failures = new Failures();

        driverProcess.stop(failures);

        assertThat(process.destroyCalls).isEqualTo(1);
        assertThat(process.forceCalls).isEqualTo(1);
        assertThat(process.waitCalls.get()).isEqualTo(3);
        assertThat(driverProcess.isStopped()).isTrue();
        assertThat(failures.failure())
                .hasMessageContaining("did not stop")
                .hasStackTraceContaining("exited with code 137");
    }

    @Test
    void awaitExitRestoresTheInterruptAndReportsWhetherTheProcessIsAlive() {
        InterruptedProcess process = new InterruptedProcess();
        DriverProcess driverProcess = new DriverProcess("fixture driver", process);

        assertThat(driverProcess.awaitExit(Duration.ofSeconds(5))).isFalse();
        assertThat(Thread.interrupted()).isTrue();
    }

    @Test
    void stopOnShutdownKillsTheProcessWhenInterrupted() {
        TimedOutProcess process = new InterruptedProcess();
        DriverProcess driverProcess = new DriverProcess("fixture driver", process);

        driverProcess.stopOnShutdown();

        assertThat(Thread.interrupted()).isTrue();
        assertThat(process.forceCalls).isEqualTo(1);
        assertThat(process.isAlive()).isFalse();
    }

    @Test
    @ResourceLock(Resources.SYSTEM_PROPERTIES)
    void configureCommandEnvironmentForwardsPropertiesAndStripsSecrets() {
        String oldLogName = System.getProperty("omb.log.name");
        String oldLogFormat = System.getProperty("omb.log.format");
        String oldJvmOpts = System.getProperty(JvmOptions.PROPERTY);
        try {
            System.setProperty("omb.log.name", "/var/log/omb/benchmark-worker");
            System.setProperty("omb.log.format", "json");
            System.setProperty(JvmOptions.PROPERTY, "-Xmx512m");

            Map<String, String> env = new HashMap<>();
            env.put("CLASSPATH", "/bad/cp");
            env.put(BearerTokenAuth.TOKEN_ENV, "secret-worker-token");
            env.put(JvmOptions.ENV, "-Xmx1g");

            DriverProcess.configureCommandEnvironment(env);

            assertThat(env)
                    .doesNotContainKeys("CLASSPATH", BearerTokenAuth.TOKEN_ENV)
                    .containsEntry("OMB_JAVA_HOME", System.getProperty("java.home"))
                    .containsEntry("OMB_LOG_DIR", Path.of("/var/log/omb").toString())
                    .containsEntry("OMB_LOG_FORMAT", "json")
                    .containsEntry(JvmOptions.ENV, "-Xmx512m");

            // Existing non-blank OMB_JAVA_HOME and OMB_LOG_DIR are preserved; env JVM opts preserved
            // when system property is unset
            System.clearProperty(JvmOptions.PROPERTY);
            Map<String, String> preserved = new HashMap<>();
            preserved.put("OMB_JAVA_HOME", "/custom/jdk");
            preserved.put("OMB_LOG_DIR", "/custom/logs");
            preserved.put(JvmOptions.ENV, "-Xmx2g");
            DriverProcess.configureCommandEnvironment(preserved);
            assertThat(preserved)
                    .containsEntry("OMB_JAVA_HOME", "/custom/jdk")
                    .containsEntry("OMB_LOG_DIR", "/custom/logs")
                    .containsEntry(JvmOptions.ENV, "-Xmx2g");
        } finally {
            restoreProperty("omb.log.name", oldLogName);
            restoreProperty("omb.log.format", oldLogFormat);
            restoreProperty(JvmOptions.PROPERTY, oldJvmOpts);
        }
    }

    @Test
    @ResourceLock(Resources.SYSTEM_PROPERTIES)
    void commandLogDirectoryIsAbsoluteBecauseTheCommandRunsInTheBundleDirectory() {
        String oldLogName = System.getProperty("omb.log.name");
        try {
            assertThat(commandLogDir("logs", null)).isEqualTo(Path.of("logs").toAbsolutePath());
            assertThat(commandLogDir(null, "logs/benchmark-worker"))
                    .isEqualTo(Path.of("logs").toAbsolutePath());
            assertThat(commandLogDir(null, "benchmark-worker")).isEqualTo(Path.of("").toAbsolutePath());
            assertThat(commandLogDir(" ", null)).isEqualTo(Path.of("").toAbsolutePath());
        } finally {
            restoreProperty("omb.log.name", oldLogName);
        }
    }

    private static Path commandLogDir(String envLogDir, String logName) {
        restoreProperty("omb.log.name", logName);
        Map<String, String> env = new HashMap<>();
        if (envLogDir != null) {
            env.put("OMB_LOG_DIR", envLogDir);
        }
        DriverProcess.configureCommandEnvironment(env);
        return Path.of(env.get("OMB_LOG_DIR"));
    }

    @Test
    void shutdownKillsADriverStartedWithoutExec() throws Exception {
        Path childPid = dir.resolve("child.pid");
        // The child ignores the closed input, like a hung driver
        Process wrapper =
                new ProcessBuilder(
                                "/bin/sh",
                                "-c",
                                "sleep 120 </dev/null & echo $! > \"$0.tmp\"; mv \"$0.tmp\" \"$0\"; wait",
                                childPid.toString())
                        .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                        .redirectError(ProcessBuilder.Redirect.DISCARD)
                        .start();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!Files.exists(childPid) && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        ProcessHandle child =
                ProcessHandle.of(Long.parseLong(Files.readString(childPid).trim())).orElseThrow();
        assertThat(child.isAlive()).isTrue();

        new DriverProcess("wrapped driver", wrapper).stopOnShutdown();

        assertThat(wrapper.isAlive()).isFalse();
        assertThat(child.isAlive()).isFalse();
    }

    @Test
    void stopKillsADriverStartedWithoutExec() throws Exception {
        Process leaf =
                new ProcessBuilder("sleep", "120").redirectErrorStream(true).start();
        TimedOutProcess wrapper =
                new TimedOutProcess() {
                    @Override
                    public Stream<ProcessHandle> descendants() {
                        return Stream.of(leaf.toHandle());
                    }
                };

        new DriverProcess("wrapped driver", wrapper).stop(new Failures());

        assertThat(leaf.waitFor(5, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    @ResourceLock(Resources.SYSTEM_PROPERTIES)
    void startsRealV2CommandInBundleDirectoryWithTagsEnvAndProtocolRoundTrip() throws Exception {
        Path bundleDir = dir.resolve("v2-bundle");
        Path captureDir = dir.resolve("capture");
        Files.createDirectories(captureDir);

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
                pwd > '%s/pwd.txt'
                printf '%%s\\n' "$@" > '%s/argv.txt'
                printf 'OMB_JAVA_HOME=%%s\\nOMB_LOG_DIR=%%s\\n' "${OMB_JAVA_HOME:-}" "${OMB_LOG_DIR:-}" > '%s/env.txt'
                printf 'OMB_LOG_FORMAT=%%s\\nOMB_DRIVER_JVM_OPTS=%%s\\n' \
                  "${OMB_LOG_FORMAT:-}" "${OMB_DRIVER_JVM_OPTS:-}" >> '%s/env.txt'
                printf 'HAS_CLASSPATH=%%s\\nHAS_WORKER_TOKEN=%%s\\n' \
                  "${CLASSPATH+yes}" "${OMB_WORKER_TOKEN+yes}" >> '%s/env.txt'
                exec "$OMB_JAVA_HOME/bin/java" -Xmx128m -cp '%s' '%s' "$@"
                """
                        .formatted(
                                captureDir,
                                captureDir,
                                captureDir,
                                captureDir,
                                captureDir,
                                absoluteClasspath,
                                CommandServerMain.class.getName());
        PluginFixtures.executableScript(bundleDir.resolve("bin/run"), script);
        PluginFixtures.v2Descriptor(
                bundleDir, "v2-fixture", List.of("bin/run", "--extra-flag", "flag-value"), "");
        PluginBundle bundle = PluginBundle.load(bundleDir);

        String oldLogName = System.getProperty("omb.log.name");
        String oldLogFormat = System.getProperty("omb.log.format");
        String oldJvmOpts = System.getProperty(JvmOptions.PROPERTY);
        DriverProcess driverProcess = new DriverProcess("v2 fixture");
        try {
            Path logDir = dir.resolve("logs");
            System.setProperty("omb.log.name", logDir.resolve("benchmark-worker").toString());
            System.setProperty("omb.log.format", "json");
            System.setProperty(JvmOptions.PROPERTY, "-Xmx192m");

            Map<String, String> tags = new LinkedHashMap<>();
            tags.put("run_id", "run-123");
            tags.put("driver", "v2-test");

            // The launcher keeps an OMB_JAVA_HOME or OMB_LOG_DIR set where the tests run
            Map<String, String> expectedEnv = new HashMap<>(System.getenv());
            DriverProcess.configureCommandEnvironment(expectedEnv);

            driverProcess.start(bundle, tags, () -> false);

            HttpWorkerClient client = driverProcess.client().orElseThrow();
            DriverInfo info = client.info().orElseThrow();
            assertThat(info.protocolVersion()).isEqualTo(DriverInfo.CURRENT_PROTOCOL_VERSION);
            assertThat(info.capabilities()).isEqualTo(new DriverCapabilities(true, false, true));

            Path driverConfig = Files.writeString(dir.resolve("driver.yaml"), "name: v2-test\ndriver: v2-fixture\n");
            client.initializeDriver(driverConfig);
            client.stopAll();

            assertThat(Files.readString(captureDir.resolve("pwd.txt")).trim())
                    .isEqualTo(bundleDir.toRealPath().toString());
            List<String> argv = Files.readAllLines(captureDir.resolve("argv.txt"));
            assertThat(argv).startsWith("--extra-flag", "flag-value", "--port-file");
            assertThat(argv).containsSubsequence("--tag", "run_id=run-123", "--tag", "driver=v2-test");

            int portFileIdx = argv.indexOf("--port-file");
            int tokenFileIdx = argv.indexOf("--token-file");
            assertThat(portFileIdx).isGreaterThanOrEqualTo(0);
            assertThat(tokenFileIdx).isGreaterThanOrEqualTo(0);
            Path tokenFile = Path.of(argv.get(tokenFileIdx + 1));
            assertThat(tokenFile).doesNotExist();

            List<String> envLines = Files.readAllLines(captureDir.resolve("env.txt"));
            assertThat(envLines)
                    .contains("OMB_JAVA_HOME=" + expectedEnv.get("OMB_JAVA_HOME"))
                    .contains("OMB_LOG_DIR=" + expectedEnv.get("OMB_LOG_DIR"))
                    .contains("OMB_LOG_FORMAT=json")
                    .contains("OMB_DRIVER_JVM_OPTS=-Xmx192m")
                    .contains("HAS_CLASSPATH=")
                    .contains("HAS_WORKER_TOKEN=");
        } finally {
            restoreProperty("omb.log.name", oldLogName);
            restoreProperty("omb.log.format", oldLogFormat);
            restoreProperty(JvmOptions.PROPERTY, oldJvmOpts);
            Failures failures = new Failures();
            driverProcess.stop(failures);
            assertThat(driverProcess.isStopped()).isTrue();
            assertThat(failures.hasFailure()).isFalse();
        }
    }

    @Test
    @ResourceLock(Resources.SYSTEM_PROPERTIES)
    void failsWhenV2ChildNeverWritesPortFileOrExitsEarly() throws Exception {
        Path earlyDir = dir.resolve("early-exit");
        PluginFixtures.executableScript(earlyDir.resolve("bin/run"), "#!/bin/sh\nexit 7\n");
        PluginFixtures.v2Descriptor(earlyDir, "early-exit", List.of("bin/run"), "");
        PluginBundle earlyBundle = PluginBundle.load(earlyDir);

        DriverProcess earlyProcess = new DriverProcess("early exit");
        try {
            assertThatThrownBy(() -> earlyProcess.start(earlyBundle, Map.of(), () -> false))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("exited during startup with code 7");
        } finally {
            earlyProcess.stop(new Failures());
        }

        Path silentDir = dir.resolve("never-port");
        PluginFixtures.executableScript(silentDir.resolve("bin/run"), "#!/bin/sh\nsleep 30\n");
        PluginFixtures.v2Descriptor(silentDir, "never-port", List.of("bin/run"), "");
        PluginBundle silentBundle = PluginBundle.load(silentDir);

        String oldTimeout = System.getProperty(ProcessWorker.STARTUP_TIMEOUT_PROPERTY);
        DriverProcess silentProcess = new DriverProcess("silent");
        try {
            System.setProperty(ProcessWorker.STARTUP_TIMEOUT_PROPERTY, "1");
            assertThatThrownBy(() -> silentProcess.start(silentBundle, Map.of(), () -> false))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("did not start within 1s");
        } finally {
            restoreProperty(ProcessWorker.STARTUP_TIMEOUT_PROPERTY, oldTimeout);
            silentProcess.stop(new Failures());
        }
    }

    @Test
    void rejectsAnOversizedPortFile() throws Exception {
        Path bundleDir = dir.resolve("oversized-port");
        PluginFixtures.executableScript(
                bundleDir.resolve("bin/run"),
                "#!/bin/sh\nprintf '%017d' 8080 > \"$2.tmp\"\nmv \"$2.tmp\" \"$2\"\nsleep 30\n");
        PluginFixtures.v2Descriptor(bundleDir, "oversized-port", List.of("bin/run"), "");
        PluginBundle bundle = PluginBundle.load(bundleDir);

        DriverProcess process = new DriverProcess("oversized port");
        try {
            assertThatThrownBy(() -> process.start(bundle, Map.of(), () -> false))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("port file is longer than 16 bytes");
        } finally {
            process.stop(new Failures());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "http", "0", "65536"})
    void rejectsAPortFileWithoutAPortNumber(String content) throws Exception {
        Path bundleDir = dir.resolve("invalid-port");
        PluginFixtures.executableScript(
                bundleDir.resolve("bin/run"),
                "#!/bin/sh\nprintf '%s' '" + content + "' > \"$2\"\ncat > /dev/null\n");
        PluginFixtures.v2Descriptor(bundleDir, "invalid-port", List.of("bin/run"), "");
        PluginBundle bundle = PluginBundle.load(bundleDir);

        DriverProcess process = new DriverProcess("invalid port");
        try {
            assertThatThrownBy(() -> process.start(bundle, Map.of(), () -> false))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining(
                            "Driver process for invalid port wrote \"" + content + "\" to its port file");
        } finally {
            process.stop(new Failures());
        }
    }

    @Test
    void startRejectsSymlinkTraversalPathTraversalAndV1Bundles() throws Exception {
        Path bundleDir = dir.resolve("symlink-swap");
        Path exe = PluginFixtures.executableScript(bundleDir.resolve("bin/run"), "#!/bin/sh\nexit 0\n");
        PluginFixtures.v2Descriptor(bundleDir, "symlink-swap", List.of("bin/run"), "");
        PluginBundle loaded = PluginBundle.load(bundleDir);

        Path outside = PluginFixtures.executableScript(dir.resolve("outside-exe"), "#!/bin/sh\nexit 0\n");
        Files.delete(exe);
        Files.createSymbolicLink(exe, outside);

        DriverProcess process = new DriverProcess("symlink swap");
        assertThatThrownBy(() -> process.start(loaded, Map.of(), () -> false))
                .isInstanceOf(PluginException.class)
                .hasMessageContaining("resolves outside");

        PluginBundle escaping =
                new PluginBundle(
                        bundleDir,
                        PluginDescriptor.v2("escape", null, 1, List.of("../outside-exe"), null));
        assertThatThrownBy(() -> process.start(escaping, Map.of(), () -> false))
                .isInstanceOf(PluginException.class)
                .hasMessageContaining("escapes");

        PluginBundle v1 =
                new PluginBundle(
                        bundleDir,
                        new PluginDescriptor(
                                1,
                                "v1",
                                null,
                                PluginDescriptor.CURRENT_DRIVER_API_VERSION,
                                null,
                                List.of("test.Driver"),
                                List.of("driver.jar"),
                                List.of(),
                                List.of(),
                                null));
        assertThatThrownBy(() -> process.start(v1, Map.of(), () -> false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Descriptor v2 bundle is required");
    }

    private static void restoreProperty(String key, String previous) {
        if (previous == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, previous);
        }
    }

    /** Minimal protocol server launched from the shell script fixture in {@link DriverProcessTest}. */
    public static final class CommandServerMain {
        private static final String INFO_JSON =
                """
                {"protocolVersion":1,"sdk":{"language":"shell-fixture","version":"1.0"},\
                "runtime":"fixture","client":"fixture-client 1.0",\
                "capabilities":{"headers":true,"partitionTelemetry":false,"sharedSubscriptions":true}}
                """;

        private CommandServerMain() {}

        public static void main(String[] args) throws Exception {
            Path portFile = null;
            Path tokenFile = null;
            for (int i = 0; i + 1 < args.length; i += 2) {
                if ("--port-file".equals(args[i])) {
                    portFile = Path.of(args[i + 1]);
                } else if ("--token-file".equals(args[i])) {
                    tokenFile = Path.of(args[i + 1]);
                }
            }
            if (portFile == null || tokenFile == null) {
                throw new IllegalArgumentException("Missing --port-file or --token-file");
            }
            String token = Files.readString(tokenFile, StandardCharsets.UTF_8).strip();
            Files.delete(tokenFile);

            HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
            server.createContext(
                    "/",
                    exchange -> handle(exchange, token));
            server.start();

            Path tmp = portFile.resolveSibling(portFile.getFileName() + ".tmp");
            Files.writeString(
                    tmp, Integer.toString(server.getAddress().getPort()), StandardCharsets.US_ASCII);
            Files.move(tmp, portFile, StandardCopyOption.ATOMIC_MOVE);

            int b = 0;
            while (b != -1) {
                b = System.in.read();
            }
            server.stop(0);
        }

        private static void handle(HttpExchange exchange, String token) throws IOException {
            String auth = exchange.getRequestHeaders().getFirst("Authorization");
            if (!("Bearer " + token).equals(auth)) {
                send(exchange, 401, "text/plain", "unauthorized");
                return;
            }
            String path = exchange.getRequestURI().getPath();
            switch (path) {
                case WorkerHandler.INFO -> send(exchange, 200, "application/json", INFO_JSON);
                case WorkerHandler.INITIALIZE_DRIVER, WorkerHandler.STOP_ALL ->
                        send(exchange, 200, "application/json", "{}");
                default -> send(exchange, 404, "text/plain", "not found");
            }
        }

        private static void send(HttpExchange exchange, int status, String contentType, String body)
                throws IOException {
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", contentType);
            exchange.sendResponseHeaders(status, bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        }
    }

    private static class TimedOutProcess extends Process {
        private final AtomicInteger waitCalls = new AtomicInteger();
        private int destroyCalls;
        private int forceCalls;
        private boolean alive = true;

        @Override
        public OutputStream getOutputStream() {
            return new ByteArrayOutputStream();
        }

        @Override
        public InputStream getInputStream() {
            return new ByteArrayInputStream(new byte[0]);
        }

        @Override
        public InputStream getErrorStream() {
            return new ByteArrayInputStream(new byte[0]);
        }

        @Override
        public int waitFor() {
            return exitValue();
        }

        @Override
        public boolean waitFor(long timeout, TimeUnit unit) throws InterruptedException {
            return waitCalls.incrementAndGet() == 3;
        }

        @Override
        public int exitValue() {
            if (alive) {
                throw new IllegalThreadStateException("process is still running");
            }
            return 137;
        }

        @Override
        public Stream<ProcessHandle> descendants() {
            return Stream.empty();
        }

        @Override
        public void destroy() {
            destroyCalls++;
        }

        @Override
        public Process destroyForcibly() {
            forceCalls++;
            alive = false;
            return this;
        }

        @Override
        public boolean isAlive() {
            return alive;
        }

        @Override
        public long pid() {
            return 137;
        }
    }

    private static final class InterruptedProcess extends TimedOutProcess {
        @Override
        public boolean waitFor(long timeout, TimeUnit unit) throws InterruptedException {
            throw new InterruptedException("interrupted while waiting for the driver");
        }
    }
}
