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

import io.github.mihkels.omb.plugin.PluginBundle;
import io.github.mihkels.omb.utils.Failures;
import io.github.mihkels.omb.utils.SecureTempFiles;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * One driver JVM started by {@link ProcessWorker}, together with its work directory, HTTP endpoint
 * and client, which all share its lifetime. Its fields are volatile because the JVM shutdown hook
 * reads them without the worker's lock while {@link #start} may still be running.
 */
class DriverProcess {
    private static final Logger log = LoggerFactory.getLogger(DriverProcess.class);

    static final String PORT_FILE = "port";
    static final String TOKEN_FILE = "token";

    private static final List<String> FORWARDED_PROPERTIES =
            List.of(
                    "log4j.configurationFile",
                    "log4j2.configurationFile",
                    "omb.log.format",
                    "zone.id",
                    WorkerTimeouts.REQUEST_PROPERTY,
                    WorkerTimeouts.STOP_PROPERTY);
    private static final String LOG_NAME_PROPERTY = "omb.log.name";
    private static final String LOG_FORMAT_PROPERTY = "omb.log.format";
    private static final String JAVA_HOME_ENV = "OMB_JAVA_HOME";
    private static final String LOG_DIR_ENV = "OMB_LOG_DIR";
    private static final String LOG_FORMAT_ENV = "OMB_LOG_FORMAT";
    private static final int MAX_PORT_FILE_BYTES = 16;
    private static final String DRIVER_PROCESS = "Driver process ";
    private static final String DRIVER_LOG_NAME = "benchmark-driver";

    // Places the driver log next to the supervisor log, so a supervisor started with a log directory
    // (OMB_LOG_DIR) does not make the driver write into a read-only working directory.
    static String driverLogName(@Nullable String supervisorLogName) {
        if (supervisorLogName == null) {
            return DRIVER_LOG_NAME;
        }
        Path directory = Path.of(supervisorLogName).getParent();
        return directory == null ? DRIVER_LOG_NAME : directory.resolve(DRIVER_LOG_NAME).toString();
    }

    private final String description;
    private final long maxResponseBodyBytes;
    private volatile @Nullable Path workDir;
    // Never cleared once set, so that a call failing during a concurrent stop can still report the
    // exit; processStopped records that the process no longer needs stopping.
    private volatile @Nullable Process process;
    private volatile boolean processStopped;
    private volatile @Nullable HttpWorkerClient client;

    DriverProcess(String description) {
        this(description, HttpWorkerClient.DEFAULT_MAX_RESPONSE_BODY_BYTES);
    }

    DriverProcess(String description, long maxResponseBodyBytes) {
        this.description = description;
        this.maxResponseBodyBytes = maxResponseBodyBytes;
    }

    DriverProcess(String description, Process process) {
        this(description);
        this.process = process;
    }

    // The process, unless it has been stopped
    private @Nullable Process owned() {
        return processStopped ? null : process;
    }

    String description() {
        return description;
    }

    /**
     * Starts the descriptor v2 bundle executable and waits until it serves the worker API.
     *
     * @param bundle the validated {@code descriptorVersion: 2} plugin bundle
     * @param metricTags common tags of every metric of the process, such as the run id
     * @param closed whether the owning worker was closed meanwhile, in which case the process is told
     *     to exit
     * @throws IOException if the bundle directory, executable, or work directory cannot be accessed
     * @throws InterruptedException if interrupted while waiting for the process
     */
    void start(PluginBundle bundle, Map<String, String> metricTags, BooleanSupplier closed)
            throws IOException, InterruptedException {
        if (!bundle.descriptor().isV2()) {
            throw new IllegalArgumentException(
                    "Descriptor v2 bundle is required to start driver command, got descriptorVersion "
                            + bundle.descriptor().descriptorVersion());
        }
        Path realBundleDir = bundle.directory().toRealPath();
        Path executable = bundle.executable();

        String newToken = BearerTokenAuth.newToken();
        Path directory = prepareWorkDir(newToken);
        Path portFile = directory.resolve(PORT_FILE);
        Path tokenFile = directory.resolve(TOKEN_FILE);

        List<String> declaredCommand = bundle.descriptor().command();
        List<String> argv = new ArrayList<>(declaredCommand.size() + 4 + metricTags.size() * 2);
        argv.add(executable.toString());
        for (int i = 1; i < declaredCommand.size(); i++) {
            argv.add(declaredCommand.get(i));
        }
        argv.add("--port-file");
        argv.add(portFile.toString());
        argv.add("--token-file");
        argv.add(tokenFile.toString());
        metricTags.forEach((key, value) -> {
            argv.add("--tag");
            argv.add(key + "=" + value);
        });

        ProcessBuilder builder =
                new ProcessBuilder(argv)
                        .directory(realBundleDir.toFile())
                        .redirectOutput(ProcessBuilder.Redirect.INHERIT)
                        .redirectError(ProcessBuilder.Redirect.INHERIT)
                        .redirectInput(ProcessBuilder.Redirect.PIPE);
        configureCommandEnvironment(builder.environment());
        log.debug("Driver process command: {} in {}", argv, realBundleDir);
        launchAndConnect(builder, portFile, newToken, closed);
    }

    static void configureCommandEnvironment(Map<String, String> env) {
        env.remove("CLASSPATH");
        // The child checks its own per-process token and has no use for the public worker token,
        // so the public token is not passed down to it
        env.remove(BearerTokenAuth.TOKEN_ENV);

        String envJavaHome = env.get(JAVA_HOME_ENV);
        if (envJavaHome == null || envJavaHome.isBlank()) {
            String javaHome = System.getProperty("java.home");
            if (javaHome != null && !javaHome.isBlank()) {
                env.put(JAVA_HOME_ENV, javaHome);
            }
        }

        // Absolute, because the command runs in the bundle directory, which may be read-only, while
        // its log belongs next to the supervisor's
        String logDir = env.get(LOG_DIR_ENV);
        if (logDir == null || logDir.isBlank()) {
            Path parent = Path.of(System.getProperty(LOG_NAME_PROPERTY, "")).getParent();
            logDir = parent == null ? "" : parent.toString();
        }
        env.put(LOG_DIR_ENV, Path.of(logDir).toAbsolutePath().normalize().toString());

        String logFormat = System.getProperty(LOG_FORMAT_PROPERTY);
        if (logFormat != null && !logFormat.isBlank()) {
            env.put(LOG_FORMAT_ENV, logFormat);
        }

        String jvmOpts = System.getProperty(JvmOptions.PROPERTY);
        if (jvmOpts != null && !jvmOpts.isBlank()) {
            env.put(JvmOptions.ENV, jvmOpts);
        }
    }

    /**
     * Starts the JVM and waits until it serves the worker API.
     *
     * <p>Temporary v1 fallback; removed in #631.
     *
     * @param classpath the driver process classpath
     * @param metricTags common tags of every metric of the process, such as the run id
     * @param closed whether the owning worker was closed meanwhile, in which case the process is told
     *     to exit
     * @throws IOException if the work directory or argument file cannot be written
     * @throws InterruptedException if interrupted while waiting for the process
     */
    void start(List<Path> classpath, Map<String, String> metricTags, BooleanSupplier closed)
            throws IOException, InterruptedException {
        String newToken = BearerTokenAuth.newToken();
        Path directory = prepareWorkDir(newToken);
        Path portFile = directory.resolve(PORT_FILE);
        Path argFile = directory.resolve("java.args");
        Path tokenFile = directory.resolve(TOKEN_FILE);

        List<String> jvmArgs = new ArrayList<>();
        for (String property : FORWARDED_PROPERTIES) {
            String value = System.getProperty(property);
            if (value != null) {
                jvmArgs.add("-D" + property + "=" + value);
            }
        }
        jvmArgs.addAll(JvmOptions.configured());
        jvmArgs.add(
                "-D" + LOG_NAME_PROPERTY + "=" + driverLogName(System.getProperty(LOG_NAME_PROPERTY)));
        jvmArgs.add("-cp");
        jvmArgs.add(
                classpath.stream().map(Path::toString).collect(Collectors.joining(File.pathSeparator)));
        jvmArgs.add("io.github.mihkels.omb.worker.DriverProcessMain");
        jvmArgs.add("--port-file");
        jvmArgs.add(portFile.toString());
        jvmArgs.add("--token-file");
        jvmArgs.add(tokenFile.toString());
        metricTags.forEach((key, value) -> {
            jvmArgs.add("--tag");
            jvmArgs.add(key + "=" + value);
        });
        // An argument file keeps long classpaths clear of command line length limits
        Files.write(
                argFile,
                jvmArgs.stream().map(JvmOptions::quoteForArgumentFile).toList(),
                StandardCharsets.UTF_8);

        Path java = Path.of(System.getProperty("java.home"), "bin", "java");
        ProcessBuilder builder =
                new ProcessBuilder(java.toString(), "@" + argFile)
                        .redirectOutput(ProcessBuilder.Redirect.INHERIT)
                        .redirectError(ProcessBuilder.Redirect.INHERIT)
                        .redirectInput(ProcessBuilder.Redirect.PIPE);
        builder.environment().remove("CLASSPATH");
        // The child checks its own per-process token and has no use for the public worker token,
        // so the public token is not passed down to it
        builder.environment().remove(BearerTokenAuth.TOKEN_ENV);
        log.debug("Driver process classpath: {}", classpath);
        launchAndConnect(builder, portFile, newToken, closed);
    }

    Path prepareWorkDir(String token) throws IOException {
        // Absolute even if java.io.tmpdir is not, because a v2 command runs in the bundle directory
        Path directory = SecureTempFiles.createDirectory("omb-driver-").toAbsolutePath();
        workDir = directory;
        // The token reaches the child through the owner-only work directory, never argv or the
        // environment, which other local users can read; the child deletes the file once read
        Path tokenFile = SecureTempFiles.createFile(directory.resolve(TOKEN_FILE));
        Files.writeString(tokenFile, token, StandardCharsets.UTF_8);
        return directory;
    }

    void launchAndConnect(ProcessBuilder builder, Path portFile, String token, BooleanSupplier closed)
            throws IOException, InterruptedException {
        Process started = builder.start();
        process = started;
        if (closed.getAsBoolean()) {
            started.getOutputStream().close();
            throw new IllegalStateException("Cannot initialize a closed ProcessWorker");
        }

        long timeoutSeconds = startupTimeoutSeconds();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds);
        while (!Files.isRegularFile(portFile)) {
            if (!started.isAlive()) {
                throw new IllegalStateException(
                        "Driver process for "
                                + description
                                + " exited during startup with code "
                                + started.exitValue()
                                + "; see its output above");
            }
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException(
                        "Driver process for " + description + " did not start within " + timeoutSeconds + "s");
            }
            Thread.sleep(50);
        }
        int port = readPort(portFile);
        String endpoint = "http://127.0.0.1:" + port;
        client = new HttpWorkerClient(endpoint, token, null, maxResponseBodyBytes);
        log.info("Driver process pid {} is serving {} on {}", started.pid(), description, endpoint);
    }

    // Bounded, because the file is written by the driver command and may hold anything
    private int readPort(Path portFile) throws IOException {
        byte[] content;
        try (InputStream in = Files.newInputStream(portFile)) {
            content = in.readNBytes(MAX_PORT_FILE_BYTES + 1);
        }
        if (content.length > MAX_PORT_FILE_BYTES) {
            throw new IllegalStateException(
                    "Driver port file is longer than " + MAX_PORT_FILE_BYTES + " bytes");
        }
        String text = new String(content, StandardCharsets.US_ASCII).trim();
        int port;
        try {
            port = Integer.parseInt(text);
        } catch (NumberFormatException e) {
            throw invalidPort(text, e);
        }
        if (port < 1 || port > 65_535) {
            throw invalidPort(text, null);
        }
        return port;
    }

    private IllegalStateException invalidPort(String text, @Nullable Throwable cause) {
        return new IllegalStateException(
                "Driver process for "
                        + description
                        + " wrote \""
                        + text
                        + "\" to its port file instead of a port number; the file must be written under another"
                        + " name and then renamed",
                cause);
    }

    private static long startupTimeoutSeconds() {
        return Long.getLong(ProcessWorker.STARTUP_TIMEOUT_PROPERTY, 120);
    }

    Optional<HttpWorkerClient> client() {
        return Optional.ofNullable(client);
    }

    OptionalLong pid() {
        Process current = owned();
        return current == null ? OptionalLong.empty() : OptionalLong.of(current.pid());
    }

    boolean isRunning() {
        Process current = owned();
        return client != null && current != null && current.isAlive();
    }

    boolean hasExited() {
        Process current = process;
        return current != null && !current.isAlive();
    }

    /**
     * The exit code of a process that has exited.
     *
     * @return the exit code, or empty while the process runs or before it starts
     */
    OptionalInt exitCode() {
        Process current = process;
        return current == null || current.isAlive()
                ? OptionalInt.empty()
                : OptionalInt.of(current.exitValue());
    }

    /**
     * Waits briefly for the process to exit, since a failed call is often the first sign of a crash.
     *
     * @param timeout how long to wait
     * @return true if the process has exited
     */
    boolean awaitExit(Duration timeout) {
        Process current = process;
        if (current == null) {
            return false;
        }
        try {
            return current.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException _) {
            Thread.currentThread().interrupt();
            return !current.isAlive();
        }
    }

    /**
     * Describes a process that has exited.
     *
     * @param cause the failure that revealed the crash, or {@code null}
     * @return the failure to throw
     */
    IllegalStateException crashed(@Nullable Throwable cause) {
        Process current = process;
        String exitCode = current == null ? "unknown" : String.valueOf(current.exitValue());
        return new IllegalStateException(
                "Driver process for " + description + " exited with code " + exitCode, cause);
    }

    String describeFailure(Throwable e) {
        Throwable cause = e;
        while (cause instanceof CompletionException && cause.getCause() != null) {
            cause = cause.getCause();
        }
        String message = cause.getMessage() == null ? cause.toString() : cause.getMessage();
        Process current = process;
        if (current != null && !current.isAlive()) {
            message += " (driver process exited with code " + current.exitValue() + ")";
        }
        return message;
    }

    /**
     * Closes the process's standard input, which tells the driver process to exit.
     *
     * @param failures collects a failure to close the input
     */
    void closeInput(Failures failures) {
        Process current = owned();
        if (current != null) {
            failures.close(current.getOutputStream());
        }
    }

    /**
     * Closes the client, stops the process and deletes the work directory. Whatever cannot be
     * released is kept, so that a later call can retry it.
     *
     * @param failures collects the failures of every step
     */
    void stop(Failures failures) {
        HttpWorkerClient closingClient = client;
        if (closingClient != null) {
            client = null;
            // The client bounds its own close; clear the interrupt it may restore so the steps below run
            failures.close(closingClient);
            failures.deferInterrupt("Interrupted while closing the driver HTTP client");
        }
        Process closing = owned();
        if (closing != null) {
            stopProcess(closing, failures);
        }
        Path directory = workDir;
        if (directory != null && owned() == null) {
            try {
                deleteWorkDir(directory);
                workDir = null;
            } catch (IOException e) {
                failures.add(e);
            }
        }
    }

    private void stopProcess(Process closing, Failures failures) {
        boolean wasAlive = closing.isAlive();
        failures.close(closing.getOutputStream());
        try {
            if (!closing.waitFor(10, TimeUnit.SECONDS)) {
                failures.add(new TimeoutException(DRIVER_PROCESS + closing.pid() + " did not stop"));
                List<ProcessHandle> children = closing.descendants().toList();
                children.forEach(ProcessHandle::destroy);
                closing.destroy();
                if (!awaitExit(closing, children)) {
                    killForcibly(closing, children);
                    if (!awaitExit(closing, children)) {
                        failures.add(
                                new TimeoutException(
                                        DRIVER_PROCESS + closing.pid() + " did not exit after being killed"));
                    }
                }
            }
        } catch (InterruptedException e) {
            failures.addInterruption(e);
            List<ProcessHandle> children = closing.descendants().toList();
            killForcibly(closing, children);
            try {
                if (!awaitExit(closing, children)) {
                    failures.add(
                            new TimeoutException("Interrupted driver process did not exit after being killed"));
                }
            } catch (InterruptedException second) {
                failures.addInterruption(second);
            }
        }
        if (!closing.isAlive()) {
            if (wasAlive && closing.exitValue() != 0) {
                failures.add(
                        new IllegalStateException(
                                DRIVER_PROCESS + closing.pid() + " exited with code " + closing.exitValue()));
            }
            processStopped = true;
        }
    }

    // A command that starts the driver without exec has it as a child, which outlives a kill of the
    // command alone. Callers list the children first: once the command exits, they are orphans.
    private static void killForcibly(Process command, List<ProcessHandle> children) {
        children.forEach(ProcessHandle::destroyForcibly);
        command.destroyForcibly();
    }

    private static boolean awaitExit(Process command, List<ProcessHandle> children)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        if (!command.waitFor(5, TimeUnit.SECONDS)) {
            return false;
        }
        while (children.stream().anyMatch(ProcessHandle::isAlive)) {
            if (System.nanoTime() > deadline) {
                return false;
            }
            Thread.sleep(50);
        }
        return true;
    }

    boolean isStopped() {
        return owned() == null && client == null && workDir == null;
    }

    /** Stops the process on JVM shutdown without throwing, since nobody could handle the failure. */
    void stopOnShutdown() {
        Process current = owned();
        Path directory = workDir;
        if (current == null) {
            if (directory != null) {
                deleteWorkDirQuietly(directory);
            }
            return;
        }
        try {
            current.getOutputStream().close();
        } catch (IOException e) {
            log.debug("Failed to close driver process input", e);
        }
        try {
            if (!current.waitFor(5, TimeUnit.SECONDS)) {
                log.warn("Driver process {} did not stop during shutdown, killing it", current.pid());
                List<ProcessHandle> children = current.descendants().toList();
                killForcibly(current, children);
                if (!awaitExit(current, children)) {
                    log.error("Driver process {} did not exit after being killed", current.pid());
                }
            }
        } catch (InterruptedException _) {
            killForcibly(current, current.descendants().toList());
            Thread.currentThread().interrupt();
        }
        if (!current.isAlive() && directory != null) {
            deleteWorkDirQuietly(directory);
        }
    }

    private static void deleteWorkDir(Path directory) throws IOException {
        if (!Files.exists(directory)) {
            return;
        }
        Failures failures = new Failures();
        try (Stream<Path> files = Files.walk(directory)) {
            for (Path path : files.sorted(Comparator.reverseOrder()).toList()) {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException e) {
                    failures.add(e);
                }
            }
        }
        failures.throwIfAny(IOException.class);
    }

    private static void deleteWorkDirQuietly(Path directory) {
        try {
            deleteWorkDir(directory);
        } catch (IOException e) {
            log.warn("Failed to delete driver work directory {}", directory, e);
        }
    }
}
