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

import io.github.mihkels.omb.plugin.PluginBundle;
import io.github.mihkels.omb.utils.Failures;
import io.github.mihkels.omb.utils.SecureTempFiles;
import io.github.mihkels.omb.worker.BearerTokenAuth;
import io.github.mihkels.omb.worker.ProcessWorker;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;

/**
 * Manages direct child-process launches of a {@code descriptorVersion: 2} driver bundle for
 * handshake, HTTP transport, and POSIX signal conformance tests.
 */
final class DriverChildProcess implements AutoCloseable {
    private static final int MAX_PORT_FILE_BYTES = 16;
    // An absolute path, so a writable PATH entry cannot substitute the binary; present on Linux and
    // macOS
    private static final String KILL = "/bin/kill";

    private final Process process;
    private final Path workDir;
    private final Path portFile;
    private final Path tokenFile;
    private final String token;
    private final int port;
    private final Path outputLog;
    private boolean closed;

    private DriverChildProcess(
            Process process,
            Path workDir,
            Path portFile,
            Path tokenFile,
            String token,
            int port,
            Path outputLog) {
        this.process = process;
        this.workDir = workDir;
        this.portFile = portFile;
        this.tokenFile = tokenFile;
        this.token = token;
        this.port = port;
        this.outputLog = outputLog;
    }

    static DriverChildProcess start(PluginBundle bundle, List<String> tags, Duration startupTimeout)
            throws IOException, InterruptedException {
        Path workDir = SecureTempFiles.createDirectory("omb-conformance-").toAbsolutePath();
        Process process = null;
        try {
            Path portFile = workDir.resolve("port");
            Path tokenFile = SecureTempFiles.createFile(workDir.resolve("token"));
            String token = BearerTokenAuth.newToken();
            Files.writeString(tokenFile, token, StandardCharsets.UTF_8);
            Path outputLog = workDir.resolve("driver.log");

            List<String> argv = buildCommand(bundle, portFile, tokenFile, tags);
            ProcessBuilder builder = buildProcessBuilder(bundle, argv, outputLog);
            process = builder.start();
            int port = awaitPortFile(process, portFile, startupTimeout, outputLog);
            return new DriverChildProcess(process, workDir, portFile, tokenFile, token, port, outputLog);
        } catch (Exception e) {
            if (process != null) {
                terminateProcess(process);
            }
            deleteDirectoryQuietly(workDir);
            throw e;
        }
    }

    /*
     * Runs the bundle command with arbitrary launch flags and returns its exit code without awaiting
     * a port file.
     */
    static int runRaw(
            PluginBundle bundle, List<String> extraArgs, @Nullable Path workDir, Duration timeout)
            throws IOException, InterruptedException {
        Path realBundleDir = bundle.directory().toRealPath();
        List<String> argv = new ArrayList<>();
        argv.add(bundle.executable().toString());
        List<String> declared = bundle.descriptor().command();
        for (int i = 1; i < declared.size(); i++) {
            argv.add(declared.get(i));
        }
        argv.addAll(extraArgs);
        Path logFile =
                workDir != null
                        ? workDir.resolve("raw.log")
                        : SecureTempFiles.createFile("omb-conformance-raw-", ".log");
        ProcessBuilder builder = buildProcessBuilder(bundle, argv, logFile);
        builder.directory(realBundleDir.toFile());
        int exitCode;
        try {
            Process process = builder.start();
            try {
                if (!process.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                    throw new IllegalStateException(
                            "Raw driver launch did not exit within " + timeout + ": " + argv);
                }
                exitCode = process.exitValue();
            } finally {
                terminateProcess(process);
            }
        } catch (IOException | InterruptedException | RuntimeException failure) {
            // The launch failure stays primary; a log deletion failure is attached to it
            if (workDir == null) {
                try {
                    Files.deleteIfExists(logFile);
                } catch (IOException deletion) {
                    failure.addSuppressed(deletion);
                }
            }
            throw failure;
        }
        if (workDir == null) {
            Files.deleteIfExists(logFile);
        }
        return exitCode;
    }

    private static List<String> buildCommand(
            PluginBundle bundle, Path portFile, Path tokenFile, List<String> tags) {
        List<String> declared = bundle.descriptor().command();
        List<String> argv = new ArrayList<>(declared.size() + 4 + tags.size() * 2);
        argv.add(bundle.executable().toString());
        for (int i = 1; i < declared.size(); i++) {
            argv.add(declared.get(i));
        }
        argv.add("--port-file");
        argv.add(portFile.toString());
        argv.add("--token-file");
        argv.add(tokenFile.toString());
        for (String tag : tags) {
            argv.add("--tag");
            argv.add(tag);
        }
        return argv;
    }

    private static ProcessBuilder buildProcessBuilder(
            PluginBundle bundle, List<String> argv, Path outputLog) throws IOException {
        Path realBundleDir = bundle.directory().toRealPath();
        ProcessBuilder builder =
                new ProcessBuilder(argv)
                        .directory(realBundleDir.toFile())
                        .redirectOutput(outputLog.toFile())
                        .redirectErrorStream(true)
                        .redirectInput(ProcessBuilder.Redirect.PIPE);
        Map<String, String> env = builder.environment();
        env.remove("CLASSPATH");
        env.remove(BearerTokenAuth.TOKEN_ENV);
        if (env.get("OMB_JAVA_HOME") == null || env.get("OMB_JAVA_HOME").isBlank()) {
            String javaHome = System.getProperty("java.home");
            if (javaHome != null && !javaHome.isBlank()) {
                env.put("OMB_JAVA_HOME", javaHome);
            }
        }
        Path logParent = outputLog.toAbsolutePath().normalize().getParent();
        if (logParent != null) {
            env.put("OMB_LOG_DIR", logParent.toString());
        }
        String jvmOpts = System.getProperty(ProcessWorker.JVM_OPTS_PROPERTY);
        if (jvmOpts != null && !jvmOpts.isBlank()) {
            env.put(ProcessWorker.JVM_OPTS_ENV, jvmOpts);
        }
        return builder;
    }

    private static int awaitPortFile(Process process, Path portFile, Duration timeout, Path outputLog)
            throws IOException, InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!Files.isRegularFile(portFile)) {
            if (!process.isAlive()) {
                String logText = Files.exists(outputLog) ? Files.readString(outputLog) : "";
                throw new IllegalStateException(
                        "Driver exited during startup with code " + process.exitValue() + ": " + logText);
            }
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException(
                        "Driver did not write port file within " + timeout + ": " + portFile);
            }
            Thread.sleep(25);
        }
        byte[] content;
        try (InputStream in = Files.newInputStream(portFile)) {
            // Bounded read, so an oversized port file cannot exhaust the heap
            content = in.readNBytes(MAX_PORT_FILE_BYTES + 1);
        }
        if (content.length == 0 || content.length > MAX_PORT_FILE_BYTES) {
            throw new IllegalStateException(
                    "Port file must contain 1.." + MAX_PORT_FILE_BYTES + " bytes, got " + content.length);
        }
        String text = new String(content, StandardCharsets.US_ASCII).trim();
        int port = Integer.parseInt(text);
        if (port < 1 || port > 65_535) {
            throw new IllegalStateException("Invalid bound port: " + port);
        }
        return port;
    }

    int port() {
        return port;
    }

    String token() {
        return token;
    }

    long pid() {
        return process.pid();
    }

    long[] processTreePids() {
        long pid = process.pid();
        return LongStream.concat(
                        LongStream.of(pid),
                        ProcessHandle.of(pid).stream()
                                .flatMap(ProcessHandle::descendants)
                                .mapToLong(ProcessHandle::pid))
                .toArray();
    }

    Path workDir() {
        return workDir;
    }

    Path portFile() {
        return portFile;
    }

    Path tokenFile() {
        return tokenFile;
    }

    boolean isTokenFileDeleted() {
        return !Files.exists(tokenFile);
    }

    void sendSigStop() throws IOException, InterruptedException {
        signal("STOP", pid());
    }

    void sendSigCont() throws IOException, InterruptedException {
        signal("CONT", pid());
    }

    static void signal(String signalName, long... pids) throws IOException, InterruptedException {
        List<String> command = new ArrayList<>(List.of(KILL, "-" + signalName));
        for (long pid : pids) {
            command.add(Long.toString(pid));
        }
        Process kill = new ProcessBuilder(command).redirectErrorStream(true).start();
        if (!kill.waitFor(5, TimeUnit.SECONDS)) {
            kill.destroyForcibly();
            throw new IllegalStateException(
                    "kill -" + signalName + " timed out for pids " + Arrays.toString(pids));
        }
        if (kill.exitValue() != 0) {
            String err = new String(kill.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            throw new IllegalStateException(
                    "kill -" + signalName + " failed with " + kill.exitValue() + ": " + err);
        }
    }

    int closeStdinAndAwaitExit(Duration timeout) throws IOException, InterruptedException {
        process.getOutputStream().close();
        if (!process.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
            throw new IllegalStateException("Driver process did not exit on stdin EOF within " + timeout);
        }
        return process.exitValue();
    }

    String readLog() {
        try {
            return Files.exists(outputLog) ? Files.readString(outputLog) : "";
        } catch (IOException _) {
            return "";
        }
    }

    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        Failures failures = new Failures();
        terminateProcess(process);
        // Cleared so the directory deletion can run; Failures restores it afterwards
        if (Thread.interrupted()) {
            failures.addInterruption(
                    new InterruptedException("Interrupted while terminating driver process"));
        }
        try {
            deleteDirectory(workDir);
        } catch (IOException e) {
            failures.add(e);
        }
        failures.throwIfAny(IOException.class);
    }

    /*
     * Closes stdin, then escalates to SIGTERM and SIGKILL. An interrupt does not cut the escalation
     * short: it restores the interrupt flag and kills the process tree forcibly at once.
     */
    private static void terminateProcess(Process process) {
        if (!process.isAlive()) {
            return;
        }
        try {
            process.getOutputStream().close();
        } catch (IOException _) {
            // Best-effort EOF signal before wait
        }
        List<ProcessHandle> descendants = List.of();
        try {
            if (process.waitFor(5, TimeUnit.SECONDS)) {
                return;
            }
            // A wrapper command may have started the process serving HTTP; snapshot it before the
            // wrapper dies and its children are reparented out of reach
            descendants = process.descendants().toList();
            process.destroy();
            descendants.forEach(ProcessHandle::destroy);
            if (!process.waitFor(3, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                process.waitFor(5, TimeUnit.SECONDS);
            }
            descendants.forEach(ProcessHandle::destroyForcibly);
            awaitExit(descendants);
        } catch (InterruptedException _) {
            Thread.currentThread().interrupt();
            if (descendants.isEmpty()) {
                descendants = process.descendants().toList();
            }
            process.destroyForcibly();
            descendants.forEach(ProcessHandle::destroyForcibly);
        }
    }

    // Bounded wait that ignores interrupts, so killed descendants are gone before cleanup continues
    private static void awaitExit(List<ProcessHandle> handles) {
        for (ProcessHandle handle : handles) {
            handle.onExit().completeOnTimeout(handle, 5, TimeUnit.SECONDS).join();
        }
    }

    private static void deleteDirectory(Path directory) throws IOException {
        if (!Files.exists(directory)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(directory)) {
            for (Path path : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(path);
            }
        }
    }

    private static void deleteDirectoryQuietly(Path directory) {
        try {
            deleteDirectory(directory);
        } catch (IOException _) {
            // Cleanup during failed startup
        }
    }
}
