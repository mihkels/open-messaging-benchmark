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

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Runs the full conformance kit against {@code sdk/java/loopback/target/omb-plugin} and verifies
 * permanent negative tests against deliberately faulty driver fixtures.
 */
class ConformanceKitTest {

    static Path resolveLoopbackBundle() throws IOException {
        Path dir = Path.of("").toAbsolutePath();
        while (dir != null) {
            Path candidate = dir.resolve("sdk/java/loopback/target/omb-plugin");
            if (Files.isDirectory(candidate)) {
                return candidate;
            }
            dir = dir.getParent();
        }
        throw new IOException(
                "Cannot locate sdk/java/loopback/target/omb-plugin; run package/build-dist.sh --sdk-only first");
    }

    @Test
    void loopbackBundlePassesFullConformanceKit() throws IOException {
        Path bundle = resolveLoopbackBundle();
        ConformanceReport report = new ConformanceKit().runLoopback(bundle);
        assertThat(report.passed()).as(report::formatSummary).isTrue();
        assertThat(report.mode()).isEqualTo("loopback");
        assertThat(report.failedChecks()).isEmpty();
        assertThat(report.info()).isNotNull();
        assertThat(ConformanceMain.execute("--bundle", bundle.toString())).isZero();
    }

    @Test
    void loopbackBundlePassesBrokerModeConformance(@TempDir Path tempDir) throws IOException {
        Path bundle = resolveLoopbackBundle();
        Path config = tempDir.resolve("loopback-broker.yaml");
        Files.writeString(
                config,
                """
                driver: loopback
                driverClass: io.github.mihkels.omb.loopback.LoopbackBenchmarkDriver
                mode: sync
                """);

        ConformanceReport report = new ConformanceKit().runBroker(bundle, config);
        assertThat(report.passed()).as(report::formatSummary).isTrue();
        assertThat(report.mode()).isEqualTo("broker");
        assertThat(
                        ConformanceMain.execute(
                                "--bundle", bundle.toString(), "--driver-config", config.toString()))
                .isZero();
    }

    @Test
    void negativeDropStampEveryConfigFailsConformanceKit(@TempDir Path tempDir) throws IOException {
        Path bundle = resolveLoopbackBundle();
        Path faultyConfig = tempDir.resolve("drop-stamp.yaml");
        Files.writeString(
                faultyConfig,
                """
                driver: loopback
                driverClass: io.github.mihkels.omb.loopback.LoopbackBenchmarkDriver
                mode: sync
                dropStampEvery: 2
                """);

        ConformanceReport report = new ConformanceKit().runBroker(bundle, faultyConfig);
        assertThat(report.passed()).isFalse();
        // The smoke run itself must complete and report the loss, not fail on startup or decoding
        assertThat(report.failedChecks())
                .filteredOn(check -> check.id().equals("sem-broker-smoke"))
                .singleElement()
                .extracting(CheckResult::detail)
                .asString()
                .startsWith("Unexpected smoke result");
        assertThat(
                        ConformanceMain.execute(
                                "--bundle", bundle.toString(), "--driver-config", faultyConfig.toString()))
                .isEqualTo(1);
    }

    @Test
    void negativeReanchoringFaultyBundleFailsSigstopStallCheck(@TempDir Path tempDir)
            throws IOException {
        Path faultyBundle = createFaultyBundle(tempDir);
        ConformanceReport report = new ConformanceKit().runLoopback(faultyBundle);
        assertThat(report.passed()).as(report::formatSummary).isFalse();
        // The stall is reported for the skipped catch-up sends, not for startup or signal errors
        assertThat(report.failedChecks())
                .filteredOn(check -> check.id().equals("sem-sigstop-stall"))
                .singleElement()
                .extracting(CheckResult::detail)
                .asString()
                .startsWith("Expected >= 10 catch-up sends");
    }

    @Test
    void cliReturnsUsageExitCodeOnInvalidFlags() {
        assertThat(ConformanceMain.execute()).isEqualTo(2);
        assertThat(ConformanceMain.execute("--unknown")).isEqualTo(2);
        assertThat(ConformanceMain.execute("--help")).isZero();
        assertThat(ConformanceMain.execute("--bundle", "does-not-exist")).isEqualTo(2);
    }

    @Test
    void brokerModeReportsAnUnreadableDriverConfig(@TempDir Path tempDir) throws IOException {
        Path bundle = resolveLoopbackBundle();
        ConformanceReport report = new ConformanceKit().runBroker(bundle, tempDir.resolve("missing.yaml"));
        assertThat(report.passed()).isFalse();
        assertThat(report.failedChecks()).extracting(CheckResult::id).containsExactly("broker-config-read");
    }

    @Test
    void bundleThatExitsImmediatelyFailsEveryCheck(@TempDir Path tempDir) throws IOException {
        Path bundle = scriptBundle(tempDir, "crashing", "echo crashing >&2\nexit 3\n");
        ConformanceReport report = new ConformanceKit().runLoopback(bundle);
        assertThat(report.passed()).isFalse();
        assertThat(report.failedChecks())
                .extracting(CheckResult::id)
                .contains("proto-launch-flags", "sem-sigstop-stall");
        assertThat(report.formatSummary()).contains("FAIL");
        assertThat(ConformanceMain.execute("--bundle", bundle.toString())).isEqualTo(1);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "not-a-port", "70000", "12345678901234567"})
    void bundleWithAnInvalidPortFileFailsStartupChecks(String portFileContent, @TempDir Path tempDir)
            throws IOException {
        Path bundle =
                scriptBundle(
                        tempDir,
                        "bad-port",
                        """
                        ports=0; tokens=0; port_file=""
                        while [ $# -gt 0 ]; do
                          case "$1" in
                            --port-file) ports=$((ports + 1)); port_file="$2"; shift 2 ;;
                            --token-file) tokens=$((tokens + 1)); shift 2 ;;
                            *) shift ;;
                          esac
                        done
                        if [ "$ports" -ne 1 ] || [ "$tokens" -ne 1 ]; then exit 2; fi
                        printf '%s' '"""
                                + portFileContent
                                + """
                        ' > "$port_file.tmp"
                        mv "$port_file.tmp" "$port_file"
                        exec cat > /dev/null
                        """);
        ConformanceReport report = new ConformanceKit().runBroker(bundle, loopbackConfig(tempDir));
        assertThat(report.passed()).isFalse();
        assertThat(report.failedChecks()).extracting(CheckResult::id).doesNotContain("proto-launch-flags");
    }

    private static Path loopbackConfig(Path tempDir) throws IOException {
        Path config = tempDir.resolve("loopback.yaml");
        Files.writeString(
                config,
                """
                driver: loopback
                driverClass: io.github.mihkels.omb.loopback.LoopbackBenchmarkDriver
                mode: sync
                """);
        return config;
    }

    private static Path scriptBundle(Path tempDir, String id, String script) throws IOException {
        Path bundle = tempDir.resolve(id + "-bundle");
        Path bin = bundle.resolve("bin");
        Files.createDirectories(bin);
        Files.writeString(
                bundle.resolve("plugin.yaml"),
                """
                descriptorVersion: 2
                id: %s
                version: 0.0.1-test
                protocolVersion: 1
                command:
                  - bin/run.sh
                description: Faulty fixture
                """
                        .formatted(id));
        Path runSh = bin.resolve("run.sh");
        Files.writeString(runSh, "#!/usr/bin/env bash\n" + script);
        Files.setPosixFilePermissions(runSh, PosixFilePermissions.fromString("rwxr-xr-x"));
        return bundle;
    }

    private static Path createFaultyBundle(Path tempDir) throws IOException {
        Path bundle = tempDir.resolve("faulty-reanchor-bundle");
        Path bin = bundle.resolve("bin");
        Files.createDirectories(bin);
        Files.writeString(
                bundle.resolve("plugin.yaml"),
                """
                descriptorVersion: 2
                id: loopback
                version: 0.0.1-test
                protocolVersion: 1
                command:
                  - bin/run.sh
                description: Faulty fixture that re-anchors late rate-limiter slots
                """);
        String javaBin = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String classpath = System.getProperty("java.class.path");
        Path runSh = bin.resolve("run.sh");
        Files.writeString(
                runSh,
                "#!/usr/bin/env bash\nset -euo pipefail\nexec \""
                        + javaBin
                        + "\" -cp \""
                        + classpath
                        + "\" "
                        + ReanchoringFaultyDriverMain.class.getName()
                        + " \"$@\"\n");
        Files.setPosixFilePermissions(runSh, PosixFilePermissions.fromString("rwxr-xr-x"));
        return bundle;
    }
}
