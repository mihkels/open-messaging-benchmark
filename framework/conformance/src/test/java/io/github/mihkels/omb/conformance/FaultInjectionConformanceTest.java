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
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Runs the kit against the loopback bundle behind {@link FaultProxyDriverMain}, which breaks one
 * response per check. Each check must then fail on the value it was given, while the checks the
 * faults do not reach still pass.
 */
class FaultInjectionConformanceTest {

    @Test
    void loopbackModeDetectsLauncherCapabilityCaptureAndStatsFaults(@TempDir Path tempDir)
            throws IOException {
        Path bundle =
                proxyBundle(
                        tempDir,
                        faultArgs(
                        List.of("--keep-token-file"),
                        List.of(
                                "-|GET /info|0|json:/client=\"pre-init-client\"",
                                "*|GET /info|0|json:/capabilities/headers=false",
                                "*|GET /info|0|json:/capabilities/sharedSubscriptions=false",
                                "clean-capture|POST /stop-all|0|capture:/payloadLength=1",
                                "nokey.ndjson|POST /stop-all|0|capture:/key=\"unexpected\"",
                                "stallAfterMessages|GET /cumulative-latencies|0|status:500",
                                "mode: async|GET /period-stats|1|json:/sendErrorReasons={}")));

        ConformanceReport report = new ConformanceKit().runLoopback(bundle);

        assertThat(report.failedChecks())
                .as(report::formatSummary)
                .extracting(CheckResult::id)
                .contains(
                        "proto-handshake",
                        "proto-pre-init",
                        "proto-capabilities",
                        "sem-delivery-verification",
                        "sem-msg-capture",
                        "sem-fault-latency",
                        "sem-stats-errors")
                .doesNotContain("proto-launch-flags", "proto-http-auth-media", "sem-rate-control");
    }

    @Test
    void loopbackModeDetectsCounterAndKeyFaultsPastTheFirstScenario(@TempDir Path tempDir)
            throws IOException {
        Path bundle =
                proxyBundle(
                        tempDir,
                        faultArgs(
                        List.of(),
                        List.of(
                                "-|GET /info|0|json:/capabilities="
                                        + "{\"headers\":true,\"partitionTelemetry\":false,"
                                        + "\"sharedSubscriptions\":true}",
                                "duplicateEvery|GET /counters-stats|0|json:/duplicated=0",
                                "roundrobin.ndjson|POST /stop-all|0|capture:/key=\"not base64!\"",
                                "mode: async|GET /period-stats|2|json:/messagesSent=5")));

        ConformanceReport report = new ConformanceKit().runLoopback(bundle);

        assertThat(report.failedChecks())
                .as(report::formatSummary)
                .extracting(CheckResult::id)
                .contains("proto-pre-init", "sem-delivery-verification", "sem-msg-capture", "sem-stats-errors")
                .doesNotContain("proto-launch-flags", "proto-handshake", "sem-rate-control");
    }

    @Test
    void brokerModeChecksPartitionTelemetryWhenTheDriverClaimsIt(@TempDir Path tempDir)
            throws IOException {
        Path bundle =
                proxyBundle(
                        tempDir,
                        faultArgs(
                        List.of(),
                        List.of("*|GET /info|0|json:/capabilities/partitionTelemetry=true")));
        Path config = tempDir.resolve("loopback.yaml");
        Files.writeString(
                config,
                """
                driver: loopback
                driverClass: io.github.mihkels.omb.loopback.LoopbackBenchmarkDriver
                mode: sync
                """);

        ConformanceReport report = new ConformanceKit().runBroker(bundle, config);

        assertThat(report.failedChecks())
                .as(report::formatSummary)
                .extracting(CheckResult::id)
                .contains("sem-broker-partition-telemetry")
                .doesNotContain("proto-launch-flags", "proto-capabilities", "sem-broker-smoke");
    }

    static Path proxyBundle(Path tempDir, List<String> args) throws IOException {
        Path bundle = tempDir.resolve("fault-proxy-bundle");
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
                description: Loopback driver behind a fault-injecting proxy
                """);
        StringBuilder command = new StringBuilder("#!/usr/bin/env bash\nset -euo pipefail\nexec ");
        command.append(quote(Path.of(System.getProperty("java.home"), "bin", "java").toString()))
                .append(" -cp ")
                .append(quote(System.getProperty("java.class.path")))
                .append(' ')
                .append(FaultProxyDriverMain.class.getName())
                .append(" --target ")
                .append(quote(ConformanceKitTest.resolveLoopbackBundle().toString()));
        for (String arg : args) {
            command.append(' ').append(quote(arg));
        }
        command.append(" \"$@\"\n");
        Path runSh = bin.resolve("run.sh");
        Files.writeString(runSh, command);
        Files.setPosixFilePermissions(runSh, PosixFilePermissions.fromString("rwxr-xr-x"));
        return bundle;
    }

    private static List<String> faultArgs(List<String> options, List<String> faults) {
        List<String> args = new ArrayList<>(options);
        for (String fault : faults) {
            args.add("--fault");
            args.add(fault);
        }
        return args;
    }

    private static String quote(String value) {
        return "'" + value.replace("'", "'\\''") + "'";
    }
}
