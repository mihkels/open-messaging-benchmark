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

import com.beust.jcommander.JCommander;
import com.beust.jcommander.Parameter;
import com.beust.jcommander.ParameterException;
import io.github.mihkels.omb.plugin.PluginException;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import org.jspecify.annotations.Nullable;

/**
 * CLI entry point for running the Open Messaging Benchmark driver conformance kit against a {@code
 * descriptorVersion: 2} driver bundle, or comparing two bundles in cross-SDK mode.
 */
public final class ConformanceMain {
    private static final int EXIT_PASS = 0;
    private static final int EXIT_FAIL = 1;
    private static final int EXIT_USAGE = 2;

    static final class Arguments {
        @Parameter(
                names = "--bundle",
                description = "Path to the descriptorVersion 2 driver bundle directory")
        @Nullable Path bundle;

        @Parameter(
                names = "--driver-config",
                description = "Optional driver YAML for broker mode; omit for loopback mode")
        @Nullable Path driverConfig;

        @Parameter(
                names = "--compare",
                description = "Run cross-SDK comparison mode between baseline and candidate bundles")
        boolean compare;

        @Parameter(
                names = "--baseline-bundle",
                description = "Baseline driver bundle directory for --compare (Java loopback)")
        @Nullable Path baselineBundle;

        @Parameter(
                names = "--candidate-bundle",
                description = "Candidate driver bundle directory for --compare")
        @Nullable Path candidateBundle;

        @Parameter(
                names = "--repetitions",
                description = "Repetitions per scenario for --compare (median is compared)")
        int repetitions = CrossSdkComparison.DEFAULT_REPETITIONS;

        @Parameter(
                names = "--report-only",
                description = "Exit 0 even when --compare reports tolerance violations")
        boolean reportOnly;

        @Parameter(names = "--output", description = "Optional JSON report output path for --compare")
        @Nullable Path output;

        @Parameter(
                names = "--baseline-driver-config",
                description = "Optional driver YAML override for the baseline bundle in --compare")
        @Nullable Path baselineDriverConfig;

        @Parameter(
                names = "--candidate-driver-config",
                description = "Optional driver YAML override for the candidate bundle in --compare")
        @Nullable Path candidateDriverConfig;

        @Parameter(
                names = "--scenarios",
                description = "Optional comma-separated scenario IDs for --compare")
        @Nullable String scenarios;

        @Parameter(
                names = {"-h", "--help"},
                help = true,
                description = "Show usage")
        boolean help;
    }

    private ConformanceMain() {}

    /**
     * CLI main entry point.
     *
     * @param args command-line flags
     */
    public static void main(String[] args) {
        System.exit(execute(args));
    }

    static int execute(String... args) {
        Arguments parsed = new Arguments();
        JCommander jc = JCommander.newBuilder().addObject(parsed).build();
        jc.setProgramName("omb-conformance");
        try {
            jc.parse(args);
        } catch (ParameterException e) {
            System.err.println(e.getMessage());
            jc.usage();
            return EXIT_USAGE;
        }
        if (parsed.help) {
            jc.usage();
            return EXIT_PASS;
        }

        ConformanceKit kit = new ConformanceKit();
        if (parsed.compare) {
            return executeCompare(jc, parsed, kit);
        }

        if (parsed.bundle == null
                || parsed.baselineBundle != null
                || parsed.candidateBundle != null
                || parsed.reportOnly
                || parsed.output != null
                || parsed.baselineDriverConfig != null
                || parsed.candidateDriverConfig != null
                || parsed.scenarios != null) {
            jc.usage();
            return EXIT_USAGE;
        }

        ConformanceReport report;
        try {
            report =
                    parsed.driverConfig == null
                            ? kit.runLoopback(parsed.bundle)
                            : kit.runBroker(parsed.bundle, parsed.driverConfig);
        } catch (PluginException e) {
            System.err.println(e.getMessage());
            return EXIT_USAGE;
        }
        System.out.println(report.formatSummary());
        return report.passed() ? EXIT_PASS : EXIT_FAIL;
    }

    private static int executeCompare(JCommander jc, Arguments parsed, ConformanceKit kit) {
        if (parsed.bundle != null
                || parsed.driverConfig != null
                || parsed.baselineBundle == null
                || parsed.candidateBundle == null
                || parsed.repetitions < 1) {
            jc.usage();
            return EXIT_USAGE;
        }

        List<CrossSdkScenario> scenarios;
        try {
            scenarios = parseScenarios(parsed.scenarios);
        } catch (IllegalArgumentException e) {
            System.err.println(e.getMessage());
            jc.usage();
            return EXIT_USAGE;
        }

        CrossSdkComparison.Options options =
                new CrossSdkComparison.Options(
                        parsed.repetitions,
                        parsed.reportOnly,
                        parsed.baselineDriverConfig,
                        parsed.candidateDriverConfig,
                        CrossSdkReport.TolerancePolicy.defaults(),
                        scenarios);
        CrossSdkReport report;
        try {
            report = kit.compare(parsed.baselineBundle, parsed.candidateBundle, options);
        } catch (PluginException | IllegalArgumentException e) {
            System.err.println(e.getMessage());
            return EXIT_USAGE;
        }
        System.out.println(report.formatSummary());
        if (parsed.output != null) {
            try {
                report.writeJson(parsed.output);
            } catch (IOException e) {
                System.err.println("Failed to write JSON report: " + e.getMessage());
                return EXIT_FAIL;
            }
        }
        return (parsed.reportOnly || report.passed()) ? EXIT_PASS : EXIT_FAIL;
    }

    private static List<CrossSdkScenario> parseScenarios(@Nullable String raw) {
        if (raw == null || raw.isBlank()) {
            return List.of(CrossSdkScenario.values());
        }
        String[] parts = raw.split(",", -1);
        List<CrossSdkScenario> selected = new java.util.ArrayList<>(parts.length);
        for (String part : parts) {
            String trimmed = part.trim();
            if (!trimmed.isEmpty()) {
                selected.add(CrossSdkScenario.fromId(trimmed));
            }
        }
        if (selected.isEmpty()) {
            throw new IllegalArgumentException("--scenarios must name at least one scenario");
        }
        return selected;
    }
}
