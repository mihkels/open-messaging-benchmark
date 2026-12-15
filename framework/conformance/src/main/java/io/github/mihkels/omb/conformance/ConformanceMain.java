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
import java.nio.file.Path;
import org.jspecify.annotations.Nullable;

/**
 * CLI entry point for running the Open Messaging Benchmark driver conformance kit against a {@code
 * descriptorVersion: 2} driver bundle.
 */
public final class ConformanceMain {
    private static final int EXIT_PASS = 0;
    private static final int EXIT_FAIL = 1;
    private static final int EXIT_USAGE = 2;

    static final class Arguments {
        @Parameter(
                names = "--bundle",
                description = "Path to the descriptorVersion 2 driver bundle directory",
                required = true)
        @Nullable Path bundle;

        @Parameter(
                names = "--driver-config",
                description = "Optional driver YAML for broker mode; omit for loopback mode")
        @Nullable Path driverConfig;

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
     * @param args command-line flags ({@code --bundle <dir> [--driver-config <yaml>]})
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
        if (parsed.help || parsed.bundle == null) {
            jc.usage();
            return parsed.help ? EXIT_PASS : EXIT_USAGE;
        }

        ConformanceKit kit = new ConformanceKit();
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
}
