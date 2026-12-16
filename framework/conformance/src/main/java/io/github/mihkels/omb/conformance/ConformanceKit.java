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
import io.github.mihkels.omb.worker.commands.DriverCapabilities;
import io.github.mihkels.omb.worker.commands.DriverInfo;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.jspecify.annotations.Nullable;

/**
 * Public Java API for running protocol and semantics conformance suites against any {@code
 * descriptorVersion: 2} driver plugin bundle.
 */
public final class ConformanceKit {
    private final ProtocolResponseValidator validator;

    /** Creates a conformance kit using the bundled {@code driver-protocol.yaml} OpenAPI spec. */
    public ConformanceKit() {
        this(ProtocolResponseValidator.bundled());
    }

    /**
     * Creates a conformance kit with an explicit OpenAPI response validator.
     *
     * @param validator response validator
     */
    public ConformanceKit(ProtocolResponseValidator validator) {
        this.validator = validator;
    }

    /**
     * Runs the full loopback conformance suite (protocol layer + full loopback semantics layer)
     * against a loopback driver bundle.
     *
     * @param bundleDirectory path to the {@code descriptorVersion: 2} bundle directory
     * @return aggregated conformance report
     */
    public ConformanceReport runLoopback(Path bundleDirectory) {
        PluginBundle bundle = PluginBundle.load(bundleDirectory);
        String defaultYaml = loopbackYaml(bundle, "mode: sync\n");

        ProtocolSuite.ProtocolOutcome protocol =
                new ProtocolSuite(validator).run(bundle, defaultYaml, true);
        List<CheckResult> all = new ArrayList<>(protocol.checks());
        all.addAll(new SemanticsSuite(validator).runLoopback(bundle));
        return new ConformanceReport("loopback", bundle.directory(), protocol.postInitInfo(), all);
    }

    static String loopbackYaml(PluginBundle bundle, String extraYaml) {
        StringBuilder yaml = new StringBuilder();
        yaml.append("driver: ").append(bundle.id()).append('\n');
        // Non-Java SDKs ignore driverClass (loopback spec), so always send it for the Java SDK
        yaml.append("driverClass: io.github.mihkels.omb.loopback.LoopbackBenchmarkDriver\n");
        yaml.append(extraYaml);
        if (!extraYaml.endsWith("\n")) {
            yaml.append('\n');
        }
        return yaml.toString();
    }

    /**
     * Runs the broker-mode conformance suite (protocol layer + capability enforcement +
     * verifyDelivery smoke + pause/resume + rate/drain + SIGSTOP stall check) against a driver bundle
     * and configuration file.
     *
     * @param bundleDirectory path to the {@code descriptorVersion: 2} bundle directory
     * @param driverConfigPath path to the driver configuration YAML
     * @return aggregated conformance report
     */
    public ConformanceReport runBroker(Path bundleDirectory, Path driverConfigPath) {
        PluginBundle bundle = PluginBundle.load(bundleDirectory);
        String driverYaml;
        try {
            driverYaml = Files.readString(driverConfigPath);
        } catch (IOException e) {
            return new ConformanceReport(
                    "broker",
                    bundle.directory(),
                    null,
                    List.of(
                            CheckResult.fail(
                                    "broker-config-read",
                                    "Read driver configuration YAML",
                                    List.of("PROTO-HTTP-04"),
                                    e.getMessage() == null ? e.toString() : e.getMessage())));
        }

        ProtocolSuite.ProtocolOutcome protocol =
                new ProtocolSuite(validator).run(bundle, driverYaml, false);
        DriverInfo info = protocol.postInitInfo();
        @Nullable DriverCapabilities capabilities = info == null ? null : info.capabilities();

        List<CheckResult> all = new ArrayList<>(protocol.checks());
        all.addAll(new SemanticsSuite(validator).runBroker(bundle, driverConfigPath, capabilities));
        return new ConformanceReport("broker", bundle.directory(), info, all);
    }

    /**
     * Runs the cross-SDK comparison matrix using default options (3 repetitions, strict mode, default
     * tolerances, all 6 scenarios).
     *
     * @param baselineBundle baseline driver bundle directory (Java reference)
     * @param candidateBundle candidate driver bundle directory
     * @return aggregated cross-SDK comparison report
     */
    public CrossSdkReport compare(Path baselineBundle, Path candidateBundle) {
        return compare(baselineBundle, candidateBundle, CrossSdkComparison.Options.defaults());
    }

    /**
     * Runs the cross-SDK comparison matrix with explicit options.
     *
     * @param baselineBundle baseline driver bundle directory (Java reference)
     * @param candidateBundle candidate driver bundle directory
     * @param options comparison options
     * @return aggregated cross-SDK comparison report
     */
    public CrossSdkReport compare(
            Path baselineBundle, Path candidateBundle, CrossSdkComparison.Options options) {
        return new CrossSdkComparison(validator).compare(baselineBundle, candidateBundle, options);
    }
}
