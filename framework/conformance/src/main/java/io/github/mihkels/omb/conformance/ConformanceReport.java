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

import io.github.mihkels.omb.worker.commands.DriverInfo;
import java.nio.file.Path;
import java.util.List;
import java.util.StringJoiner;
import org.jspecify.annotations.Nullable;

/**
 * Aggregated report produced by {@link ConformanceKit}.
 *
 * @param mode execution mode ({@code "loopback"} or {@code "broker"})
 * @param bundleDirectory driver bundle directory tested
 * @param info post-init {@code GET /info} metadata, if obtained
 * @param checks individual check outcomes in execution order
 */
public record ConformanceReport(
        String mode, Path bundleDirectory, @Nullable DriverInfo info, List<CheckResult> checks) {

    public ConformanceReport {
        checks = List.copyOf(checks);
    }

    /**
     * Whether every check in the suite passed.
     *
     * @return {@code true} if all checks passed and at least one check ran
     */
    public boolean passed() {
        return !checks.isEmpty() && checks.stream().allMatch(CheckResult::passed);
    }

    /**
     * Returns only the checks that failed.
     *
     * @return failed checks
     */
    public List<CheckResult> failedChecks() {
        return checks.stream().filter(check -> !check.passed()).toList();
    }

    /**
     * Formats a concise multi-line report listing pass/fail outcomes, cited clause IDs, and failure
     * details.
     *
     * @return formatted report string
     */
    public String formatSummary() {
        StringJoiner out = new StringJoiner(System.lineSeparator());
        long passedCount = checks.stream().filter(CheckResult::passed).count();
        out.add(
                "Conformance report ["
                        + mode
                        + "] bundle="
                        + bundleDirectory
                        + " passed="
                        + passedCount
                        + "/"
                        + checks.size());
        if (info != null) {
            out.add(
                    "Driver info: sdk="
                            + info.sdk().language()
                            + "/"
                            + info.sdk().version()
                            + " runtime="
                            + info.runtime()
                            + " client="
                            + info.client());
        }
        for (CheckResult check : checks) {
            String status = check.passed() ? "PASS" : "FAIL";
            String clauses = String.join(", ", check.clauses());
            out.add(
                    "  ["
                            + status
                            + "] "
                            + check.id()
                            + " ("
                            + check.name()
                            + ") ["
                            + clauses
                            + "]"
                            + (check.passed() ? "" : ": " + check.detail()));
        }
        return out.toString();
    }
}
