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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * Cross-SDK clause traceability verification: parses every {@code PROTO-*} and {@code SEM-*} clause
 * from {@code docs/reference/driver-protocol.md} and {@code
 * docs/reference/driver-protocol-semantics.md} and checks that every clause is actually executed
 * and passed by {@code framework/conformance} against the loopback bundle, or explicitly exempted
 * with a reasoned unit test present in {@code sdk/java}, {@code sdk/rust}, and {@code sdk/go}.
 */
class ClauseTraceabilityTest {
    private static final Pattern CLAUSE_PATTERN =
            Pattern.compile("\\b(?:SEM|PROTO)-[A-Z]+-[0-9]+\\b");

    private static final Map<String, String> CONFORMANCE_EXEMPTIONS =
            Map.of(
                    "SEM-LAT-10",
                    "Partition telemetry is disabled on loopback (partitionTelemetry=false);"
                            + " exercised in broker mode when supported and unit-tested in all 3 SDKs",
                    "SEM-STAT-06",
                    "Unhandled callback/producer exception latching is verified by unit tests"
                            + " in sdk/java, sdk/rust, and sdk/go",
                    "SEM-RATE-02",
                    "Half-up nanosecond interval rounding is below the resolution of observable send"
                            + " rates; verified by unit tests in sdk/java, sdk/rust, and sdk/go",
                    "SEM-RATE-03",
                    "Lazy compare-and-set schedule anchoring is internal to the limiter; verified by"
                            + " unit tests in sdk/java, sdk/rust, and sdk/go",
                    "PROTO-LAUNCH-05",
                    "A port file written directly is indistinguishable from a rename once polled;"
                            + " unit tests in sdk/java, sdk/rust, and sdk/go check that publishing replaces"
                            + " the file identity, which an in-place write keeps",
                    "SEM-VER-07",
                    "The 65_536-entry window boundary and eviction need far more messages than a short"
                            + " scenario sends; verified by window vectors in sdk/java, sdk/rust, and sdk/go");

    private static Path resolveRepoFile(String relativePath) throws IOException {
        Path dir = Path.of("").toAbsolutePath();
        while (dir != null) {
            Path candidate = dir.resolve(relativePath);
            if (Files.exists(candidate)) {
                return candidate;
            }
            dir = dir.getParent();
        }
        throw new IOException("Cannot locate repo file: " + relativePath);
    }

    private static Set<String> loadDefinedClauses() throws IOException {
        Set<String> clauses = new TreeSet<>();
        for (String doc :
                List.of(
                        "docs/reference/driver-protocol.md", "docs/reference/driver-protocol-semantics.md")) {
            String content = Files.readString(resolveRepoFile(doc));
            Matcher matcher = CLAUSE_PATTERN.matcher(content);
            while (matcher.find()) {
                clauses.add(matcher.group());
            }
        }
        return clauses;
    }

    private static Set<String> scanClauses(Path root, String extension, String... excludedFileNames)
            throws IOException {
        Set<String> excluded = Set.of(excludedFileNames);
        Set<String> found = new TreeSet<>();
        try (Stream<Path> stream = Files.walk(root)) {
            for (Path file :
                    stream
                            .filter(Files::isRegularFile)
                            .filter(p -> p.getFileName().toString().endsWith(extension))
                            .filter(p -> !excluded.contains(p.getFileName().toString()))
                            .toList()) {
                Matcher matcher = CLAUSE_PATTERN.matcher(Files.readString(file));
                while (matcher.find()) {
                    found.add(matcher.group());
                }
            }
        }
        return found;
    }

    @Test
    void everyClauseIsCoveredInConformanceOrExemptWithUnitTestsInAllThreeSdks() throws IOException {
        Set<String> defined = loadDefinedClauses();
        assertThat(defined).isNotEmpty();

        Path loopbackBundle = resolveRepoFile("sdk/java/loopback/target/omb-plugin");
        ConformanceReport report = new ConformanceKit().runLoopback(loopbackBundle);
        assertThat(report.passed()).as(report::formatSummary).isTrue();
        Set<String> conformanceCovered = new TreeSet<>();
        for (CheckResult check : report.checks()) {
            assertThat(check.passed()).as("Check %s", check.id()).isTrue();
            conformanceCovered.addAll(check.clauses());
        }

        Set<String> unknownConformance = new TreeSet<>(conformanceCovered);
        unknownConformance.removeAll(defined);
        assertThat(unknownConformance).as("Conformance cites unknown clause IDs").isEmpty();

        Set<String> unknownExemptions = new TreeSet<>(CONFORMANCE_EXEMPTIONS.keySet());
        unknownExemptions.removeAll(defined);
        assertThat(unknownExemptions)
                .as("CONFORMANCE_EXEMPTIONS contains unknown clause IDs")
                .isEmpty();

        Set<String> redundantExemptions = new TreeSet<>(CONFORMANCE_EXEMPTIONS.keySet());
        redundantExemptions.retainAll(conformanceCovered);
        assertThat(redundantExemptions)
                .as("Exempted clauses already covered in framework/conformance")
                .isEmpty();

        Set<String> uncovered = new TreeSet<>();
        for (String clause : defined) {
            String exemption = CONFORMANCE_EXEMPTIONS.get(clause);
            if (!conformanceCovered.contains(clause) && (exemption == null || exemption.isBlank())) {
                uncovered.add(clause);
            }
        }
        assertThat(uncovered)
                .as("Clauses with neither a check in framework/conformance nor an explicit exemption")
                .isEmpty();

        // Verify every exempted clause has unit tests naming its ID in sdk/java, sdk/rust, and sdk/go
        Set<String> javaUnitClauses =
                scanClauses(
                        resolveRepoFile("sdk/java/sdk-java/src/test/java"),
                        ".java",
                        "SemanticsClauseCoverageTest.java");
        Set<String> rustUnitClauses =
                scanClauses(resolveRepoFile("sdk/rust/tests"), ".rs", "clause_coverage.rs");
        Set<String> goUnitClauses =
                scanClauses(resolveRepoFile("sdk/go"), "_test.go", "clause_coverage_test.go");

        Map<String, List<String>> missingInSdks = new HashMap<>();
        for (String exempted : CONFORMANCE_EXEMPTIONS.keySet()) {
            if (!javaUnitClauses.contains(exempted)) {
                missingInSdks.computeIfAbsent("sdk/java", _ -> new java.util.ArrayList<>()).add(exempted);
            }
            if (!rustUnitClauses.contains(exempted)) {
                missingInSdks.computeIfAbsent("sdk/rust", _ -> new java.util.ArrayList<>()).add(exempted);
            }
            if (!goUnitClauses.contains(exempted)) {
                missingInSdks.computeIfAbsent("sdk/go", _ -> new java.util.ArrayList<>()).add(exempted);
            }
        }
        assertThat(missingInSdks)
                .as("Exempted clauses missing unit tests in sdk/java, sdk/rust, or sdk/go")
                .isEmpty();

        // Also cross-check full sdk/rust and sdk/go clause test coverage
        Set<String> missingRust = new TreeSet<>(defined);
        missingRust.removeAll(rustUnitClauses);
        assertThat(missingRust).as("Clauses missing from sdk/rust/tests").isEmpty();

        Set<String> missingGo = new TreeSet<>(defined);
        missingGo.removeAll(goUnitClauses);
        assertThat(missingGo).as("Clauses missing from sdk/go tests").isEmpty();
    }
}
