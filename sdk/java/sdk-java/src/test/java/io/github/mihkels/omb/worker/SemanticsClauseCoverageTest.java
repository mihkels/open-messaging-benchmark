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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * Verifies that every normative {@code SEM-*} and {@code PROTO-*} clause defined in {@code
 * docs/reference/driver-protocol-semantics.md} and {@code docs/reference/driver-protocol.md} is
 * either cited by a test in {@code sdk/java/sdk-java/src/test/java} or explicitly accounted for in
 * {@link #EXEMPTIONS} for child-process/bundle conformance coverage.
 */
class SemanticsClauseCoverageTest {
    private static final Pattern CLAUSE_PATTERN =
            Pattern.compile("\\b(?:SEM|PROTO)-[A-Z]+-[0-9]+\\b");

    // Only a comment directly above a test method cites a clause, so a mention elsewhere or one left
    // behind by a deleted test does not count. Whether the test proves the clause is up to review.
    private static final Pattern TEST_COMMENT =
            Pattern.compile(
                    "((?:^[ \\t]*//.*\\R)+)[ \\t]*@(?:Test|ParameterizedTest)\\b", Pattern.MULTILINE);

    /**
     * Clauses not unit-tested inside {@code sdk-java} because they govern spawned child-process
     * launch/bundle boundaries or end-to-end loopback wire capture verified by the {@code
     * conformance} module.
     */
    private static final Map<String, String> EXEMPTIONS =
            Map.of(
                    "SEM-MSG-01",
                    "NO_KEY absence verified via loopback captureFile in conformance (#633)",
                    "PROTO-LAUNCH-04",
                    "127.0.0.1 ephemeral port bind verified via child process in conformance (#633)",
                    "PROTO-LAUNCH-05",
                    "Atomic port-file temp+rename handshake verified via child process in conformance (#633)",
                    "PROTO-LAUNCH-06",
                    "Stdin EOF clean exit status 0 verified via child process in conformance (#633)");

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

    private static Path resolveJavaTestsDir() {
        Path fromModule = Path.of("src", "test", "java");
        return Files.exists(fromModule)
                ? fromModule
                : Path.of("sdk", "java", "sdk-java", "src", "test", "java");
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

    private static Map<String, Set<Path>> scanTestCitations() throws IOException {
        Path testsRoot = resolveJavaTestsDir();
        Map<String, Set<Path>> citations = new HashMap<>();
        try (Stream<Path> paths = Files.walk(testsRoot)) {
            List<Path> javaFiles =
                    paths
                            .filter(p -> p.toString().endsWith(".java"))
                            .filter(p -> !p.getFileName().toString().equals("SemanticsClauseCoverageTest.java"))
                            .toList();
            for (Path file : javaFiles) {
                String content = Files.readString(file);
                Matcher comments = TEST_COMMENT.matcher(content);
                while (comments.find()) {
                    Matcher matcher = CLAUSE_PATTERN.matcher(comments.group(1));
                    while (matcher.find()) {
                        citations.computeIfAbsent(matcher.group(), k -> new HashSet<>()).add(file);
                    }
                }
            }
        }
        return citations;
    }

    @Test
    void everyDefinedClauseIsCitedByTestsOrExplicitlyExempt() throws IOException {
        Set<String> defined = loadDefinedClauses();
        Map<String, Set<Path>> cited = scanTestCitations();

        assertThat(defined).isNotEmpty();

        Set<String> uncovered = new TreeSet<>();
        for (String clause : defined) {
            boolean hasCitation = cited.containsKey(clause);
            String exemption = EXEMPTIONS.get(clause);
            if (!hasCitation && (exemption == null || exemption.isBlank())) {
                uncovered.add(clause);
            }
        }
        assertThat(uncovered)
                .as("Clauses neither cited in sdk-java tests nor documented in EXEMPTIONS")
                .isEmpty();

        Set<String> unknownCitations = new TreeSet<>(cited.keySet());
        unknownCitations.removeAll(defined);
        assertThat(unknownCitations)
                .as("Cited clause IDs that do not exist in reference docs")
                .isEmpty();

        Set<String> unknownExemptions = new TreeSet<>(EXEMPTIONS.keySet());
        unknownExemptions.removeAll(defined);
        assertThat(unknownExemptions)
                .as("Exempted clause IDs that do not exist in reference docs")
                .isEmpty();

        Set<String> redundantExemptions = new TreeSet<>(EXEMPTIONS.keySet());
        redundantExemptions.retainAll(cited.keySet());
        assertThat(redundantExemptions)
                .as("Exempted clause IDs that are already cited in sdk-java tests")
                .isEmpty();
    }
}
