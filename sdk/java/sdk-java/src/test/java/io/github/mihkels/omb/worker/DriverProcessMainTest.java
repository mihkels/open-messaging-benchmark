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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.micrometer.core.instrument.Tags;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class DriverProcessMainTest {

    // PROTO-LAUNCH-02: accepts repeated --tag key=value arguments
    @Test
    void parsesTagArguments() {
        assertThat(DriverProcessMain.commonTags(List.of("run_id=r-1", "driver=Kafka", "empty=")))
                .isEqualTo(Tags.of("run_id", "r-1", "driver", "Kafka", "empty", ""));
    }

    // PROTO-LAUNCH-01: a missing or repeated --port-file or --token-file exits with status 2
    @ParameterizedTest
    @ValueSource(
            strings = {
                "--port-file p",
                "--token-file t",
                "--port-file p --token-file",
                "--port-file p --token-file t --port-file q",
                "--port-file p --token-file t --token-file u",
                "--port-file p --token-file t --tag novalue"
            })
    void exitsWithStatus2OnInvalidLaunchFlags(String flags) throws Exception {
        List<String> command =
                new ArrayList<>(
                        List.of(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "-cp",
                                System.getProperty(
                                        "surefire.test.class.path", System.getProperty("java.class.path")),
                                DriverProcessMain.class.getName()));
        command.addAll(List.of(flags.split(" ")));
        Process process =
                new ProcessBuilder(command)
                        .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                        .redirectError(ProcessBuilder.Redirect.DISCARD)
                        .start();
        try {
            assertThat(process.waitFor(30, TimeUnit.SECONDS)).isTrue();
            assertThat(process.exitValue()).isEqualTo(2);
        } finally {
            process.destroyForcibly();
        }
    }

    // PROTO-LAUNCH-05 end to end: the launched process publishes a complete port and leaves no temp
    // sibling; publishesThePortByRenamingATempFileOntoIt pins the rename itself
    @Test
    void publishesThePortFileAtomically(@TempDir Path dir) throws Exception {
        Path portFile = dir.resolve("port");
        Path tokenFile = dir.resolve("token");
        Files.writeString(tokenFile, "test-token\n");
        Process process =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "-cp",
                                System.getProperty(
                                        "surefire.test.class.path", System.getProperty("java.class.path")),
                                DriverProcessMain.class.getName(),
                                "--port-file",
                                portFile.toString(),
                                "--token-file",
                                tokenFile.toString())
                        .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                        .redirectError(ProcessBuilder.Redirect.DISCARD)
                        .start();
        try {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
            String content = null;
            // Polls without pausing so a direct, non-atomic write would be seen empty or partial
            while (content == null && process.isAlive() && System.nanoTime() < deadline) {
                try {
                    content = Files.readString(portFile, StandardCharsets.US_ASCII);
                } catch (NoSuchFileException _) {
                    // Not published yet
                }
            }
            assertThat(content).isNotNull().matches("[1-9][0-9]{0,4}");
            assertThat(Integer.parseInt(content)).isBetween(1, 65535);
            try (Stream<Path> files = Files.list(dir)) {
                assertThat(files.map(p -> p.getFileName().toString())).containsExactly("port");
            }
        } finally {
            process.destroyForcibly();
        }
    }

    // PROTO-LAUNCH-05, deterministically: a rename replaces the file a reader may hold with a new
    // one, while a direct write rewrites the same file in place, where a reader can see it partial
    @Test
    void publishesThePortByRenamingATempFileOntoIt(@TempDir Path dir) throws Exception {
        Path portFile = dir.resolve("port");
        DriverProcessMain.publishPort(portFile, 8080);
        assertThat(portFile).hasContent("8080");
        try (Stream<Path> files = Files.list(dir)) {
            assertThat(files.map(p -> p.getFileName().toString())).containsExactly("port");
        }

        Object before = fileKey(portFile);
        DriverProcessMain.publishPort(portFile, 9090);
        assertThat(portFile).hasContent("9090");
        assertThat(fileKey(portFile)).isNotEqualTo(before);

        // Negative case: an in-place write keeps the file identity this test rejects
        Object direct = fileKey(portFile);
        Files.writeString(portFile, "7070", StandardCharsets.US_ASCII);
        assertThat(fileKey(portFile)).isEqualTo(direct);
    }

    private static Object fileKey(Path path) throws IOException {
        Object key = Files.readAttributes(path, BasicFileAttributes.class).fileKey();
        assumeTrue(key != null, "file system exposes no file identity");
        return key;
    }

    @Test
    void parsesTheLaunchFlagsAndIgnoresUnknownOnes() {
        DriverProcessMain.Arguments arguments =
                DriverProcessMain.parse(
                        "--unknown", "--token-file", "t", "--tag", "run_id=r-1", "--port-file", "p");
        assertThat(arguments)
                .isEqualTo(
                        new DriverProcessMain.Arguments(Path.of("p"), Path.of("t"), Tags.of("run_id", "r-1")));
    }

    @Test
    void rejectsTagsWithoutKey() {
        List<String> withoutKey = List.of("=value");
        List<String> withoutSeparator = List.of("novalue");
        assertThatThrownBy(() -> DriverProcessMain.commonTags(withoutKey))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> DriverProcessMain.commonTags(withoutSeparator))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
