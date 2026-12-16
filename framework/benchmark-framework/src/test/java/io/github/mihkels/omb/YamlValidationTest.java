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
package io.github.mihkels.omb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/** Loads workload and driver files through the schema checks the CLI applies. */
class YamlValidationTest {
    private static final Path ROOT = Path.of("..", "..");

    @TempDir Path directory;

    static Stream<Path> bundledWorkloads() throws IOException {
        return yamlFiles("workloads", "e2e-tests/compose/workloads");
    }

    static Stream<Path> bundledDrivers() throws IOException {
        List<String> directories;
        try (Stream<Path> modules = Files.walk(ROOT.resolve("drivers"), 3)) {
            directories =
                    modules
                            .filter(Files::isDirectory)
                            .filter(path -> path.getFileName().toString().equals("configuration"))
                            .map(path -> ROOT.relativize(path).toString())
                            .toList();
        }
        return Stream.concat(
                yamlFiles(directories.toArray(String[]::new)),
                yamlFiles("examples/quickstart/drivers", "e2e-tests/compose/drivers"));
    }

    @ParameterizedTest
    @MethodSource("bundledWorkloads")
    void bundledWorkloadPassesTheSchemaAndValidation(Path workload) {
        assertThat(Benchmark.readWorkloads(List.of(workload.toString()))).hasSize(1);
    }

    @ParameterizedTest
    @MethodSource("bundledDrivers")
    void bundledDriverConfigurationPassesTheSchema(Path driver) {
        assertThat(Benchmark.readDriverConfig(driver.toString())).containsKeys("name", "driver");
    }

    @Test
    void bundledFilesAreFound() throws IOException {
        assertThat(bundledWorkloads()).hasSizeGreaterThan(100);
        assertThat(bundledDrivers()).hasSizeGreaterThan(30);
    }

    @Test
    void everyJavaDriverHasNamedExamplesSelectingItsBundle() throws IOException {
        try (Stream<Path> modules = Files.list(ROOT.resolve("drivers/java"))) {
            for (Path module :
                    modules.filter(path -> Files.isRegularFile(path.resolve("pom.xml"))).toList()) {
                String driver = module.getFileName().toString();
                try (Stream<Path> files = Files.list(module.resolve("configuration"))) {
                    List<Path> examples = files.filter(path -> path.toString().endsWith(".yaml")).toList();
                    assertThat(examples).as("examples for %s", driver).isNotEmpty();
                    for (Path example : examples) {
                        assertThat(example.getFileName().toString())
                                .matches(java.util.regex.Pattern.quote(driver) + "(-[a-z0-9-]+)?\\.yaml");
                        assertThat(Benchmark.readDriverConfig(example.toString()))
                                .containsEntry("driver", driver);
                    }
                }
            }
        }
    }

    @Test
    void unknownWorkloadKeyIsRejected() throws IOException {
        assertRejected(
                WorkloadYaml.minimal("typo") + "producerRat: 1000\n",
                "property 'producerRat' is not defined in the schema");
    }

    @Test
    void unknownNestedWorkloadKeyIsRejected() throws IOException {
        assertRejected(
                WorkloadYaml.minimal("nested") + "thresholds:\n  maxLatency: 5\n",
                "property 'maxLatency' is not defined in the schema");
    }

    @Test
    void missingCountIsRejected() throws IOException {
        assertRejected(
                WorkloadYaml.minimal("missing").replace("topics: 1\n", ""),
                "required property 'topics' not found");
    }

    @Test
    void zeroCountIsRejected() throws IOException {
        assertRejected(
                WorkloadYaml.minimal("zero").replace("producersPerTopic: 1", "producersPerTopic: 0"),
                "must have a minimum value of 1");
    }

    @Test
    void fixedRateWorkloadWithoutADurationIsRejected() throws IOException {
        assertRejected(
                WorkloadYaml.minimal("endless").replace("testDurationMinutes: 1\n", ""),
                "required property 'testDurationMinutes' not found");
    }

    @Test
    void stagedWorkloadNeedsNoRateOrDuration() throws IOException {
        Path file =
                write(
                        "staged",
                        "name: staged\n"
                                + WorkloadYaml.COUNTS
                                + "messageSize: 1024\nstages:\n  - durationMinutes: 1\n    targetRate: 100\n");

        List<String> paths = List.of(file.toString());

        assertThatNoException().isThrownBy(() -> Benchmark.readWorkloads(paths));
    }

    @Test
    void sizeDistributionWorkloadNeedsNoMessageSize() throws IOException {
        Path file =
                write(
                        "distribution",
                        "name: distribution\n"
                                + WorkloadYaml.COUNTS
                                + "producerRate: 100\ntestDurationMinutes: 1\n"
                                + "messageSizeDistribution:\n  \"256-1024\": 1\n");

        List<String> paths = List.of(file.toString());

        assertThatNoException().isThrownBy(() -> Benchmark.readWorkloads(paths));
    }

    @Test
    void driverConfigurationRequiresDriver() throws IOException {
        String missing = write("driver-missing", "name: fixture\nbrokerUrl: localhost\n").toString();

        assertThatThrownBy(() -> Benchmark.readDriverConfig(missing))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Invalid driver configuration " + missing)
                .hasMessageContaining("driver");

        String classOnly =
                write("driver-class-only", "name: fixture\ndriverClass: com.example.Driver\n").toString();
        assertThatThrownBy(() -> Benchmark.readDriverConfig(classOnly))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Invalid driver configuration " + classOnly)
                .hasMessageContaining("descriptor v2 requires 'driver: <bundle-id>'");

        String blank = write("driver-blank", "name: fixture\ndriver: \"   \"\n").toString();
        assertThatThrownBy(() -> Benchmark.readDriverConfig(blank))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid driver configuration " + blank + ": driver must not be blank");

        String v2Only = write("driver-v2", "name: fixture\ndriver: kafka\n").toString();
        assertThat(Benchmark.readDriverConfig(v2Only)).containsEntry("driver", "kafka");

        String both =
                write("driver-both", "name: fixture\ndriver: kafka\ndriverClass: com.example.Driver\n")
                        .toString();
        assertThat(Benchmark.readDriverConfig(both))
                .containsEntry("driver", "kafka")
                .containsEntry("driverClass", "com.example.Driver");
    }

    private void assertRejected(String yaml, String violation) throws IOException {
        Path file = write("workload", yaml);
        List<String> paths = List.of(file.toString());

        assertThatThrownBy(() -> Benchmark.readWorkloads(paths))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("Invalid workload " + file + ": ")
                .hasMessageContaining(violation);
    }

    private Path write(String name, String yaml) throws IOException {
        return Files.writeString(directory.resolve(name + ".yaml"), yaml);
    }

    private static Stream<Path> yamlFiles(String... directories) throws IOException {
        Stream.Builder<Path> files = Stream.builder();
        for (String directory : directories) {
            // walk: workloads/ groups its files in subfolders
            try (Stream<Path> listing = Files.walk(ROOT.resolve(directory))) {
                listing.filter(path -> path.toString().endsWith(".yaml")).sorted().forEach(files);
            }
        }
        return files.build();
    }
}
