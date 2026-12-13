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

import io.micrometer.core.instrument.Tags;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class DriverProcessMainTest {

    // PROTO-LAUNCH-02: accepts repeated --tag key=value arguments
    @Test
    void parsesTagArguments() {
        assertThat(DriverProcessMain.commonTags(List.of("run_id=r-1", "driver=Kafka", "empty=")))
                .isEqualTo(Tags.of("run_id", "r-1", "driver", "Kafka", "empty", ""));
    }

    @ParameterizedTest
    @CsvSource({
        "org.apache.kafka.automatic.config.providers, none",
        "org.apache.commons.configuration2.interpol.ConfigurationInterpolator.defaultPrefixLookups, ''"
    })
    void disablesConfigFileLookupsUnlessTheOperatorSetThem(String key, String disabled) {
        String before = System.getProperty(key);
        try {
            System.clearProperty(key);
            DriverProcessMain.disableConfigFileLookups();
            assertThat(System.getProperty(key)).isEqualTo(disabled);

            System.setProperty(key, "OPERATOR_CHOICE");
            DriverProcessMain.disableConfigFileLookups();
            assertThat(System.getProperty(key)).isEqualTo("OPERATOR_CHOICE");
        } finally {
            if (before == null) {
                System.clearProperty(key);
            } else {
                System.setProperty(key, before);
            }
        }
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
