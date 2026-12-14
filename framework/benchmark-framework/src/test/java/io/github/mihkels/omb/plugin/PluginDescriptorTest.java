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
package io.github.mihkels.omb.plugin;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.mihkels.omb.worker.commands.DriverInfo;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

class PluginDescriptorTest {
    @Test
    void acceptsValidV2Descriptor() {
        PluginDescriptor descriptor =
                PluginDescriptor.v2(
                        "kafka",
                        "1.0.0",
                        DriverInfo.CURRENT_PROTOCOL_VERSION,
                        List.of("bin/driver", "--mode", ""),
                        "Kafka driver");

        assertThat(descriptor.validate()).isEmpty();
        assertThat(descriptor.isV2()).isTrue();
    }

    @Test
    void rejectsInvalidV2Fields() {
        List<InvalidDescriptor> invalid =
                List.of(
                        new InvalidDescriptor(
                                new PluginDescriptor(
                                        1,
                                        "kafka",
                                        null,
                                        DriverInfo.CURRENT_PROTOCOL_VERSION,
                                        List.of("bin/driver"),
                                        null),
                                "unsupported descriptorVersion 1, expected 2"),
                        new InvalidDescriptor(
                                new PluginDescriptor(
                                        3,
                                        "kafka",
                                        null,
                                        DriverInfo.CURRENT_PROTOCOL_VERSION,
                                        List.of("bin/driver"),
                                        null),
                                "unsupported descriptorVersion 3, expected 2"),
                        new InvalidDescriptor(
                                PluginDescriptor.v2(
                                        "../kafka",
                                        null,
                                        DriverInfo.CURRENT_PROTOCOL_VERSION,
                                        List.of("bin/driver"),
                                        null),
                                "id '../kafka'"),
                        new InvalidDescriptor(
                                PluginDescriptor.v2(
                                        "kafka",
                                        null,
                                        DriverInfo.MIN_SUPPORTED_PROTOCOL_VERSION - 1,
                                        List.of("bin/driver"),
                                        null),
                                "rebuild the bundle against a supported SDK"),
                        new InvalidDescriptor(
                                PluginDescriptor.v2(
                                        "kafka",
                                        null,
                                        DriverInfo.CURRENT_PROTOCOL_VERSION + 1,
                                        List.of("bin/driver"),
                                        null),
                                "upgrade the benchmark to a release that supports it"),
                        new InvalidDescriptor(
                                PluginDescriptor.v2("kafka", null, null, List.of("bin/driver"), null),
                                "declare protocolVersion: " + DriverInfo.CURRENT_PROTOCOL_VERSION),
                        new InvalidDescriptor(
                                PluginDescriptor.v2(
                                        "kafka", null, DriverInfo.CURRENT_PROTOCOL_VERSION, List.of(), null),
                                "command must list at least one argument"),
                        new InvalidDescriptor(
                                PluginDescriptor.v2(
                                        "kafka", null, DriverInfo.CURRENT_PROTOCOL_VERSION, List.of(" "), null),
                                "command executable must not be blank"),
                        new InvalidDescriptor(
                                PluginDescriptor.v2(
                                        "kafka",
                                        null,
                                        DriverInfo.CURRENT_PROTOCOL_VERSION,
                                        List.of("/usr/bin/driver"),
                                        null),
                                "must be relative to the bundle directory"),
                        new InvalidDescriptor(
                                PluginDescriptor.v2(
                                        "kafka",
                                        null,
                                        DriverInfo.CURRENT_PROTOCOL_VERSION,
                                        List.of("\\bin\\driver"),
                                        null),
                                "must be relative to the bundle directory"),
                        new InvalidDescriptor(
                                PluginDescriptor.v2(
                                        "kafka",
                                        null,
                                        DriverInfo.CURRENT_PROTOCOL_VERSION,
                                        List.of("../outside"),
                                        null),
                                "escapes the bundle directory"),
                        new InvalidDescriptor(
                                PluginDescriptor.v2(
                                        "kafka", null, DriverInfo.CURRENT_PROTOCOL_VERSION, List.of("."), null),
                                "escapes the bundle directory"),
                        new InvalidDescriptor(
                                PluginDescriptor.v2(
                                        "kafka", null, DriverInfo.CURRENT_PROTOCOL_VERSION, List.of("bin/*"), null),
                                "must not contain wildcards"),
                        new InvalidDescriptor(
                                PluginDescriptor.v2(
                                        "kafka", null, DriverInfo.CURRENT_PROTOCOL_VERSION, List.of("bin/run?"), null),
                                "must not contain wildcards"),
                        new InvalidDescriptor(
                                PluginDescriptor.v2(
                                        "kafka",
                                        null,
                                        DriverInfo.CURRENT_PROTOCOL_VERSION,
                                        Arrays.asList("bin/run", null),
                                        null),
                                "command arguments must not contain null entries"));

        for (InvalidDescriptor testCase : invalid) {
            assertThat(testCase.descriptor().validate())
                    .as("v2 descriptor should report %s", testCase.expectedError())
                    .anySatisfy(error -> assertThat(error).contains(testCase.expectedError()));
        }
    }

    @Test
    void reportsMissingRequiredFieldsAsErrors() {
        PluginDescriptor missingVersion = new PluginDescriptor(null, null, null, null, null, null);

        assertThat(missingVersion.command()).isEmpty();
        assertThat(missingVersion.validate())
                .anySatisfy(error -> assertThat(error).contains("unsupported descriptorVersion null"))
                .anySatisfy(error -> assertThat(error).contains("id 'null'"));

        PluginDescriptor missingV2 = PluginDescriptor.v2(null, null, null, null, null);
        assertThat(missingV2.validate())
                .anySatisfy(error -> assertThat(error).contains("id 'null'"))
                .anySatisfy(error -> assertThat(error).contains("protocolVersion null"))
                .anySatisfy(error -> assertThat(error).contains("command must list at least one"));
    }

    private record InvalidDescriptor(PluginDescriptor descriptor, String expectedError) {}
}
