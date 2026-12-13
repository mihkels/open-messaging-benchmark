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
        assertThat(descriptor.isV1()).isFalse();
    }

    @Test
    void rejectsInvalidV2Fields() {
        List<InvalidDescriptor> invalid =
                List.of(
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
    void rejectsV1FieldsInV2DescriptorAndV2FieldsInV1Descriptor() {
        PluginDescriptor v2WithDriverApi =
                new PluginDescriptor(
                        2,
                        "kafka",
                        null,
                        DriverInfo.CURRENT_PROTOCOL_VERSION,
                        List.of("bin/driver"),
                        2,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null);
        PluginDescriptor v2WithAllV1 =
                new PluginDescriptor(
                        2,
                        "kafka",
                        null,
                        DriverInfo.CURRENT_PROTOCOL_VERSION,
                        List.of("bin/driver"),
                        2,
                        21,
                        List.of(),
                        List.of(),
                        List.of(),
                        List.of(),
                        null);
        assertThat(v2WithDriverApi.validate())
                .containsExactly("driverApiVersion is not allowed in descriptorVersion 2");
        assertThat(v2WithAllV1.validate())
                .containsExactlyInAnyOrder(
                        "driverApiVersion is not allowed in descriptorVersion 2",
                        "javaVersion is not allowed in descriptorVersion 2",
                        "drivers is not allowed in descriptorVersion 2",
                        "classpath is not allowed in descriptorVersion 2",
                        "optionalClasspath is not allowed in descriptorVersion 2",
                        "classReferenceProperties is not allowed in descriptorVersion 2");

        PluginDescriptor v1WithV2Fields =
                new PluginDescriptor(
                        1,
                        "kafka",
                        null,
                        1,
                        List.of(),
                        PluginDescriptor.CURRENT_DRIVER_API_VERSION,
                        null,
                        List.of("test.Driver"),
                        List.of("driver.jar"),
                        null,
                        null,
                        null);
        assertThat(v1WithV2Fields.validate())
                .containsExactlyInAnyOrder(
                        "protocolVersion is not allowed in descriptorVersion 1",
                        "command is not allowed in descriptorVersion 1");
    }

    @Test
    void acceptsAValidDescriptor() {
        PluginDescriptor descriptor = validDescriptor();
        assertThat(descriptor.validate()).isEmpty();
        assertThat(descriptor.isV1()).isTrue();
        assertThat(descriptor.isV2()).isFalse();
    }

    @Test
    void validatesLongAndUnicodeClassNamesWithoutBacktracking() {
        List<String> drivers =
                List.of("Driver", "α.类$Inner_1", "p.".repeat(10_000) + "Driver", "p." + "D".repeat(20_000));
        for (String driver : drivers) {
            assertThat(
                            descriptor(
                                            1,
                                            "plugin",
                                            PluginDescriptor.CURRENT_DRIVER_API_VERSION,
                                            List.of(driver),
                                            List.of("driver.jar"),
                                            List.of(),
                                            List.of())
                                    .validate())
                    .isEmpty();
            for (String suffix : List.of(".", "!")) {
                assertThat(
                                descriptor(
                                                1,
                                                "plugin",
                                                PluginDescriptor.CURRENT_DRIVER_API_VERSION,
                                                List.of(driver + suffix),
                                                List.of("driver.jar"),
                                                List.of(),
                                                List.of())
                                        .validate())
                        .containsExactly("invalid driver class name '" + driver + suffix + "'");
            }
        }
    }

    @Test
    void reportsInvalidDescriptorFields() {
        List<InvalidDescriptor> invalid =
                List.of(
                        new InvalidDescriptor(
                                descriptor(
                                        3,
                                        "plugin",
                                        PluginDescriptor.CURRENT_DRIVER_API_VERSION,
                                        List.of("test.Driver"),
                                        List.of("driver.jar"),
                                        List.of(),
                                        List.of()),
                                "unsupported descriptorVersion 3"),
                        new InvalidDescriptor(
                                descriptor(
                                        1,
                                        "../plugin",
                                        PluginDescriptor.CURRENT_DRIVER_API_VERSION,
                                        List.of("test.Driver"),
                                        List.of("driver.jar"),
                                        List.of(),
                                        List.of()),
                                "id '../plugin'"),
                        new InvalidDescriptor(
                                descriptor(
                                        1,
                                        "plugin",
                                        PluginDescriptor.CURRENT_DRIVER_API_VERSION + 1,
                                        List.of("test.Driver"),
                                        List.of("driver.jar"),
                                        List.of(),
                                        List.of()),
                                "driverApiVersion "
                                        + (PluginDescriptor.CURRENT_DRIVER_API_VERSION + 1)
                                        + " but this benchmark implements driverApiVersion "
                                        + PluginDescriptor.CURRENT_DRIVER_API_VERSION
                                        + "; upgrade the benchmark"),
                        new InvalidDescriptor(
                                descriptor(
                                        1,
                                        "plugin",
                                        PluginDescriptor.CURRENT_DRIVER_API_VERSION,
                                        List.of("not-a-class"),
                                        List.of("driver.jar"),
                                        List.of(),
                                        List.of()),
                                "invalid driver class name"),
                        new InvalidDescriptor(
                                descriptor(
                                        1,
                                        "plugin",
                                        PluginDescriptor.CURRENT_DRIVER_API_VERSION,
                                        List.of("test.Driver"),
                                        List.of(),
                                        List.of(),
                                        List.of()),
                                "classpath must list at least one entry"),
                        new InvalidDescriptor(
                                descriptor(
                                        1,
                                        "plugin",
                                        PluginDescriptor.CURRENT_DRIVER_API_VERSION,
                                        List.of("test.Driver"),
                                        List.of("../outside.jar"),
                                        List.of(),
                                        List.of()),
                                "escapes the bundle directory"),
                        new InvalidDescriptor(
                                descriptor(
                                        1,
                                        "plugin",
                                        PluginDescriptor.CURRENT_DRIVER_API_VERSION,
                                        List.of("test.Driver"),
                                        List.of("/absolute/driver.jar"),
                                        List.of(),
                                        List.of()),
                                "must be relative to the bundle directory"),
                        new InvalidDescriptor(
                                new PluginDescriptor(
                                        1,
                                        "plugin",
                                        "1.0",
                                        PluginDescriptor.CURRENT_DRIVER_API_VERSION,
                                        Runtime.version().feature() + 1,
                                        List.of("test.Driver"),
                                        List.of("driver.jar"),
                                        List.of(),
                                        List.of(),
                                        null),
                                "requires Java"),
                        new InvalidDescriptor(
                                descriptor(
                                        1,
                                        "plugin",
                                        PluginDescriptor.CURRENT_DRIVER_API_VERSION,
                                        List.of("test.Driver"),
                                        List.of("lib/*.jar"),
                                        List.of(),
                                        List.of(" ")),
                                "classReferenceProperties must not contain blank names"));

        for (InvalidDescriptor testCase : invalid) {
            assertThat(testCase.descriptor().validate())
                    .as("descriptor should report %s", testCase.expectedError())
                    .anySatisfy(error -> assertThat(error).contains(testCase.expectedError()));
        }
    }

    @Test
    void rejectsBundlesBuiltForAnOlderDriverApi() {
        PluginDescriptor descriptor =
                descriptor(
                        1,
                        "plugin",
                        PluginDescriptor.CURRENT_DRIVER_API_VERSION - 1,
                        List.of("test.Driver"),
                        List.of("driver.jar"),
                        List.of(),
                        List.of());

        assertThat(descriptor.validate())
                .anySatisfy(error ->
                        assertThat(error)
                                .contains(
                                        "bundle targets driverApiVersion "
                                                + (PluginDescriptor.CURRENT_DRIVER_API_VERSION - 1))
                                .contains("rebuild the bundle against the current sdk-java")
                                .endsWith(
                                        "declare driverApiVersion: " + PluginDescriptor.CURRENT_DRIVER_API_VERSION));
    }

    @Test
    void rejectsVersionOneBundlesBuiltAgainstThePrometheusRegistrySpi() {
        PluginDescriptor descriptor =
                descriptor(
                        1, "plugin", 1, List.of("test.Driver"), List.of("driver.jar"), List.of(), List.of());

        assertThat(PluginDescriptor.CURRENT_DRIVER_API_VERSION).isEqualTo(2);
        assertThat(descriptor.validate())
                .containsExactly(
                        "bundle targets driverApiVersion 1 but this benchmark implements"
                                + " driverApiVersion 2; rebuild the bundle against the current sdk-java"
                                + " and declare driverApiVersion: 2");
    }

    @Test
    void reportsMissingRequiredFieldsAsErrors() {
        PluginDescriptor missingVersion =
                new PluginDescriptor(null, null, null, null, null, null, null, null, null, null);

        assertThat(missingVersion.drivers()).isEmpty();
        assertThat(missingVersion.classpath()).isEmpty();
        assertThat(missingVersion.optionalClasspath()).isEmpty();
        assertThat(missingVersion.classReferenceProperties()).isEmpty();
        assertThat(missingVersion.command()).isEmpty();
        assertThat(missingVersion.validate())
                .anySatisfy(error -> assertThat(error).contains("unsupported descriptorVersion null"))
                .anySatisfy(error -> assertThat(error).contains("id 'null'"));

        PluginDescriptor missingV1 =
                new PluginDescriptor(1, null, null, null, null, null, null, null, null, null);
        assertThat(missingV1.validate())
                .anySatisfy(error -> assertThat(error).contains("id 'null'"))
                .anySatisfy(error -> assertThat(error).contains("driverApiVersion null"))
                .anySatisfy(error -> assertThat(error).contains("drivers must list at least one"))
                .anySatisfy(error -> assertThat(error).contains("classpath must list at least one"));

        PluginDescriptor missingV2 = PluginDescriptor.v2(null, null, null, null, null);
        assertThat(missingV2.validate())
                .anySatisfy(error -> assertThat(error).contains("id 'null'"))
                .anySatisfy(error -> assertThat(error).contains("protocolVersion null"))
                .anySatisfy(error -> assertThat(error).contains("command must list at least one"));
    }

    @Test
    void acceptsBundlesForTheRuntimeJavaVersion() {
        PluginDescriptor descriptor =
                new PluginDescriptor(
                        1,
                        "plugin",
                        "1.0",
                        PluginDescriptor.CURRENT_DRIVER_API_VERSION,
                        Runtime.version().feature(),
                        List.of("test.Driver"),
                        List.of("driver.jar"),
                        List.of("lib/*.jar"),
                        List.of("driverClass"),
                        "desc");

        assertThat(descriptor.validate()).isEmpty();
    }

    @Test
    void reportsInvalidClasspathEntries() {
        assertThat(classpathErrors(" ")).anySatisfy(e -> assertThat(e).contains("blank entries"));
        assertThat(classpathErrors("\\driver.jar"))
                .anySatisfy(e -> assertThat(e).contains("must be relative"));
        assertThat(classpathErrors("."))
                .anySatisfy(e -> assertThat(e).contains("escapes the bundle directory"));
        assertThat(classpathErrors("lib*/driver.jar"))
                .anySatisfy(e -> assertThat(e).contains("wildcards in the file name"));
        assertThat(classpathErrors("lib?/driver.jar"))
                .anySatisfy(e -> assertThat(e).contains("wildcards in the file name"));
        assertThat(classpathErrors("lib/driver.jar")).isEmpty();
    }

    @Test
    void reportsInvalidOptionalClasspathEntries() {
        PluginDescriptor descriptor =
                descriptor(
                        1,
                        "plugin",
                        PluginDescriptor.CURRENT_DRIVER_API_VERSION,
                        List.of("test.Driver"),
                        List.of("driver.jar"),
                        List.of(""),
                        List.of());

        assertThat(descriptor.validate())
                .containsExactly("optionalClasspath must not contain blank entries");
    }

    private static List<String> classpathErrors(String entry) {
        return descriptor(
                        1,
                        "plugin",
                        PluginDescriptor.CURRENT_DRIVER_API_VERSION,
                        List.of("test.Driver"),
                        List.of(entry),
                        List.of(),
                        List.of())
                .validate();
    }

    private static PluginDescriptor validDescriptor() {
        return descriptor(
                1,
                "plugin",
                PluginDescriptor.CURRENT_DRIVER_API_VERSION,
                List.of("test.Driver"),
                List.of("driver.jar"),
                List.of(),
                List.of());
    }

    private static PluginDescriptor descriptor(
            Integer descriptorVersion,
            String id,
            Integer driverApiVersion,
            List<String> drivers,
            List<String> classpath,
            List<String> optionalClasspath,
            List<String> classReferenceProperties) {
        return new PluginDescriptor(
                descriptorVersion,
                id,
                "1.0",
                driverApiVersion,
                null,
                drivers,
                classpath,
                optionalClasspath,
                classReferenceProperties,
                null);
    }

    private record InvalidDescriptor(PluginDescriptor descriptor, String expectedError) {}
}
