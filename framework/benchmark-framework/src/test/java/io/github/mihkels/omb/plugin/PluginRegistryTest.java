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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

// Sets the plugin home property while concurrent ProcessWorkerTest methods read system properties
@ResourceLock(Resources.SYSTEM_PROPERTIES)
class PluginRegistryTest {

    @TempDir Path dir;

    private Path v2Bundle(String id) throws IOException {
        return v2Bundle(dir.resolve("drivers").resolve(id), id, "");
    }

    private Path v2Bundle(Path bundleDir, String id, String extraYaml) throws IOException {
        PluginFixtures.executableScript(bundleDir.resolve("bin/run"), "#!/bin/sh\n");
        return PluginFixtures.v2Descriptor(bundleDir, id, List.of("bin/run"), extraYaml);
    }

    private PluginRegistry discover() {
        return PluginRegistry.discover(List.of(dir.resolve("drivers")));
    }

    @Test
    void rejectsMissingOrMismatchedOverrideLocations() throws IOException {
        Path v2Dir = v2Bundle(dir.resolve("v2-other"), "other", "");
        Path v1Dir = dir.resolve("v1-other");
        PluginFixtures.executableScript(v1Dir.resolve("bin/run"), "#!/bin/sh\n");
        Files.writeString(
                v1Dir.resolve(PluginBundle.DESCRIPTOR_FILE),
                """
                descriptorVersion: 1
                id: v1-other
                protocolVersion: 1
                command:
                  - bin/run
                """);
        Path jar = PluginFixtures.writeJar(dir.resolve("standalone.jar"), Map.of("m", new byte[0]));
        Path unpackagedDir = dir.resolve("unpackaged");
        Files.createDirectories(unpackagedDir.resolve("target/classes"));

        PluginRegistry registry = discover();
        Path missing = dir.resolve("missing");

        assertThatThrownBy(() -> registry.resolveOverride(missing, "kafka"))
                .isInstanceOf(PluginException.class)
                .hasMessageContaining("does not exist");
        assertThatThrownBy(() -> registry.resolveOverride(jar, "kafka"))
                .isInstanceOf(PluginException.class)
                .hasMessageContaining("must be a descriptorVersion 2 plugin bundle directory");
        assertThatThrownBy(() -> registry.resolveOverride(unpackagedDir, "kafka"))
                .isInstanceOf(PluginException.class)
                .hasMessageContaining("has no " + PluginBundle.DESCRIPTOR_FILE);
        assertThatThrownBy(() -> registry.resolveOverride(v1Dir, "v1-other"))
                .isInstanceOf(PluginException.class)
                .hasMessageContaining("unsupported descriptorVersion 1");
        assertThatThrownBy(() -> registry.resolveOverride(v2Dir, "kafka"))
                .isInstanceOf(PluginException.class)
                .hasMessageContaining("has id 'other'")
                .hasMessageContaining("expected 'kafka'");
    }

    @Test
    void collectsErrorsOfAllInvalidBundles() throws IOException {
        v2Bundle("kafka");
        Path badDescriptorVersion = v2Bundle("bad-descriptor-version");
        Files.writeString(
                badDescriptorVersion.resolve(PluginBundle.DESCRIPTOR_FILE),
                Files.readString(badDescriptorVersion.resolve(PluginBundle.DESCRIPTOR_FILE))
                        .replace("descriptorVersion: 2", "descriptorVersion: 3"));
        Path badProtocol = v2Bundle("bad-protocol");
        Files.writeString(
                badProtocol.resolve(PluginBundle.DESCRIPTOR_FILE),
                Files.readString(badProtocol.resolve(PluginBundle.DESCRIPTOR_FILE))
                        .replace("protocolVersion: 1", "protocolVersion: 99"));
        PluginFixtures.v2Descriptor(
                dir.resolve("drivers/escape"), "escape", List.of("../outside/bin"), "");
        v2Bundle(dir.resolve("drivers/unknown-field"), "unknown-field", "surprise: true\n");

        PluginRegistry registry = discover();

        assertThat(registry.errors())
                .anySatisfy(e -> assertThat(e).contains("unsupported descriptorVersion 3"))
                .anySatisfy(e -> assertThat(e).contains("protocolVersion 99"))
                .anySatisfy(e -> assertThat(e).contains("escapes the bundle directory"))
                .anySatisfy(e -> assertThat(e).contains("surprise"));
        assertThat(registry.resolveById("kafka").id()).isEqualTo("kafka");
        assertThatThrownBy(() -> registry.resolveById("missing"))
                .isInstanceOf(PluginException.class)
                .hasMessageContaining("Invalid bundles");
    }

    @Test
    void rejectsDuplicateIds() throws IOException {
        v2Bundle("kafka");
        v2Bundle(dir.resolve("drivers").resolve("kafka2"), "kafka", "");

        assertThat(discover().errors())
                .anySatisfy(e -> assertThat(e).contains("Duplicate plugin id 'kafka'"));
    }

    @Test
    void unrelatedInvalidBundleDoesNotBlockAValidDriver() throws IOException {
        v2Bundle("kafka");
        Path invalid = v2Bundle("invalid");
        Path descriptor = invalid.resolve(PluginBundle.DESCRIPTOR_FILE);
        Files.writeString(
                descriptor,
                Files.readString(descriptor).replace("protocolVersion: 1", "protocolVersion: 99"));
        PluginRegistry registry = discover();

        assertThat(registry.errors())
                .anySatisfy(error -> assertThat(error).contains("protocolVersion 99"));
        assertThat(registry.resolveById("kafka").id()).isEqualTo("kafka");
        assertThatThrownBy(() -> registry.resolveById("invalid"))
                .isInstanceOf(PluginException.class)
                .hasMessageContaining("No driver plugin bundle with id 'invalid'")
                .hasMessageContaining("protocolVersion 99");
    }

    @Test
    void resolvesV2OverrideBundleWithMatchingOrUnspecifiedExpectedId() throws IOException {
        Path bundleDir = dir.resolve("override with spaces");
        Path script = PluginFixtures.executableScript(bundleDir.resolve("bin/run"), "#!/bin/sh\n");
        PluginFixtures.v2Descriptor(bundleDir, "kafka-v2", List.of("bin/run"), "");

        PluginRegistry registry = discover();

        PluginBundle matched = registry.resolveOverride(bundleDir, "kafka-v2");
        assertThat(matched.id()).isEqualTo("kafka-v2");
        assertThat(matched.executable()).isEqualTo(script.toRealPath());
        assertThat(registry.resolveOverride(bundleDir, null).id()).isEqualTo("kafka-v2");
        assertThat(registry.resolveOverride(bundleDir, " ").id()).isEqualTo("kafka-v2");
    }

    @Test
    void discoversAndResolvesV2BundlesByIdAndRejectsMissingDuplicateOrV1Bundles()
            throws IOException {
        Path v2Dir = dir.resolve("drivers").resolve("kafka-v2");
        Path script = PluginFixtures.executableScript(v2Dir.resolve("bin/run"), "#!/bin/sh\n");
        PluginFixtures.v2Descriptor(v2Dir, "kafka-v2", List.of("bin/run"), "");

        Path v1Dir = dir.resolve("drivers").resolve("v1-bundle");
        PluginFixtures.executableScript(v1Dir.resolve("bin/run"), "#!/bin/sh\n");
        Files.writeString(
                v1Dir.resolve(PluginBundle.DESCRIPTOR_FILE),
                """
                descriptorVersion: 1
                id: v1-bundle
                protocolVersion: 1
                command:
                  - bin/run
                """);

        PluginRegistry registry = discover();
        PluginBundle resolved = registry.resolveById("kafka-v2");
        assertThat(resolved.id()).isEqualTo("kafka-v2");
        assertThat(resolved.executable()).isEqualTo(script.toRealPath());

        assertThat(registry.errors())
                .anySatisfy(e -> assertThat(e).contains("unsupported descriptorVersion 1"));

        assertThatThrownBy(() -> registry.resolveById("missing-id"))
                .isInstanceOf(PluginException.class)
                .hasMessageContaining("No driver plugin bundle with id 'missing-id'")
                .hasMessageContaining("kafka-v2");

        assertThatThrownBy(() -> registry.resolveById("v1-bundle"))
                .isInstanceOf(PluginException.class)
                .hasMessageContaining("No driver plugin bundle with id 'v1-bundle'")
                .hasMessageContaining("unsupported descriptorVersion 1");

        Path dupDir = dir.resolve("drivers").resolve("kafka-v2-dup");
        PluginFixtures.executableScript(dupDir.resolve("bin/run"), "#!/bin/sh\n");
        PluginFixtures.v2Descriptor(dupDir, "kafka-v2", List.of("bin/run"), "");
        PluginRegistry dupRegistry = discover();
        assertThatThrownBy(() -> dupRegistry.resolveById("kafka-v2"))
                .isInstanceOf(PluginException.class)
                .hasMessageContaining("Duplicate plugin id 'kafka-v2'");
    }

    @Test
    void discoversBundlesFromTheHomeDirectoryAndPluginPath() throws IOException {
        Path kafka = v2Bundle("kafka");
        Path extra = v2Bundle(dir.resolve("extra/jms"), "jms", "");
        Files.createDirectories(dir.resolve("extra/no-descriptor"));
        Files.createDirectories(dir.resolve("module/target"));
        String oldHome = System.getProperty(PluginRegistry.HOME_PROPERTY);
        String oldPath = System.getProperty(PluginRegistry.PLUGIN_PATH_PROPERTY);
        try {
            System.setProperty(PluginRegistry.HOME_PROPERTY, dir.toString());
            System.setProperty(
                    PluginRegistry.PLUGIN_PATH_PROPERTY,
                    String.join(File.pathSeparator, " ", "extra", " drivers/kafka ", "absent"));

            PluginRegistry registry = PluginRegistry.discover();

            assertThat(registry.errors()).isEmpty();
            assertThat(registry.bundles())
                    .extracting(PluginBundle::directory)
                    .containsExactly(kafka.toRealPath(), extra.toRealPath());
        } finally {
            restoreProperty(PluginRegistry.HOME_PROPERTY, oldHome);
            restoreProperty(PluginRegistry.PLUGIN_PATH_PROPERTY, oldPath);
        }
    }

    @Test
    void discoversBundlesBuiltInTheDriversDirectoryOfASourceCheckout() throws IOException {
        Path built = v2Bundle(dir.resolve("drivers/java/kafka/target/omb-plugin"), "kafka", "");
        Files.createDirectories(dir.resolve("drivers/java/unbuilt/src"));
        String oldHome = System.getProperty(PluginRegistry.HOME_PROPERTY);
        try {
            System.setProperty(PluginRegistry.HOME_PROPERTY, dir.toString());

            PluginRegistry registry = PluginRegistry.discover();

            assertThat(registry.errors()).isEmpty();
            assertThat(registry.bundles())
                    .extracting(PluginBundle::directory)
                    .containsExactly(built.toRealPath());
        } finally {
            restoreProperty(PluginRegistry.HOME_PROPERTY, oldHome);
        }
    }

    @Test
    void missingHomeDirectoryIsReported() {
        String oldHome = System.getProperty(PluginRegistry.HOME_PROPERTY);
        try {
            System.setProperty(PluginRegistry.HOME_PROPERTY, dir.resolve("absent").toString());

            assertThatThrownBy(PluginRegistry::discover)
                    .isInstanceOf(PluginException.class)
                    .hasMessageContaining("Cannot list");
        } finally {
            restoreProperty(PluginRegistry.HOME_PROPERTY, oldHome);
        }
    }

    @Test
    void homeFallsBackToTheWorkingDirectoryWhenBlank() {
        String oldHome = System.getProperty(PluginRegistry.HOME_PROPERTY);
        try {
            System.setProperty(PluginRegistry.HOME_PROPERTY, " ");
            assertThat(PluginRegistry.home()).isEqualTo(Path.of("").toAbsolutePath().normalize());

            System.setProperty(PluginRegistry.HOME_PROPERTY, dir.toString());
            assertThat(PluginRegistry.home()).isEqualTo(dir.toAbsolutePath().normalize());
        } finally {
            restoreProperty(PluginRegistry.HOME_PROPERTY, oldHome);
        }
    }

    @Test
    void homeFallsBackToTheWorkingDirectoryWhenUnset() {
        assumeTrue(System.getenv(PluginRegistry.HOME_ENV) == null);
        String oldHome = System.getProperty(PluginRegistry.HOME_PROPERTY);
        try {
            System.clearProperty(PluginRegistry.HOME_PROPERTY);
            assertThat(PluginRegistry.home()).isEqualTo(Path.of("").toAbsolutePath().normalize());
        } finally {
            restoreProperty(PluginRegistry.HOME_PROPERTY, oldHome);
        }
    }

    private static void restoreProperty(String name, String value) {
        if (value == null) {
            System.clearProperty(name);
        } else {
            System.setProperty(name, value);
        }
    }

    @Test
    void realPathFallsBackToTheNormalizedAbsolutePathWhenThePathIsMissing() {
        Path missing = dir.resolve("missing").resolve("..").resolve("bundle");

        assertThat(PluginRegistry.realPath(missing)).isEqualTo(dir.resolve("bundle").toAbsolutePath());
    }
}
