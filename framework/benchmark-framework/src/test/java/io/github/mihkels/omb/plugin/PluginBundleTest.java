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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PluginBundleTest {
    @TempDir Path dir;

    @Test
    void rejectsDirectoriesWithoutDescriptor() {
        assertThatThrownBy(() -> PluginBundle.load(dir))
                .isInstanceOf(PluginException.class)
                .hasMessageContaining("has no " + PluginBundle.DESCRIPTOR_FILE);
    }

    @Test
    void rejectsEmptyDescriptors() throws IOException {
        Files.writeString(dir.resolve(PluginBundle.DESCRIPTOR_FILE), "");

        assertThatThrownBy(() -> PluginBundle.load(dir))
                .isInstanceOf(PluginException.class)
                .hasMessageContaining("Invalid plugin descriptor");
    }

    @Test
    void rejectsClasspathsWhereNoPatternMatches() throws IOException {
        PluginFixtures.descriptor(
                dir, "empty", List.of("test.Driver"), "classpath:\n  - \"lib/*.jar\"\n  - \"x?.jar\"\n");

        assertThatThrownBy(() -> PluginBundle.load(dir))
                .isInstanceOf(PluginException.class)
                .hasMessageContaining("classpath does not match any file");
    }

    @Test
    void matchesSingleCharacterWildcardsAndDeduplicatesEntries() throws IOException {
        Path a = PluginFixtures.writeJar(dir.resolve("a.jar"), Map.of("a", new byte[0]));
        Path b = PluginFixtures.writeJar(dir.resolve("b.jar"), Map.of("b", new byte[0]));
        Files.writeString(dir.resolve("c.txt"), "not a jar");
        Files.createDirectories(dir.resolve("d.jar"));

        PluginBundle bundle =
                bundle(List.of("a.jar", "?.jar", "*.jar"), List.of("a.jar", "missing/*.jar"));

        assertThat(bundle.classpath()).containsExactly(a, b);
    }

    @Test
    void rejectsEntriesThatEscapeTheBundleDirectory() {
        PluginBundle bundle = bundle(List.of("../outside.jar"), List.of());

        assertThatThrownBy(bundle::classpath)
                .isInstanceOf(PluginException.class)
                .hasMessageContaining("escapes");
    }

    @Test
    void loadsValidV2BundleAndResolvesExecutable() throws IOException {
        Path bundleDir = dir.resolve("v2-bundle");
        Path script = PluginFixtures.executableScript(bundleDir.resolve("bin/run"), "#!/bin/sh\n");
        PluginFixtures.v2Descriptor(bundleDir, "kafka", List.of("bin/run", "--arg"), "");

        PluginBundle loaded = PluginBundle.load(bundleDir);

        assertThat(loaded.id()).isEqualTo("kafka");
        assertThat(loaded.descriptor().isV2()).isTrue();
        assertThat(loaded.executable()).isEqualTo(script.toRealPath());
        assertThatThrownBy(loaded::classpath)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("descriptorVersion 1");
    }

    @Test
    void rejectsExecutableCalledOnV1Bundle() throws IOException {
        PluginBundle v1 = bundle(List.of("a.jar"), List.of());
        assertThatThrownBy(v1::executable)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("descriptorVersion 2");
    }

    @Test
    void rejectsMissingNonRegularNonExecutableAndTraversingV2Executables() throws IOException {
        Path missingBundle = dir.resolve("missing-exec");
        PluginFixtures.v2Descriptor(missingBundle, "missing-exec", List.of("bin/missing"), "");
        assertThatThrownBy(() -> PluginBundle.load(missingBundle))
                .isInstanceOf(PluginException.class)
                .hasMessageContaining("does not exist");

        Path dirExecBundle = dir.resolve("dir-exec");
        Files.createDirectories(dirExecBundle.resolve("bin/subdir"));
        PluginFixtures.v2Descriptor(dirExecBundle, "dir-exec", List.of("bin/subdir"), "");
        assertThatThrownBy(() -> PluginBundle.load(dirExecBundle))
                .isInstanceOf(PluginException.class)
                .hasMessageContaining("not a regular file");

        Path nonExecBundle = dir.resolve("non-exec");
        Files.createDirectories(nonExecBundle.resolve("bin"));
        Path nonExecFile = Files.writeString(nonExecBundle.resolve("bin/run"), "#!/bin/sh\n");
        assertThat(nonExecFile.toFile().setExecutable(false)).isTrue();
        PluginFixtures.v2Descriptor(nonExecBundle, "non-exec", List.of("bin/run"), "");
        assertThatThrownBy(() -> PluginBundle.load(nonExecBundle))
                .isInstanceOf(PluginException.class)
                .hasMessageContaining("is not executable");

        PluginBundle traversal =
                new PluginBundle(dir, PluginDescriptor.v2("escape", null, 1, List.of("../outside"), null));
        assertThatThrownBy(traversal::executable)
                .isInstanceOf(PluginException.class)
                .hasMessageContaining("escapes");
    }

    @Test
    void rejectsSymlinkEscapingBundleAndAllowsInternalSymlink() throws IOException {
        Path outside = PluginFixtures.executableScript(dir.resolve("outside-bin"), "#!/bin/sh\n");
        Path symlinkEscapeBundle = dir.resolve("symlink-escape");
        Files.createDirectories(symlinkEscapeBundle.resolve("bin"));
        Files.createSymbolicLink(symlinkEscapeBundle.resolve("bin/run"), outside);
        PluginFixtures.v2Descriptor(symlinkEscapeBundle, "symlink-escape", List.of("bin/run"), "");

        assertThatThrownBy(() -> PluginBundle.load(symlinkEscapeBundle))
                .isInstanceOf(PluginException.class)
                .hasMessageContaining("resolves outside");

        Path internalBundle = dir.resolve("symlink-internal");
        Path realTarget =
                PluginFixtures.executableScript(
                        internalBundle.resolve("libexec/real-driver"), "#!/bin/sh\n");
        Files.createDirectories(internalBundle.resolve("bin"));
        Files.createSymbolicLink(internalBundle.resolve("bin/run"), Path.of("../libexec/real-driver"));
        PluginFixtures.v2Descriptor(internalBundle, "symlink-internal", List.of("bin/run"), "");

        PluginBundle loaded = PluginBundle.load(internalBundle);
        assertThat(loaded.executable()).isEqualTo(realTarget.toRealPath());
    }

    @Test
    void followsSymlinksBeforeParentComponentsInTheExecutablePath() throws IOException {
        Path bundleDir = dir.resolve("symlink-parent");
        Path declared =
                PluginFixtures.executableScript(bundleDir.resolve("libexec/run"), "#!/bin/sh\n");
        PluginFixtures.executableScript(bundleDir.resolve("bin/run"), "#!/bin/sh\n");
        Files.createDirectories(bundleDir.resolve("libexec/sub"));
        Files.createSymbolicLink(bundleDir.resolve("bin/link"), Path.of("../libexec/sub"));
        PluginFixtures.v2Descriptor(bundleDir, "symlink-parent", List.of("bin/link/../run"), "");

        assertThat(PluginBundle.load(bundleDir).executable()).isEqualTo(declared.toRealPath());
    }

    @Test
    void staysOnTheLoadedReleaseWhenItsSymlinkIsRepointed() throws IOException {
        Path first = PluginFixtures.executableScript(dir.resolve("1/bin/run"), "#!/bin/sh\n");
        PluginFixtures.v2Descriptor(dir.resolve("1"), "kafka", List.of("bin/run"), "");
        PluginFixtures.executableScript(dir.resolve("2/bin/run"), "#!/bin/sh\n");
        Path current = Files.createSymbolicLink(dir.resolve("current"), dir.resolve("1"));

        PluginBundle loaded = PluginBundle.load(current);
        Files.delete(current);
        Files.createSymbolicLink(current, dir.resolve("2"));

        assertThat(loaded.directory()).isEqualTo(dir.resolve("1").toRealPath());
        assertThat(loaded.executable()).isEqualTo(first.toRealPath());
    }

    @Test
    void keepsTheTextOfUnquotedNumbers() throws IOException {
        PluginFixtures.executableScript(dir.resolve("bin/run"), "#!/bin/sh\n");
        Files.writeString(
                dir.resolve(PluginBundle.DESCRIPTOR_FILE),
                """
                descriptorVersion: 2
                id: 1.00
                protocolVersion: 1
                command: [bin/run, 2.50]
                """);

        PluginDescriptor descriptor = PluginBundle.load(dir).descriptor();

        assertThat(descriptor.id()).isEqualTo("1.00");
        assertThat(descriptor.command()).containsExactly("bin/run", "2.50");
    }

    @Test
    void rejectsExplicitNullForbiddenFieldsInV2AndV1Descriptors() throws IOException {
        Path v2NullV1Field = dir.resolve("v2-null-v1");
        PluginFixtures.executableScript(v2NullV1Field.resolve("bin/run"), "#!/bin/sh\n");
        PluginFixtures.v2Descriptor(v2NullV1Field, "v2-null-v1", List.of("bin/run"), "drivers: null\n");
        assertThatThrownBy(() -> PluginBundle.load(v2NullV1Field))
                .isInstanceOf(PluginException.class)
                .hasMessageContaining("drivers is not allowed in descriptorVersion 2");

        Path v1NullV2Field = dir.resolve("v1-null-v2");
        PluginFixtures.writeJar(v1NullV2Field.resolve("a.jar"), Map.of("a", new byte[0]));
        PluginFixtures.descriptor(
                v1NullV2Field, "v1-null-v2", List.of("test.Driver"), "command: null\n");
        assertThatThrownBy(() -> PluginBundle.load(v1NullV2Field))
                .isInstanceOf(PluginException.class)
                .hasMessageContaining("command is not allowed in descriptorVersion 1");
    }

    private PluginBundle bundle(List<String> classpath, List<String> optionalClasspath) {
        return new PluginBundle(
                dir,
                new PluginDescriptor(
                        1,
                        "test",
                        null,
                        PluginDescriptor.CURRENT_DRIVER_API_VERSION,
                        null,
                        List.of("test.Driver"),
                        classpath,
                        optionalClasspath,
                        List.of(),
                        null));
    }
}
