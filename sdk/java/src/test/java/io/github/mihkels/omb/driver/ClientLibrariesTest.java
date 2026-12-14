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
package io.github.mihkels.omb.driver;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;
import java.util.jar.Attributes;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.jar.Manifest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ClientLibrariesTest {

    @TempDir Path dir;

    @Test
    void formatIncludesTrimmedVersionWhenPresent() {
        assertEquals(
                Optional.of("kafka-clients 4.0.0"), ClientLibraries.format("kafka-clients", " 4.0.0 "));
        assertEquals(
                Optional.of("kafka-clients 4.0.0"), ClientLibraries.format(" kafka-clients ", "4.0.0"));
    }

    @Test
    void formatOmitsVersionWhenNullBlankOrUnknown() {
        assertEquals(Optional.of("kafka-clients"), ClientLibraries.format("kafka-clients", null));
        assertEquals(Optional.of("kafka-clients"), ClientLibraries.format("kafka-clients", ""));
        assertEquals(Optional.of("kafka-clients"), ClientLibraries.format("kafka-clients", "   "));
        assertEquals(Optional.of("kafka-clients"), ClientLibraries.format("kafka-clients", "unknown"));
        assertEquals(
                Optional.of("kafka-clients"), ClientLibraries.format("kafka-clients", " UNKNOWN "));
    }

    @Test
    void formatRejectsBlankLibraryName() {
        assertThrows(IllegalArgumentException.class, () -> ClientLibraries.format("   ", "1.0.0"));
    }

    @Test
    void fromClassUsesPackageImplementationVersionFirst() throws Exception {
        Path jar = dir.resolve("impl-version.jar");
        Manifest manifest = new Manifest();
        manifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
        manifest.getMainAttributes().put(Attributes.Name.IMPLEMENTATION_VERSION, " 2.5.1 ");

        byte[] classBytes = readClassBytes(FixtureMarker.class);
        try (JarOutputStream out = new JarOutputStream(Files.newOutputStream(jar), manifest)) {
            writeJarEntry(out, FixtureMarker.class.getName().replace('.', '/') + ".class", classBytes);
            writeJarEntry(
                    out,
                    "META-INF/maven/com.example/demo-client/pom.properties",
                    "version=9.9.9\n".getBytes(StandardCharsets.UTF_8));
        }

        try (URLClassLoader loader =
                new ChildFirstClassLoader(new URL[] {jar.toUri().toURL()}, getClass().getClassLoader())) {
            Class<?> loaded = Class.forName(FixtureMarker.class.getName(), false, loader);
            assertEquals(
                    Optional.of("demo-client 2.5.1"),
                    ClientLibraries.fromClass("demo-client", loaded, "com.example", "demo-client"));
        }
    }

    @Test
    void fromClassFallsBackToPomPropertiesFromMarkerClassLoader() throws Exception {
        Path jar = dir.resolve("pom-only.jar");
        Manifest manifest = new Manifest();
        manifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
        manifest.getMainAttributes().put(Attributes.Name.IMPLEMENTATION_VERSION, "unknown");

        byte[] classBytes = readClassBytes(FixtureMarker.class);
        try (JarOutputStream out = new JarOutputStream(Files.newOutputStream(jar), manifest)) {
            writeJarEntry(out, FixtureMarker.class.getName().replace('.', '/') + ".class", classBytes);
            writeJarEntry(
                    out,
                    "META-INF/maven/com.example/pom-client/pom.properties",
                    "groupId=com.example\nartifactId=pom-client\nversion=3.1.4\n"
                            .getBytes(StandardCharsets.UTF_8));
        }

        try (URLClassLoader loader =
                new ChildFirstClassLoader(new URL[] {jar.toUri().toURL()}, getClass().getClassLoader())) {
            Class<?> loaded = Class.forName(FixtureMarker.class.getName(), false, loader);
            assertEquals(
                    Optional.of("pom-client 3.1.4"),
                    ClientLibraries.fromClass("pom-client", loaded, "com.example", "pom-client"));
        }
    }

    @Test
    void fromClassReturnsLibraryNameOnlyWhenVersionUnavailableOrUnreadable() throws Exception {
        assertEquals(
                Optional.of("java-stdlib"),
                ClientLibraries.fromClass("java-stdlib", String.class, "com.example", "missing"));

        byte[] classBytes = readClassBytes(FixtureMarker.class);
        ClassLoader brokenResourceLoader =
                new ClassLoader(null) {
                    @Override
                    protected Class<?> findClass(String name) throws ClassNotFoundException {
                        if (FixtureMarker.class.getName().equals(name)) {
                            return defineClass(name, classBytes, 0, classBytes.length);
                        }
                        throw new ClassNotFoundException(name);
                    }

                    @Override
                    public InputStream getResourceAsStream(String name) {
                        if ("META-INF/maven/com.example/broken/pom.properties".equals(name)) {
                            return new InputStream() {
                                @Override
                                public int read() throws IOException {
                                    throw new IOException("boom");
                                }
                            };
                        }
                        if ("META-INF/maven/com.example/blank/pom.properties".equals(name)) {
                            return new ByteArrayInputStream("version=   \n".getBytes(StandardCharsets.UTF_8));
                        }
                        return null;
                    }
                };

        Class<?> loaded = brokenResourceLoader.loadClass(FixtureMarker.class.getName());
        assertEquals(
                Optional.of("broken-lib"),
                ClientLibraries.fromClass("broken-lib", loaded, "com.example", "broken"));
        assertEquals(
                Optional.of("blank-lib"),
                ClientLibraries.fromClass("blank-lib", loaded, "com.example", "blank"));
    }

    @Test
    void fromClassFallsBackToClientLibrariesClassLoaderWhenMarkerLoaderLacksResource() {
        Optional<String> resolved =
                ClientLibraries.fromClass("assertj-core", String.class, "org.assertj", "assertj-core");
        assertEquals(
                true,
                resolved.isPresent() && resolved.get().matches("^assertj-core \\S*\\d\\S*$"),
                () -> "Unexpected client library value: " + resolved);
    }

    private static byte[] readClassBytes(Class<?> type) throws IOException {
        String resource = type.getName().replace('.', '/') + ".class";
        try (InputStream in = type.getClassLoader().getResourceAsStream(resource)) {
            if (in == null) {
                throw new IOException("Missing class resource: " + resource);
            }
            return in.readAllBytes();
        }
    }

    private static void writeJarEntry(JarOutputStream out, String name, byte[] content)
            throws IOException {
        out.putNextEntry(new JarEntry(name));
        out.write(content);
        out.closeEntry();
    }

    private static final class ChildFirstClassLoader extends URLClassLoader {
        ChildFirstClassLoader(URL[] urls, ClassLoader parent) {
            super(urls, parent);
        }

        @Override
        protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (FixtureMarker.class.getName().equals(name)) {
                Class<?> loaded = findLoadedClass(name);
                if (loaded == null) {
                    loaded = findClass(name);
                }
                if (resolve) {
                    resolveClass(loaded);
                }
                return loaded;
            }
            return super.loadClass(name, resolve);
        }
    }

    public static final class FixtureMarker {}
}
