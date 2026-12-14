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

import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.JarURLConnection;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.CodeSource;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.jar.JarFile;
import java.util.jar.Manifest;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The benchmark core shared by every driver process: the framework itself, {@code sdk-java} and the
 * libraries they need at runtime. The list of artifacts is generated at build time into {@value
 * #RESOURCE}; the jars are located on the classpath of the running JVM or beside the framework.
 */
public final class HostRuntime {

    static final String RESOURCE = "META-INF/omb/worker-runtime-artifacts.txt";
    private static final String SDK_RESOURCE = "META-INF/omb/sdk-runtime-artifacts.txt";
    private static final String OMB_GROUP_ID = "io.github.mihkels.omb";
    private static final String SDK_ARTIFACT_ID = "sdk-java";

    private static final Pattern ARTIFACT =
            Pattern.compile(
                    "^\\s*([^:\\s]+):([^:\\s]+):([^:\\s]+)(?::([^:\\s]+))?:([^:\\s]+):([a-z]+)(?:\\s.*)?$");

    /**
     * A jar or class directory of the core, with its Maven coordinates.
     *
     * @param path the jar or class directory
     * @param coordinates its Maven coordinates
     */
    public record Entry(Path path, ArtifactCoordinates coordinates) {}

    private final List<Entry> entries;

    HostRuntime(List<Entry> entries) {
        this.entries = List.copyOf(entries);
    }

    public List<Entry> entries() {
        return entries;
    }

    /**
     * Locates the core of the running JVM.
     *
     * @return the core classpath entries of this JVM
     */
    public static HostRuntime current() {
        ClassLoader loader = HostRuntime.class.getClassLoader();
        List<String> lines = new ArrayList<>();
        InputStream in = loader.getResourceAsStream(RESOURCE);
        if (in == null) {
            throw new PluginException("Missing " + RESOURCE + " in the benchmark framework");
        }
        try (BufferedReader reader =
                new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
            reader.lines().forEach(lines::add);
        } catch (IOException e) {
            throw new PluginException("Cannot read " + RESOURCE, e);
        }

        Map<String, Path> byFileName = new LinkedHashMap<>();
        for (Path path : jvmClasspath()) {
            byFileName.putIfAbsent(String.valueOf(path.getFileName()), path);
        }

        Path frameworkPath = codeSource(HostRuntime.class);
        List<Entry> entries = new ArrayList<>();
        entries.add(
                new Entry(
                        frameworkPath, new ArtifactCoordinates(OMB_GROUP_ID, "benchmark-framework", "local")));
        Set<String> seenArtifacts = new LinkedHashSet<>();
        seenArtifacts.add(artifactKey(OMB_GROUP_ID, "benchmark-framework", null));
        List<String> missing = new ArrayList<>();
        String ombVersion = "local";
        for (String line : lines) {
            Optional<ArtifactCoordinates> parsed = parseArtifactLine(line);
            if (parsed.isEmpty()) {
                continue;
            }
            ArtifactCoordinates coordinates = parsed.get();
            if (OMB_GROUP_ID.equals(coordinates.groupId())
                    && "worker-protocol".equals(coordinates.artifactId())) {
                ombVersion = coordinates.version();
            }
            seenArtifacts.add(
                    artifactKey(coordinates.groupId(), coordinates.artifactId(), coordinates.classifier()));
            locate(byFileName, loader, coordinates)
                    .ifPresentOrElse(
                            path -> entries.add(new Entry(path, coordinates)),
                            () -> missing.add(coordinates.toString()));
        }
        String resolvedVersion = ombVersion;
        ArtifactCoordinates sdkCoordinates =
                new ArtifactCoordinates(OMB_GROUP_ID, SDK_ARTIFACT_ID, resolvedVersion, null);
        Optional<Path> sdkPath =
                locate(byFileName, loader, sdkCoordinates)
                        .or(() -> locateSdkJava(frameworkPath, resolvedVersion));
        if (sdkPath.isPresent()) {
            Path resolvedSdk = sdkPath.get();
            entries.add(new Entry(resolvedSdk, sdkCoordinates));
            seenArtifacts.add(artifactKey(OMB_GROUP_ID, SDK_ARTIFACT_ID, null));
            for (String line : readSdkArtifacts(resolvedSdk)) {
                Optional<ArtifactCoordinates> parsed = parseArtifactLine(line);
                if (parsed.isEmpty()) {
                    continue;
                }
                ArtifactCoordinates coordinates = parsed.get();
                String key =
                        artifactKey(coordinates.groupId(), coordinates.artifactId(), coordinates.classifier());
                if (!seenArtifacts.add(key)) {
                    continue;
                }
                locate(byFileName, loader, coordinates)
                        .or(() -> locateSiblingJar(resolvedSdk, coordinates))
                        .or(() -> locateSiblingJar(frameworkPath, coordinates))
                        .ifPresentOrElse(
                                path -> entries.add(new Entry(path, coordinates)),
                                () -> missing.add(coordinates.toString()));
            }
        } else {
            missing.add(sdkCoordinates.toString());
        }
        if (!missing.isEmpty()) {
            throw new PluginException(
                    "Cannot locate benchmark core artifacts on the classpath: " + missing);
        }
        return new HostRuntime(entries);
    }

    private static Optional<Path> locate(
            Map<String, Path> byFileName, ClassLoader loader, ArtifactCoordinates c) {
        String base = jarFileName(c);
        for (String name : List.of(base, c.groupId() + "-" + base)) {
            Path path = byFileName.get(name);
            if (path != null) {
                return Optional.of(path);
            }
        }
        if (c.classifier() == null) {
            URL url =
                    loader.getResource(
                            "META-INF/maven/" + c.groupId() + "/" + c.artifactId() + "/pom.properties");
            if (url != null && "jar".equals(url.getProtocol())) {
                try {
                    JarURLConnection connection = (JarURLConnection) url.openConnection();
                    connection.setUseCaches(false);
                    return Optional.of(Path.of(connection.getJarFileURL().toURI()));
                } catch (IOException | URISyntaxException | IllegalArgumentException _) {
                    // fall through
                }
            }
        }
        return Optional.empty();
    }

    private static String jarFileName(ArtifactCoordinates c) {
        String classifier = c.classifier();
        String suffix = (classifier == null ? "" : "-" + classifier) + ".jar";
        return c.artifactId() + "-" + c.version() + suffix;
    }

    private static Optional<Path> locateSiblingJar(Path anchor, ArtifactCoordinates c) {
        if (!Files.isRegularFile(anchor)) {
            return Optional.empty();
        }
        Path candidate = anchor.resolveSibling(jarFileName(c));
        if (Files.isRegularFile(candidate)) {
            return Optional.of(candidate);
        }
        Path prefixed = anchor.resolveSibling(c.groupId() + "-" + jarFileName(c));
        return Files.isRegularFile(prefixed) ? Optional.of(prefixed) : Optional.empty();
    }

    private static Optional<Path> locateSdkJava(Path frameworkPath, String version) {
        Path sibling = frameworkPath.resolveSibling("sdk-java-" + version + ".jar");
        if (Files.isRegularFile(sibling)) {
            return Optional.of(sibling);
        }
        for (Path root : candidateRepoRoots(frameworkPath)) {
            Path classes = root.resolve("sdk/java/sdk-java/target/classes");
            if (Files.isDirectory(classes)) {
                return Optional.of(classes.toAbsolutePath().normalize());
            }
            Path jar = root.resolve("sdk/java/sdk-java/target/sdk-java-" + version + ".jar");
            if (Files.isRegularFile(jar)) {
                return Optional.of(jar.toAbsolutePath().normalize());
            }
        }
        return Optional.empty();
    }

    private static List<Path> candidateRepoRoots(Path frameworkPath) {
        List<Path> roots = new ArrayList<>();
        Path cursor = frameworkPath;
        for (int i = 0; i < 4 && cursor != null; i++) {
            cursor = cursor.getParent();
            if (cursor != null) {
                roots.add(cursor);
            }
        }
        roots.add(Path.of("").toAbsolutePath().normalize());
        roots.add(Path.of("..").toAbsolutePath().normalize());
        return roots;
    }

    private static List<String> readSdkArtifacts(Path sdkPath) {
        if (Files.isDirectory(sdkPath)) {
            Path file = sdkPath.resolve(SDK_RESOURCE);
            if (!Files.isRegularFile(file)) {
                return List.of();
            }
            try {
                return Files.readAllLines(file, StandardCharsets.UTF_8);
            } catch (IOException e) {
                throw new PluginException("Cannot read " + file, e);
            }
        }
        try (JarFile jar = new JarFile(sdkPath.toFile())) {
            var entry = jar.getEntry(SDK_RESOURCE);
            if (entry == null) {
                return List.of();
            }
            try (BufferedReader reader =
                    new BufferedReader(
                            new InputStreamReader(jar.getInputStream(entry), StandardCharsets.UTF_8))) {
                return reader.lines().toList();
            }
        } catch (IOException e) {
            throw new PluginException("Cannot read " + SDK_RESOURCE + " from " + sdkPath, e);
        }
    }

    private static Optional<ArtifactCoordinates> parseArtifactLine(String line) {
        Matcher m = ARTIFACT.matcher(line);
        if (!m.matches() || !"jar".equals(m.group(3))) {
            return Optional.empty();
        }
        return Optional.of(new ArtifactCoordinates(m.group(1), m.group(2), m.group(5), m.group(4)));
    }

    private static String artifactKey(
            String groupId, String artifactId, @org.jspecify.annotations.Nullable String classifier) {
        return groupId + ":" + artifactId + ":" + (classifier == null ? "" : classifier);
    }

    /**
     * Entries of {@code java.class.path}, including manifest {@code Class-Path} references.
     *
     * @return the classpath entries of this JVM
     */
    static List<Path> jvmClasspath() {
        List<Path> result = new ArrayList<>();
        for (String entry : System.getProperty("java.class.path", "").split(File.pathSeparator)) {
            if (entry.isBlank()) {
                continue;
            }
            Path path = Path.of(entry).toAbsolutePath().normalize();
            result.add(path);
            if (Files.isRegularFile(path) && entry.endsWith(".jar")) {
                result.addAll(manifestClasspath(path));
            }
        }
        return result;
    }

    private static List<Path> manifestClasspath(Path jar) {
        List<Path> result = new ArrayList<>();
        try (JarFile jarFile = new JarFile(jar.toFile())) {
            Manifest manifest = jarFile.getManifest();
            String classPath =
                    manifest == null ? null : manifest.getMainAttributes().getValue("Class-Path");
            if (classPath == null) {
                return result;
            }
            URI base = jar.toUri();
            for (String ref : classPath.trim().split("\\s+")) {
                fileReference(base, ref).ifPresent(result::add);
            }
        } catch (IOException _) {
            // not a readable jar
        }
        return result;
    }

    private static Optional<Path> fileReference(URI base, String ref) {
        try {
            URI uri = base.resolve(ref);
            return "file".equals(uri.getScheme())
                    ? Optional.of(Path.of(uri).normalize())
                    : Optional.empty();
        } catch (IllegalArgumentException _) {
            // ignore malformed references
            return Optional.empty();
        }
    }

    private static Path codeSource(Class<?> type) {
        CodeSource source = type.getProtectionDomain().getCodeSource();
        if (source == null || source.getLocation() == null) {
            throw new PluginException("Cannot determine the location of " + type.getName());
        }
        try {
            return Path.of(source.getLocation().toURI()).toAbsolutePath().normalize();
        } catch (URISyntaxException e) {
            throw new PluginException("Cannot determine the location of " + type.getName(), e);
        }
    }
}
