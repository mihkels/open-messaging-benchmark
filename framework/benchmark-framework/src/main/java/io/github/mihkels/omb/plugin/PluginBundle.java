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

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.nio.file.PathMatcher;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.PatternSyntaxException;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.dataformat.yaml.YAMLMapper;

/**
 * A driver plugin bundle: a directory with a {@code plugin.yaml} descriptor and its executable or
 * jars.
 *
 * @param directory the bundle directory
 * @param descriptor the parsed descriptor
 */
public record PluginBundle(Path directory, PluginDescriptor descriptor) {

    public static final String DESCRIPTOR_FILE = "plugin.yaml";

    // Temporary v1 fallback; removed in #631
    private static final List<String> V1_ONLY_FIELDS =
            List.of(
                    "driverApiVersion",
                    "javaVersion",
                    "drivers",
                    "classpath",
                    "optionalClasspath",
                    "classReferenceProperties");
    // Temporary v1 fallback; removed in #631
    private static final List<String> V2_ONLY_FIELDS = List.of("protocolVersion", "command");

    private static final ObjectMapper MAPPER =
            YAMLMapper.builder()
                    .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                    .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
                    .build();

    /** Loads and validates the bundle in {@code directory}. */
    public static PluginBundle load(Path directory) {
        // Canonical, so that repointing a symlink to the bundle cannot mix two releases in one launch
        Path dir;
        try {
            dir = directory.toRealPath();
        } catch (IOException e) {
            throw new PluginException("Cannot resolve plugin bundle directory " + directory, e);
        }
        Path file = dir.resolve(DESCRIPTOR_FILE);
        if (!Files.isRegularFile(file)) {
            throw new PluginException("Plugin bundle " + dir + " has no " + DESCRIPTOR_FILE);
        }
        JsonNode tree;
        PluginDescriptor descriptor;
        try {
            byte[] yaml = Files.readAllBytes(file);
            tree = MAPPER.readTree(yaml);
            if (tree == null || tree.isMissingNode() || tree.isNull()) {
                throw new PluginException("Invalid plugin descriptor " + file + ": file is empty");
            }
            // Not bound from the tree, which turns an unquoted 1.00 into 1.0
            descriptor = MAPPER.readValue(yaml, PluginDescriptor.class);
        } catch (JacksonException e) {
            throw new PluginException(
                    "Invalid plugin descriptor " + file + ": " + e.getOriginalMessage(), e);
        } catch (IOException e) {
            throw new PluginException("Cannot read plugin descriptor " + file, e);
        }
        if (descriptor == null) {
            throw new PluginException("Invalid plugin descriptor " + file + ": file is empty");
        }
        List<String> errors = new ArrayList<>(descriptor.validate());
        rejectExplicitNullFields(tree, descriptor, errors);
        if (!errors.isEmpty()) {
            throw new PluginException(
                    "Invalid plugin descriptor " + file + ":\n  - " + String.join("\n  - ", errors));
        }
        PluginBundle bundle = new PluginBundle(dir, descriptor);
        if (descriptor.isV2()) {
            bundle.executable(); // fail fast on missing or unsafe executable
        } else {
            // Temporary v1 fallback; removed in #631
            bundle.classpath(); // fail fast on missing jars
        }
        return bundle;
    }

    private static void rejectExplicitNullFields(
            JsonNode tree, PluginDescriptor descriptor, List<String> errors) {
        if (!tree.isObject()) {
            return;
        }
        if (descriptor.isV2()) {
            for (String field : V1_ONLY_FIELDS) {
                if (tree.has(field) && tree.get(field).isNull()) {
                    errors.add(field + " is not allowed in descriptorVersion 2");
                }
            }
        } else if (descriptor.isV1()) {
            // Temporary v1 fallback; removed in #631
            for (String field : V2_ONLY_FIELDS) {
                if (tree.has(field) && tree.get(field).isNull()) {
                    errors.add(field + " is not allowed in descriptorVersion 1");
                }
            }
        }
    }

    public String id() {
        String id = descriptor.id();
        return id == null ? "" : id;
    }

    /**
     * Resolves and validates the executable for a {@code descriptorVersion: 2} bundle, checking that
     * the path and symlink target remain strictly inside the canonical bundle directory.
     *
     * @return the canonical path to the executable inside the bundle directory
     */
    public Path executable() {
        if (!descriptor.isV2()) {
            throw new IllegalStateException(
                    "executable() is only supported for descriptorVersion 2 bundles");
        }
        List<String> command = descriptor.command();
        if (command.isEmpty()) {
            throw new PluginException("Plugin bundle '" + id() + "' at " + directory + " has no command");
        }
        String commandFirst = command.getFirst();
        if (commandFirst == null || commandFirst.isBlank()) {
            throw new PluginException(
                    "Plugin bundle '" + id() + "' at " + directory + ": command executable is blank");
        }
        Path relative;
        try {
            relative = Path.of(commandFirst.replace('\\', '/'));
        } catch (InvalidPathException e) {
            throw new PluginException(
                    "Plugin bundle '" + id() + "': invalid command executable '" + commandFirst + "'", e);
        }
        if (relative.isAbsolute()
                || commandFirst.startsWith("/")
                || commandFirst.startsWith("\\")
                || commandFirst.contains("*")
                || commandFirst.contains("?")) {
            throw new PluginException(
                    "Plugin bundle '"
                            + id()
                            + "': command executable '"
                            + commandFirst
                            + "' must be a relative path without wildcards");
        }
        Path realDir;
        try {
            realDir = directory.toRealPath();
        } catch (IOException e) {
            throw new PluginException(
                    "Cannot resolve plugin bundle directory " + directory + " for '" + id() + "'", e);
        }
        // Only checked in normalized form: "link/../run" names another file once link is followed
        Path candidate = realDir.resolve(relative);
        Path normalized = candidate.normalize();
        if (!normalized.startsWith(realDir) || normalized.equals(realDir)) {
            throw new PluginException(
                    "Plugin bundle '"
                            + id()
                            + "': command executable '"
                            + commandFirst
                            + "' escapes "
                            + realDir);
        }
        if (!Files.isRegularFile(candidate)) {
            throw new PluginException(
                    "Plugin bundle '"
                            + id()
                            + "' at "
                            + directory
                            + ": command executable '"
                            + commandFirst
                            + "' does not exist or is not a regular file");
        }
        if (!Files.isExecutable(candidate)) {
            throw new PluginException(
                    "Plugin bundle '"
                            + id()
                            + "' at "
                            + directory
                            + ": command executable '"
                            + commandFirst
                            + "' is not executable");
        }
        Path realExecutable;
        try {
            realExecutable = candidate.toRealPath();
        } catch (IOException e) {
            throw new PluginException(
                    "Cannot resolve command executable '" + commandFirst + "' in bundle '" + id() + "'", e);
        }
        if (!realExecutable.startsWith(realDir) || realExecutable.equals(realDir)) {
            throw new PluginException(
                    "Plugin bundle '"
                            + id()
                            + "': command executable '"
                            + commandFirst
                            + "' resolves outside "
                            + realDir);
        }
        return realExecutable;
    }

    /**
     * Resolves the bundle classpath to existing absolute paths, in declaration order. Plain entries
     * must exist, wildcard entries may match nothing.
     *
     * <p>Temporary v1 fallback; removed in #631.
     */
    public List<Path> classpath() {
        if (!descriptor.isV1()) {
            throw new IllegalStateException(
                    "classpath() is only supported for descriptorVersion 1 bundles");
        }
        List<Path> result = new ArrayList<>();
        for (String entry : descriptor.classpath()) {
            List<Path> resolved = resolve(entry);
            if (resolved.isEmpty() && !isPattern(entry)) {
                throw new PluginException(
                        "Plugin bundle '"
                                + id()
                                + "' at "
                                + directory
                                + ": classpath entry '"
                                + entry
                                + "' does not match any file");
            }
            addAll(result, resolved);
        }
        for (String entry : descriptor.optionalClasspath()) {
            addAll(result, resolve(entry));
        }
        if (result.isEmpty()) {
            throw new PluginException(
                    "Plugin bundle '" + id() + "' at " + directory + ": classpath does not match any file");
        }
        return result;
    }

    private static boolean isPattern(String entry) {
        return entry.contains("*") || entry.contains("?");
    }

    private static void addAll(List<Path> target, List<Path> paths) {
        for (Path path : paths) {
            if (!target.contains(path)) {
                target.add(path);
            }
        }
    }

    private List<Path> resolve(String entry) {
        Path relative = Path.of(entry.replace('\\', '/')).normalize();
        Path candidate = directory.resolve(relative).normalize();
        if (!candidate.startsWith(directory)) {
            throw new PluginException(
                    "Plugin bundle '" + id() + "': entry '" + entry + "' escapes " + directory);
        }
        String fileName = String.valueOf(relative.getFileName());
        if (!fileName.contains("*") && !fileName.contains("?")) {
            return Files.exists(candidate) ? List.of(candidate) : List.of();
        }
        Path parent = candidate.getParent();
        if (parent == null || !Files.isDirectory(parent)) {
            return List.of();
        }
        PathMatcher matcher;
        try {
            matcher = FileSystems.getDefault().getPathMatcher("glob:" + fileName);
        } catch (PatternSyntaxException e) {
            throw new PluginException(
                    "Invalid classpath glob '" + entry + "' in plugin '" + id() + "': " + e.getDescription(),
                    e);
        }
        List<Path> matches = new ArrayList<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(parent)) {
            for (Path path : stream) {
                if (Files.isRegularFile(path) && matcher.matches(path.getFileName())) {
                    matches.add(path);
                }
            }
        } catch (IOException e) {
            throw new PluginException("Cannot list " + parent + " for bundle '" + id() + "'", e);
        }
        matches.sort(null);
        return matches;
    }
}
