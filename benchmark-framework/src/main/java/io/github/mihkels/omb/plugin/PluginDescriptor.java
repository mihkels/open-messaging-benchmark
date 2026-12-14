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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.github.mihkels.omb.worker.commands.DriverInfo;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.regex.Pattern;
import org.jspecify.annotations.Nullable;

/**
 * Contents of a driver plugin bundle descriptor ({@code plugin.yaml}).
 *
 * <p>Supports {@code descriptorVersion: 2} (executable command bundles) and temporarily retains
 * {@code descriptorVersion: 1} (classpath bundles) until #631 completes the migration.
 */
public final class PluginDescriptor {

    public static final int CURRENT_DESCRIPTOR_VERSION = 2;

    // Temporary v1 fallback; removed in #631
    public static final int V1_DESCRIPTOR_VERSION = 1;

    /**
     * Expected {@code driverApiVersion} of {@code io.github.mihkels.omb:sdk-java}.
     *
     * <p>Temporary v1 fallback; removed in #631.
     */
    public static final int CURRENT_DRIVER_API_VERSION = 2;

    private static final Pattern ID_PATTERN = Pattern.compile("[A-Za-z0-9._-]+");
    // Temporary v1 fallback; removed in #631
    private static final Pattern CLASS_NAME =
            Pattern.compile(
                    "[\\p{javaJavaIdentifierStart}][\\p{javaJavaIdentifierPart}]*+"
                            + "(\\.[\\p{javaJavaIdentifierStart}][\\p{javaJavaIdentifierPart}]*+)*+");

    private final @Nullable Integer descriptorVersion;
    private final @Nullable String id;
    private final @Nullable String version;
    private final @Nullable Integer protocolVersion;
    private final @Nullable List<String> command;
    // Temporary v1 fallback; removed in #631
    private final @Nullable Integer driverApiVersion;
    // Temporary v1 fallback; removed in #631
    private final @Nullable Integer javaVersion;
    // Temporary v1 fallback; removed in #631
    private final @Nullable List<String> drivers;
    // Temporary v1 fallback; removed in #631
    private final @Nullable List<String> classpath;
    // Temporary v1 fallback; removed in #631
    private final @Nullable List<String> optionalClasspath;
    // Temporary v1 fallback; removed in #631
    private final @Nullable List<String> classReferenceProperties;
    private final @Nullable String description;

    // Jackson @JsonCreator requires all v2 and temporary v1 fields as parameters
    @SuppressWarnings("checkstyle:ParameterNumber")
    @JsonCreator
    public PluginDescriptor(
            @JsonProperty(value = "descriptorVersion", required = true)
                    @Nullable Integer descriptorVersion,
            @JsonProperty(value = "id", required = true) @Nullable String id,
            @JsonProperty("version") @Nullable String version,
            @JsonProperty("protocolVersion") @Nullable Integer protocolVersion,
            @JsonProperty("command") @Nullable List<String> command,
            @JsonProperty("driverApiVersion") @Nullable Integer driverApiVersion,
            @JsonProperty("javaVersion") @Nullable Integer javaVersion,
            @JsonProperty("drivers") @Nullable List<String> drivers,
            @JsonProperty("classpath") @Nullable List<String> classpath,
            @JsonProperty("optionalClasspath") @Nullable List<String> optionalClasspath,
            @JsonProperty("classReferenceProperties") @Nullable List<String> classReferenceProperties,
            @JsonProperty("description") @Nullable String description) {
        this.descriptorVersion = descriptorVersion;
        this.id = id;
        this.version = version;
        this.protocolVersion = protocolVersion;
        this.command = copyNullableElements(command);
        this.driverApiVersion = driverApiVersion;
        this.javaVersion = javaVersion;
        this.drivers = copyNullableElements(drivers);
        this.classpath = copyNullableElements(classpath);
        this.optionalClasspath = copyNullableElements(optionalClasspath);
        this.classReferenceProperties = copyNullableElements(classReferenceProperties);
        this.description = description;
    }

    // Temporary v1 fallback; removed in #631
    @SuppressWarnings("checkstyle:ParameterNumber")
    public PluginDescriptor(
            @Nullable Integer descriptorVersion,
            @Nullable String id,
            @Nullable String version,
            @Nullable Integer driverApiVersion,
            @Nullable Integer javaVersion,
            @Nullable List<String> drivers,
            @Nullable List<String> classpath,
            @Nullable List<String> optionalClasspath,
            @Nullable List<String> classReferenceProperties,
            @Nullable String description) {
        this(
                descriptorVersion,
                id,
                version,
                null,
                null,
                driverApiVersion,
                javaVersion,
                drivers,
                classpath,
                optionalClasspath,
                classReferenceProperties,
                description);
    }

    /**
     * Creates a {@code descriptorVersion: 2} plugin descriptor.
     *
     * @param id unique bundle identifier
     * @param version optional bundle version
     * @param protocolVersion supported driver process protocol version
     * @param command non-empty command argv list
     * @param description optional free-text description
     * @return the v2 descriptor
     */
    public static PluginDescriptor v2(
            @Nullable String id,
            @Nullable String version,
            @Nullable Integer protocolVersion,
            @Nullable List<String> command,
            @Nullable String description) {
        return new PluginDescriptor(
                CURRENT_DESCRIPTOR_VERSION,
                id,
                version,
                protocolVersion,
                command,
                null,
                null,
                null,
                null,
                null,
                null,
                description);
    }

    private static @Nullable List<String> copyNullableElements(@Nullable List<String> list) {
        if (list == null) {
            return null;
        }
        return Collections.unmodifiableList(new ArrayList<>(list));
    }

    public @Nullable Integer descriptorVersion() {
        return descriptorVersion;
    }

    public @Nullable String id() {
        return id;
    }

    public @Nullable String version() {
        return version;
    }

    public @Nullable Integer protocolVersion() {
        return protocolVersion;
    }

    public List<String> command() {
        return command == null ? List.of() : command;
    }

    // Temporary v1 fallback; removed in #631
    public @Nullable Integer driverApiVersion() {
        return driverApiVersion;
    }

    // Temporary v1 fallback; removed in #631
    public @Nullable Integer javaVersion() {
        return javaVersion;
    }

    // Temporary v1 fallback; removed in #631
    public List<String> drivers() {
        return drivers == null ? List.of() : drivers;
    }

    // Temporary v1 fallback; removed in #631
    public List<String> classpath() {
        return classpath == null ? List.of() : classpath;
    }

    // Temporary v1 fallback; removed in #631
    public List<String> optionalClasspath() {
        return optionalClasspath == null ? List.of() : optionalClasspath;
    }

    // Temporary v1 fallback; removed in #631
    public List<String> classReferenceProperties() {
        return classReferenceProperties == null ? List.of() : classReferenceProperties;
    }

    public @Nullable String description() {
        return description;
    }

    public boolean isV2() {
        return descriptorVersion != null && descriptorVersion == CURRENT_DESCRIPTOR_VERSION;
    }

    // Temporary v1 fallback; removed in #631
    public boolean isV1() {
        return descriptorVersion != null && descriptorVersion == V1_DESCRIPTOR_VERSION;
    }

    private static String protocolVersionHint(@Nullable Integer declared) {
        if (declared == null) {
            return "; declare protocolVersion: " + DriverInfo.CURRENT_PROTOCOL_VERSION;
        }
        if (declared > DriverInfo.CURRENT_PROTOCOL_VERSION) {
            return "; upgrade the benchmark to a release that supports it";
        }
        return "; rebuild the bundle against a supported SDK and declare protocolVersion: "
                + DriverInfo.CURRENT_PROTOCOL_VERSION;
    }

    // Temporary v1 fallback; removed in #631
    private static String driverApiVersionHint(@Nullable Integer declared) {
        if (declared != null && declared > CURRENT_DRIVER_API_VERSION) {
            return "; upgrade the benchmark to a release that supports it";
        }
        return "; rebuild the bundle against the current sdk-java and declare driverApiVersion: "
                + CURRENT_DRIVER_API_VERSION;
    }

    /**
     * Validates this descriptor.
     *
     * @return every problem with this descriptor; an empty list means the descriptor is valid
     */
    public List<String> validate() {
        List<String> errors = new ArrayList<>();
        if (id == null || !ID_PATTERN.matcher(id).matches()) {
            errors.add("id '" + id + "' must match " + ID_PATTERN.pattern());
        }
        if (isV2()) {
            validateV2(errors);
        } else if (isV1()) {
            // Temporary v1 fallback; removed in #631
            validateV1(errors);
        } else {
            errors.add(
                    "unsupported descriptorVersion "
                            + descriptorVersion
                            + ", expected "
                            + CURRENT_DESCRIPTOR_VERSION);
        }
        return errors;
    }

    private void validateV2(List<String> errors) {
        if (driverApiVersion != null) {
            errors.add("driverApiVersion is not allowed in descriptorVersion 2");
        }
        if (javaVersion != null) {
            errors.add("javaVersion is not allowed in descriptorVersion 2");
        }
        if (drivers != null) {
            errors.add("drivers is not allowed in descriptorVersion 2");
        }
        if (classpath != null) {
            errors.add("classpath is not allowed in descriptorVersion 2");
        }
        if (optionalClasspath != null) {
            errors.add("optionalClasspath is not allowed in descriptorVersion 2");
        }
        if (classReferenceProperties != null) {
            errors.add("classReferenceProperties is not allowed in descriptorVersion 2");
        }
        if (protocolVersion == null || !DriverInfo.supportsProtocolVersion(protocolVersion)) {
            errors.add(
                    "bundle targets protocolVersion "
                            + protocolVersion
                            + " but this benchmark supports "
                            + DriverInfo.MIN_SUPPORTED_PROTOCOL_VERSION
                            + ".."
                            + DriverInfo.CURRENT_PROTOCOL_VERSION
                            + protocolVersionHint(protocolVersion));
        }
        if (command == null || command.isEmpty()) {
            errors.add("command must list at least one argument");
        } else {
            validateCommandExecutable(command.getFirst(), errors);
            for (int i = 1; i < command.size(); i++) {
                if (command.get(i) == null) {
                    errors.add("command arguments must not contain null entries");
                    break;
                }
            }
        }
    }

    private static void validateCommandExecutable(@Nullable String entry, List<String> errors) {
        if (entry == null || entry.isBlank()) {
            errors.add("command executable must not be blank");
            return;
        }
        String prefix = "command executable '" + entry + "'";
        Path normalized = parseRelativePath(entry, prefix, errors);
        if (normalized == null) {
            return;
        }
        if (entry.contains("*") || entry.contains("?")) {
            errors.add(prefix + " must not contain wildcards");
        }
    }

    // Temporary v1 fallback; removed in #631
    private void validateV1(List<String> errors) {
        if (protocolVersion != null) {
            errors.add("protocolVersion is not allowed in descriptorVersion 1");
        }
        if (command != null) {
            errors.add("command is not allowed in descriptorVersion 1");
        }
        if (driverApiVersion == null || driverApiVersion != CURRENT_DRIVER_API_VERSION) {
            errors.add(
                    "bundle targets driverApiVersion "
                            + driverApiVersion
                            + " but this benchmark implements driverApiVersion "
                            + CURRENT_DRIVER_API_VERSION
                            + driverApiVersionHint(driverApiVersion));
        }
        int runtimeJava = Runtime.version().feature();
        if (javaVersion != null && javaVersion > runtimeJava) {
            errors.add("bundle requires Java " + javaVersion + " but runs on Java " + runtimeJava);
        }
        validateDrivers(errors);
        if (classpath == null || classpath.isEmpty()) {
            errors.add("classpath must list at least one entry");
        }
        if (classpath != null) {
            validateEntries("classpath", classpath, errors);
        }
        if (optionalClasspath != null) {
            validateEntries("optionalClasspath", optionalClasspath, errors);
        }
        if (classReferenceProperties != null) {
            for (String property : classReferenceProperties) {
                if (property == null || property.isBlank()) {
                    errors.add("classReferenceProperties must not contain blank names");
                }
            }
        }
    }

    // Temporary v1 fallback; removed in #631
    private void validateDrivers(List<String> errors) {
        if (drivers == null || drivers.isEmpty()) {
            errors.add("drivers must list at least one driver class");
            return;
        }
        for (String driver : drivers) {
            if (driver == null || !CLASS_NAME.matcher(driver).matches()) {
                errors.add("invalid driver class name '" + driver + "'");
            }
        }
    }

    // Temporary v1 fallback; removed in #631
    private static void validateEntries(String field, List<String> entries, List<String> errors) {
        for (String entry : entries) {
            validateEntry(field, entry, errors);
        }
    }

    // Temporary v1 fallback; removed in #631
    private static void validateEntry(String field, @Nullable String entry, List<String> errors) {
        if (entry == null || entry.isBlank()) {
            errors.add(field + " must not contain blank entries");
            return;
        }
        String prefix = field + " entry '" + entry + "'";
        Path normalized = parseRelativePath(entry, prefix, errors);
        if (normalized == null) {
            return;
        }
        Path parent = normalized.getParent();
        if (parent != null && (parent.toString().contains("*") || parent.toString().contains("?"))) {
            errors.add(prefix + " may only use wildcards in the file name");
        }
    }

    private static @Nullable Path parseRelativePath(
            String entry, String prefix, List<String> errors) {
        Path path;
        try {
            path = Path.of(entry.replace('\\', '/'));
        } catch (InvalidPathException e) {
            errors.add(prefix + " is invalid: " + e.getReason());
            return null;
        }
        if (path.isAbsolute() || entry.startsWith("/") || entry.startsWith("\\")) {
            errors.add(prefix + " must be relative to the bundle directory");
            return null;
        }
        Path normalized = path.normalize();
        if (normalized.toString().isEmpty() || normalized.startsWith("..")) {
            errors.add(prefix + " escapes the bundle directory");
        }
        return normalized;
    }

    @Override
    public boolean equals(@Nullable Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof PluginDescriptor that)) {
            return false;
        }
        return Objects.equals(descriptorVersion, that.descriptorVersion)
                && Objects.equals(id, that.id)
                && Objects.equals(version, that.version)
                && Objects.equals(protocolVersion, that.protocolVersion)
                && Objects.equals(command, that.command)
                && Objects.equals(driverApiVersion, that.driverApiVersion)
                && Objects.equals(javaVersion, that.javaVersion)
                && Objects.equals(drivers, that.drivers)
                && Objects.equals(classpath, that.classpath)
                && Objects.equals(optionalClasspath, that.optionalClasspath)
                && Objects.equals(classReferenceProperties, that.classReferenceProperties)
                && Objects.equals(description, that.description);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                descriptorVersion,
                id,
                version,
                protocolVersion,
                command,
                driverApiVersion,
                javaVersion,
                drivers,
                classpath,
                optionalClasspath,
                classReferenceProperties,
                description);
    }

    @Override
    public String toString() {
        return "PluginDescriptor["
                + "descriptorVersion="
                + descriptorVersion
                + ", id="
                + id
                + ", version="
                + version
                + ", protocolVersion="
                + protocolVersion
                + ", command="
                + command
                + ", driverApiVersion="
                + driverApiVersion
                + ", javaVersion="
                + javaVersion
                + ", drivers="
                + drivers
                + ", classpath="
                + classpath
                + ", optionalClasspath="
                + optionalClasspath
                + ", classReferenceProperties="
                + classReferenceProperties
                + ", description="
                + description
                + ']';
    }
}
