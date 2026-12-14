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
 * Contents of a {@code descriptorVersion: 2} driver plugin bundle descriptor ({@code plugin.yaml}).
 */
public final class PluginDescriptor {

    public static final int CURRENT_DESCRIPTOR_VERSION = 2;

    private static final Pattern ID_PATTERN = Pattern.compile("[A-Za-z0-9._-]+");

    private final @Nullable Integer descriptorVersion;
    private final @Nullable String id;
    private final @Nullable String version;
    private final @Nullable Integer protocolVersion;
    private final @Nullable List<String> command;
    private final @Nullable String description;

    @JsonCreator
    public PluginDescriptor(
            @JsonProperty(value = "descriptorVersion", required = true)
                    @Nullable Integer descriptorVersion,
            @JsonProperty(value = "id", required = true) @Nullable String id,
            @JsonProperty("version") @Nullable String version,
            @JsonProperty("protocolVersion") @Nullable Integer protocolVersion,
            @JsonProperty("command") @Nullable List<String> command,
            @JsonProperty("description") @Nullable String description) {
        this.descriptorVersion = descriptorVersion;
        this.id = id;
        this.version = version;
        this.protocolVersion = protocolVersion;
        this.command = copyNullableElements(command);
        this.description = description;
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
                CURRENT_DESCRIPTOR_VERSION, id, version, protocolVersion, command, description);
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

    public @Nullable String description() {
        return description;
    }

    public boolean isV2() {
        return descriptorVersion != null && descriptorVersion == CURRENT_DESCRIPTOR_VERSION;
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
                && Objects.equals(description, that.description);
    }

    @Override
    public int hashCode() {
        return Objects.hash(descriptorVersion, id, version, protocolVersion, command, description);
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
                + ", description="
                + description
                + ']';
    }
}
