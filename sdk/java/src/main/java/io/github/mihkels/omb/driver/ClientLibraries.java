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

import java.io.IOException;
import java.io.InputStream;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Resolves and formats underlying messaging client library names and versions for {@link
 * BenchmarkDriver#clientLibrary()}.
 */
public final class ClientLibraries {

    private static final Logger log = LoggerFactory.getLogger(ClientLibraries.class);

    private ClientLibraries() {}

    /**
     * Formats a client library name and optional version into {@code "<libraryName> <version>"}, or
     * {@code "<libraryName>"} when {@code version} is {@code null}, blank, or {@code "unknown"}.
     *
     * @param libraryName the client library name
     * @param version the client library version, or {@code null}
     * @return the formatted client library identifier
     */
    public static Optional<String> format(String libraryName, @Nullable String version) {
        String name = requireNonBlank(libraryName, "libraryName");
        String normalized = normalizeVersion(version);
        return Optional.of(normalized != null ? name + " " + normalized : name);
    }

    /**
     * Resolves a client library version from {@code markerClass}'s package {@code
     * Implementation-Version} manifest attribute or its Maven {@code pom.properties} resource,
     * returning {@code "<libraryName> <version>"} when found or {@code "<libraryName>"} otherwise.
     *
     * @param libraryName the client library name
     * @param markerClass a class belonging to the client library
     * @param groupId the Maven {@code groupId} for {@code pom.properties} lookup
     * @param artifactId the Maven {@code artifactId} for {@code pom.properties} lookup
     * @return the formatted client library identifier
     */
    public static Optional<String> fromClass(
            String libraryName, Class<?> markerClass, String groupId, String artifactId) {
        String name = requireNonBlank(libraryName, "libraryName");
        Objects.requireNonNull(markerClass, "markerClass");
        String group = requireNonBlank(groupId, "groupId");
        String artifact = requireNonBlank(artifactId, "artifactId");

        Package pkg = markerClass.getPackage();
        if (pkg != null) {
            String implVersion = normalizeVersion(pkg.getImplementationVersion());
            if (implVersion != null) {
                return Optional.of(name + " " + implVersion);
            }
        }

        String resource = "META-INF/maven/" + group + "/" + artifact + "/pom.properties";
        ClassLoader markerLoader = markerClass.getClassLoader();
        String pomVersion = readPomVersion(markerLoader, resource);
        if (pomVersion == null) {
            ClassLoader fallbackLoader = ClientLibraries.class.getClassLoader();
            if (fallbackLoader != markerLoader) {
                pomVersion = readPomVersion(fallbackLoader, resource);
            }
        }
        return format(name, pomVersion);
    }

    private static @Nullable String readPomVersion(@Nullable ClassLoader loader, String resource) {
        if (loader == null) {
            return null;
        }
        try (InputStream in = loader.getResourceAsStream(resource)) {
            if (in == null) {
                return null;
            }
            Properties props = new Properties();
            props.load(in);
            return normalizeVersion(props.getProperty("version"));
        } catch (IOException e) {
            log.debug("Failed to read {} for client library version", resource, e);
            return null;
        }
    }

    private static @Nullable String normalizeVersion(@Nullable String version) {
        if (version == null) {
            return null;
        }
        String trimmed = version.strip();
        if (trimmed.isEmpty() || "unknown".equalsIgnoreCase(trimmed)) {
            return null;
        }
        return trimmed;
    }

    private static String requireNonBlank(String value, String fieldName) {
        Objects.requireNonNull(value, fieldName);
        String trimmed = value.strip();
        if (trimmed.isEmpty()) {
            throw new IllegalArgumentException(fieldName + " must not be blank");
        }
        return trimmed;
    }
}
