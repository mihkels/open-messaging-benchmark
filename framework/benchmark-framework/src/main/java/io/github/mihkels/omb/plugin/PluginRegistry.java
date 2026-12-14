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

import java.io.File;
import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.jspecify.annotations.Nullable;

/**
 * Discovers driver plugin bundles and maps bundle IDs (and, as a temporary v1 fallback, driver
 * classes) to the bundles that provide them.
 *
 * <p>Bundles are searched in:
 *
 * <ul>
 *   <li>{@code <home>/drivers/*} — the binary distribution layout;
 *   <li>{@code <home>/*}{@code /target/omb-plugin} and {@code <home>/drivers/<language>/*}{@code
 *       /target/omb-plugin} — bundles built in a source checkout;
 *   <li>every entry of the {@value #PLUGIN_PATH_PROPERTY} system property or {@value
 *       #PLUGIN_PATH_ENV} environment variable, each either a bundle directory or a directory of
 *       bundles.
 * </ul>
 *
 * <p>The home directory is taken from the {@value #HOME_PROPERTY} system property, the {@value
 * #HOME_ENV} environment variable or the working directory, in this order.
 */
public final class PluginRegistry {

    public static final String HOME_PROPERTY = "omb.home";
    public static final String HOME_ENV = "OMB_HOME";
    public static final String PLUGIN_PATH_PROPERTY = "omb.plugin.path";
    public static final String PLUGIN_PATH_ENV = "OMB_PLUGIN_PATH";

    private final List<PluginBundle> bundles;
    private final Map<String, PluginBundle> byId;
    private final Map<String, List<String>> errorsById;
    // Temporary v1 fallback; removed in #631
    private final Map<String, PluginBundle> byDriverClass;
    private final List<String> errors;
    // Temporary v1 fallback; removed in #631
    private final Map<String, List<String>> errorsByDriverClass;
    private final List<Path> searched;

    private PluginRegistry(
            List<PluginBundle> bundles,
            Map<String, PluginBundle> byId,
            Map<String, List<String>> errorsById,
            Map<String, PluginBundle> byDriverClass,
            List<String> errors,
            Map<String, List<String>> errorsByDriverClass,
            List<Path> searched) {
        this.bundles = List.copyOf(bundles);
        this.byId = Map.copyOf(byId);
        this.errorsById = copyErrors(errorsById);
        this.byDriverClass = Map.copyOf(byDriverClass);
        this.errors = List.copyOf(errors);
        this.errorsByDriverClass = copyErrors(errorsByDriverClass);
        this.searched = List.copyOf(searched);
    }

    private static Map<String, List<String>> copyErrors(Map<String, List<String>> source) {
        Map<String, List<String>> copied = new LinkedHashMap<>();
        source.forEach((key, problems) -> copied.put(key, List.copyOf(problems)));
        return Map.copyOf(copied);
    }

    /**
     * Discovers bundles using the configured home directory and plugin path.
     *
     * @return the discovered bundles
     */
    public static PluginRegistry discover() {
        List<Path> locations = new ArrayList<>();
        Path home = home();
        Path drivers = home.resolve("drivers");
        locations.add(drivers);
        List<Path> modules = new ArrayList<>(directories(home));
        for (Path language : Files.isDirectory(drivers) ? directories(drivers) : List.<Path>of()) {
            // The distribution keeps installed bundles in drivers/; only the others are language
            // directories
            if (!Files.isRegularFile(language.resolve(PluginBundle.DESCRIPTOR_FILE))) {
                modules.addAll(directories(language));
            }
        }
        modules.forEach(m -> locations.add(m.resolve("target").resolve("omb-plugin")));
        String extra = System.getProperty(PLUGIN_PATH_PROPERTY, System.getenv(PLUGIN_PATH_ENV));
        if (extra != null) {
            for (String entry : extra.split(File.pathSeparator)) {
                if (!entry.isBlank()) {
                    locations.add(home.resolve(entry.trim()));
                }
            }
        }
        return discover(locations);
    }

    private static List<Path> directories(Path parent) {
        List<Path> sorted = new ArrayList<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(parent, Files::isDirectory)) {
            stream.forEach(sorted::add);
        } catch (IOException e) {
            throw new PluginException("Cannot list " + parent, e);
        }
        sorted.sort(null);
        return sorted;
    }

    /**
     * Discovers bundles in the given locations.
     *
     * @param locations bundle directories or directories of bundles
     * @return the discovered bundles
     */
    public static PluginRegistry discover(List<Path> locations) {
        Discovery discovery = new Discovery();
        for (Path dir : bundleDirectories(locations)) {
            discovery.add(dir);
        }
        return new PluginRegistry(
                discovery.bundles,
                discovery.byId,
                discovery.errorsById,
                discovery.byDriverClass,
                discovery.errors,
                discovery.errorsByDriverClass,
                locations);
    }

    private static Set<Path> bundleDirectories(List<Path> locations) {
        Set<Path> bundleDirs = new LinkedHashSet<>();
        for (Path location : locations) {
            if (Files.isRegularFile(location.resolve(PluginBundle.DESCRIPTOR_FILE))) {
                bundleDirs.add(realPath(location));
            } else if (Files.isDirectory(location)) {
                bundleDirs.addAll(childBundleDirectories(location));
            }
        }
        return bundleDirs;
    }

    private static List<Path> childBundleDirectories(Path location) {
        List<Path> children = new ArrayList<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(location)) {
            for (Path child : stream) {
                if (Files.isRegularFile(child.resolve(PluginBundle.DESCRIPTOR_FILE))) {
                    children.add(realPath(child));
                }
            }
        } catch (IOException e) {
            throw new PluginException("Cannot list plugin location " + location, e);
        }
        children.sort(null);
        return children;
    }

    /** Bundles loaded so far, with the conflicts found between them. */
    private static final class Discovery {
        private final List<String> errors = new ArrayList<>();
        private final List<PluginBundle> bundles = new ArrayList<>();
        private final Map<String, PluginBundle> byId = new LinkedHashMap<>();
        private final Map<String, List<String>> errorsById = new LinkedHashMap<>();
        // Temporary v1 fallback; removed in #631
        private final Map<String, PluginBundle> byDriverClass = new LinkedHashMap<>();
        // Temporary v1 fallback; removed in #631
        private final Map<String, List<String>> errorsByDriverClass = new LinkedHashMap<>();

        void add(Path dir) {
            PluginBundle bundle;
            try {
                bundle = PluginBundle.load(dir);
            } catch (PluginException e) {
                errors.add(e.getMessage());
                return;
            }
            PluginBundle sameId = byId.putIfAbsent(bundle.id(), bundle);
            if (sameId != null) {
                rejectDuplicateId(sameId, bundle);
                return;
            }
            // Temporary v1 fallback; removed in #631
            for (String driver : bundle.descriptor().drivers()) {
                PluginBundle other = byDriverClass.putIfAbsent(driver, bundle);
                if (other != null) {
                    rejectDuplicateDriver(driver, other, bundle);
                }
            }
            bundles.add(bundle);
        }

        private void rejectDuplicateId(PluginBundle sameId, PluginBundle bundle) {
            String error =
                    "Duplicate plugin id '"
                            + bundle.id()
                            + "' in "
                            + sameId.directory()
                            + " and "
                            + bundle.directory();
            errors.add(error);
            errorsById.computeIfAbsent(bundle.id(), _ -> new ArrayList<>()).add(error);
            // Temporary v1 fallback; removed in #631
            sameId.descriptor().drivers().forEach(driver -> addDriverError(driver, error));
            bundle.descriptor().drivers().forEach(driver -> addDriverError(driver, error));
        }

        // Temporary v1 fallback; removed in #631
        private void rejectDuplicateDriver(String driver, PluginBundle other, PluginBundle bundle) {
            String error =
                    "Driver class "
                            + driver
                            + " is provided by both '"
                            + other.id()
                            + "' ("
                            + other.directory()
                            + ") and '"
                            + bundle.id()
                            + "' ("
                            + bundle.directory()
                            + ")";
            errors.add(error);
            addDriverError(driver, error);
        }

        // Temporary v1 fallback; removed in #631
        private void addDriverError(String driver, String error) {
            errorsByDriverClass.computeIfAbsent(driver, _ -> new ArrayList<>()).add(error);
        }
    }

    public static Path home() {
        String home = System.getProperty(HOME_PROPERTY, System.getenv(HOME_ENV));
        return Path.of(home == null || home.isBlank() ? "" : home).toAbsolutePath().normalize();
    }

    List<PluginBundle> bundles() {
        return bundles;
    }

    public List<String> errors() {
        return errors;
    }

    /**
     * Resolves a {@code descriptorVersion: 2} plugin bundle by its {@code id}.
     *
     * @param bundleId the bundle id selected by {@code driver} in the driver configuration
     * @return the validated v2 bundle
     */
    public PluginBundle resolveById(String bundleId) {
        failOnIdErrors(bundleId);
        PluginBundle bundle = byId.get(bundleId);
        if (bundle == null) {
            throw new PluginException(
                    "No driver plugin bundle with id '"
                            + bundleId
                            + "'. Known bundle ids: "
                            + new TreeSet<>(byId.keySet())
                            + ". Searched: "
                            + searched
                            + invalidBundleDetails());
        }
        if (!bundle.descriptor().isV2()) {
            throw new PluginException(
                    "Driver plugin bundle '"
                            + bundleId
                            + "' at "
                            + bundle.directory()
                            + " uses descriptorVersion "
                            + bundle.descriptor().descriptorVersion()
                            + " and cannot be selected with 'driver:'; upgrade it to descriptorVersion 2 or"
                            + " select it with 'driverClass'");
        }
        return bundle;
    }

    /**
     * Resolves a {@code descriptorVersion: 2} plugin bundle from an explicitly given bundle
     * directory, as selected with {@code --driver-location}.
     *
     * @param location the descriptor v2 bundle directory to load the driver from
     * @param expectedDriverId expected bundle id from {@code driver:} in the driver configuration, or
     *     {@code null} when not specified
     * @return the validated v2 bundle
     */
    public PluginBundle resolveOverride(Path location, @Nullable String expectedDriverId) {
        Path path = location.toAbsolutePath().normalize();
        if (!Files.exists(path)) {
            throw new PluginException("Driver location " + path + " does not exist");
        }
        if (!Files.isDirectory(path)) {
            throw new PluginException(
                    "Driver location " + path + " must be a descriptorVersion 2 plugin bundle directory");
        }
        if (!Files.isRegularFile(path.resolve(PluginBundle.DESCRIPTOR_FILE))) {
            throw new PluginException(
                    "Driver location "
                            + path
                            + " has no "
                            + PluginBundle.DESCRIPTOR_FILE
                            + "; --driver-location requires a descriptorVersion 2 bundle directory");
        }
        PluginBundle bundle = PluginBundle.load(path);
        if (!bundle.descriptor().isV2()) {
            throw new PluginException(
                    "Driver location "
                            + path
                            + " uses descriptorVersion "
                            + bundle.descriptor().descriptorVersion()
                            + "; --driver-location requires a descriptorVersion 2 bundle directory");
        }
        if (expectedDriverId != null
                && !expectedDriverId.isBlank()
                && !bundle.id().equals(expectedDriverId)) {
            throw new PluginException(
                    "Plugin bundle "
                            + path
                            + " has id '"
                            + bundle.id()
                            + "', expected '"
                            + expectedDriverId
                            + "'");
        }
        return bundle;
    }

    /**
     * Resolves the bundles needed by {@code driverClass}, following class references declared by the
     * bundles in {@code driverConfig}.
     *
     * <p>Temporary v1 fallback; removed in #631.
     *
     * @param driverClass the driver class selected by the driver configuration
     * @param driverConfig the parsed driver configuration
     * @return the bundles to load, primary bundle first
     */
    public ResolvedDriver resolve(String driverClass, Map<String, Object> driverConfig) {
        failOnDriverErrors(driverClass);
        PluginBundle primary = byDriverClass.get(driverClass);
        if (primary == null) {
            throw new PluginException(
                    "No driver plugin bundle provides driver class "
                            + driverClass
                            + ". Known driver classes: "
                            + new TreeSet<>(byDriverClass.keySet())
                            + ". Searched: "
                            + searched
                            + invalidBundleDetails());
        }
        return new ResolvedDriver(driverClass, withReferences(primary, driverConfig));
    }

    // Temporary v1 fallback; removed in #631
    private List<PluginBundle> withReferences(PluginBundle primary, Map<String, Object> config) {
        List<PluginBundle> result = new ArrayList<>();
        result.add(primary);
        for (int i = 0; i < result.size(); i++) {
            for (String property : result.get(i).descriptor().classReferenceProperties()) {
                Object value = config.get(property);
                if (value != null && !value.toString().isBlank()) {
                    PluginBundle referenced = referencedBundle(property, value.toString().trim());
                    if (!result.contains(referenced)) {
                        result.add(referenced);
                    }
                }
            }
        }
        return result;
    }

    // Temporary v1 fallback; removed in #631
    private PluginBundle referencedBundle(String property, String referencedClass) {
        failOnDriverErrors(referencedClass);
        PluginBundle referenced = byDriverClass.get(referencedClass);
        if (referenced == null) {
            throw new PluginException(
                    "Driver property '"
                            + property
                            + "' references "
                            + referencedClass
                            + " but no driver plugin bundle provides it. Known driver classes: "
                            + new TreeSet<>(byDriverClass.keySet())
                            + invalidBundleDetails());
        }
        return referenced;
    }

    private void failOnIdErrors(String bundleId) {
        List<String> problems = errorsById.get(bundleId);
        if (problems != null && !problems.isEmpty()) {
            throw new PluginException(
                    "Invalid driver plugin bundles for '"
                            + bundleId
                            + "':\n  - "
                            + String.join("\n  - ", problems));
        }
    }

    // Temporary v1 fallback; removed in #631
    private void failOnDriverErrors(String driverClass) {
        List<String> problems = errorsByDriverClass.get(driverClass);
        if (problems != null && !problems.isEmpty()) {
            throw new PluginException(
                    "Invalid driver plugin bundles for "
                            + driverClass
                            + ":\n  - "
                            + String.join("\n  - ", problems));
        }
    }

    private String invalidBundleDetails() {
        return errors.isEmpty() ? "" : ". Invalid bundles:\n  - " + String.join("\n  - ", errors);
    }

    static Path realPath(Path path) {
        try {
            return path.toRealPath();
        } catch (IOException _) {
            return path.toAbsolutePath().normalize();
        }
    }
}
