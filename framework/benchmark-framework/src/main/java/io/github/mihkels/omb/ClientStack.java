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
package io.github.mihkels.omb;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.jspecify.annotations.Nullable;

/**
 * Identifies the client stack recorded in a result's metadata: worker runtime, SDK, and client
 * library. Results with differing client stacks belong to separate series and are never compared as
 * regressions or improvements (ADR 0021, ADR 0023).
 *
 * @param runtime worker runtime implementations, such as {@code "java"} or {@code "java,rust"}
 * @param sdk worker SDKs with versions, such as {@code "java 0.6.0"}
 * @param client client libraries with versions, such as {@code "librdkafka 2.16.0"}
 */
public record ClientStack(@Nullable String runtime, @Nullable String sdk, @Nullable String client) {

    /** Stack used when a result carries no runtime, SDK, or client metadata. */
    public static final ClientStack UNKNOWN = new ClientStack(null, null, null);

    private static final Pattern VERSION = Pattern.compile(" v?\\d\\S*");

    public ClientStack {
        runtime = normalize(runtime);
        sdk = normalize(sdk);
        client = normalize(client);
    }

    /**
     * Extracts the client stack of a result, returning {@link #UNKNOWN} for legacy results lacking
     * metadata or stack fields.
     *
     * @param result the result to inspect, or {@code null}
     * @return the extracted client stack
     */
    public static ClientStack of(@Nullable TestResult result) {
        return result == null ? UNKNOWN : of(result.metadata);
    }

    /**
     * Extracts the client stack from result metadata, returning {@link #UNKNOWN} when absent.
     *
     * @param metadata the metadata to inspect, or {@code null}
     * @return the extracted client stack
     */
    public static ClientStack of(@Nullable ResultMetadata metadata) {
        if (metadata == null) {
            return UNKNOWN;
        }
        return new ClientStack(metadata.workerRuntime(), metadata.workerSdk(), metadata.workerClient());
    }

    /**
     * Returns the stack without versions, such as {@code java / kafka-clients}. Releases of one stack
     * are comparable: finding what an upgrade changed is the point of comparing them.
     *
     * @return the stack with the versions removed from the SDKs and client libraries
     */
    public ClientStack withoutVersions() {
        return new ClientStack(runtime, withoutVersions(sdk), withoutVersions(client));
    }

    // Values are "<name> <version>" pairs, one per distinct worker value; KoP joins two with " / "
    private static @Nullable String withoutVersions(@Nullable String value) {
        return value == null
                ? null
                : Arrays.stream(value.split(","))
                        .map(part -> VERSION.matcher(part.strip()).replaceAll(""))
                        .distinct()
                        .collect(Collectors.joining(","));
    }

    /**
     * Returns whether runtime, SDK, and client are all absent.
     *
     * @return {@code true} when all three stack fields are absent
     */
    public boolean isUnknown() {
        return runtime == null && sdk == null && client == null;
    }

    /**
     * Formats the present stack components for reports, or {@code "unknown"} when all are absent.
     *
     * @return the human-readable stack label
     */
    public String displayLabel() {
        List<String> parts = new ArrayList<>(3);
        if (runtime != null) {
            parts.add(runtime);
        }
        if (sdk != null) {
            parts.add(sdk);
        }
        if (client != null) {
            parts.add(client);
        }
        return parts.isEmpty() ? "unknown" : String.join(" / ", parts);
    }

    private static @Nullable String normalize(@Nullable String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }
}
