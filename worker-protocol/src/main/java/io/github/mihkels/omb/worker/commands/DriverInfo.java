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
package io.github.mihkels.omb.worker.commands;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import org.jspecify.annotations.Nullable;

/**
 * Metadata returned by {@code GET /info} describing the driver process protocol version, SDK,
 * runtime, client stack, and initialized capabilities.
 *
 * @param protocolVersion driver process protocol version implemented by the executable
 * @param sdk language SDK metadata
 * @param runtime runtime family name, such as {@code java}, {@code rust}, or {@code go}
 * @param client client library name and version, or {@code null} before initialization or when none
 *     applies
 * @param capabilities driver capabilities once initialized, or {@code null} before initialization
 */
@JsonPropertyOrder({"protocolVersion", "sdk", "runtime", "client", "capabilities"})
public record DriverInfo(
        @JsonProperty("protocolVersion") int protocolVersion,
        @JsonProperty("sdk") SdkInfo sdk,
        @JsonProperty("runtime") String runtime,
        @JsonProperty("client") @JsonInclude(JsonInclude.Include.NON_NULL) @Nullable String client,
        @JsonProperty("capabilities") @JsonInclude(JsonInclude.Include.NON_NULL)
                @Nullable DriverCapabilities capabilities) {

    /** Minimum driver process protocol version accepted by this supervisor. */
    public static final int MIN_SUPPORTED_PROTOCOL_VERSION = 1;

    /** Current driver process protocol version implemented by this release. */
    public static final int CURRENT_PROTOCOL_VERSION = 1;

    public DriverInfo {
        if (protocolVersion < 1) {
            throw new IllegalArgumentException("protocolVersion must be at least 1");
        }
        if (sdk == null) {
            throw new IllegalArgumentException("sdk must not be null");
        }
        if (runtime == null || runtime.isBlank()) {
            throw new IllegalArgumentException("runtime must not be blank");
        }
        if (client != null && client.isBlank()) {
            throw new IllegalArgumentException("client must not be blank when present");
        }
    }

    /** Creates pre-initialization metadata without client or capability details. */
    public DriverInfo(int protocolVersion, SdkInfo sdk, String runtime) {
        this(protocolVersion, sdk, runtime, null, null);
    }

    /**
     * Returns whether {@code version} falls within the supported range {@value
     * #MIN_SUPPORTED_PROTOCOL_VERSION}..{@value #CURRENT_PROTOCOL_VERSION}.
     *
     * @param version the protocol version to check
     * @return {@code true} if supported
     */
    public static boolean supportsProtocolVersion(int version) {
        return version >= MIN_SUPPORTED_PROTOCOL_VERSION && version <= CURRENT_PROTOCOL_VERSION;
    }

    /**
     * Returns whether this driver's {@link #protocolVersion()} is supported by the supervisor.
     *
     * @return {@code true} if supported
     */
    @JsonIgnore
    public boolean isProtocolSupported() {
        return supportsProtocolVersion(protocolVersion);
    }
}
