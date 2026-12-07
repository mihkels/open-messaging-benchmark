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
package io.github.mihkels.omb.worker;

/**
 * Raised when a workload requests a capability (such as headers, partition telemetry, or shared
 * subscriptions) that the active driver does not support. Mapped to HTTP 400 ({@code unsupported}).
 */
public final class UnsupportedCapabilityException extends IllegalArgumentException {
    private static final long serialVersionUID = 1L;

    /**
     * Creates an unsupported-capability exception.
     *
     * @param message human-readable explanation of the missing driver capability
     */
    public UnsupportedCapabilityException(String message) {
        super(message);
    }
}
