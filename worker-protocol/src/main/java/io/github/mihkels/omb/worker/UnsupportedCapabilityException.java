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

import io.github.mihkels.omb.worker.commands.DriverCapabilities;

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

    /**
     * Creates an exception for workloads requiring message headers.
     *
     * @return the exception
     */
    public static UnsupportedCapabilityException headers() {
        return new UnsupportedCapabilityException(
                "Driver does not support message headers; remove 'headers' from the workload");
    }

    /**
     * Creates an exception for workloads requiring partition telemetry.
     *
     * @return the exception
     */
    public static UnsupportedCapabilityException partitionTelemetry() {
        return new UnsupportedCapabilityException(
                "Driver does not support partition telemetry; remove 'partitionTelemetry' from the"
                        + " workload");
    }

    /**
     * Creates an exception for workloads requiring shared subscriptions.
     *
     * @return the exception
     */
    public static UnsupportedCapabilityException sharedSubscriptions() {
        return new UnsupportedCapabilityException(
                "Driver does not support shared subscriptions; set 'consumerPerSubscription: 1'"
                        + " in the workload");
    }

    /**
     * Verifies that all requested workload capabilities are supported by {@code capabilities}.
     *
     * @param capabilities the driver's reported capabilities
     * @param wantsHeaders whether the workload configures message headers
     * @param wantsPartitionTelemetry whether the workload enables partition telemetry
     * @param wantsSharedSubscriptions whether the workload configures more than one consumer per
     *     subscription
     * @throws UnsupportedCapabilityException if a requested capability is unsupported
     */
    public static void checkSupported(
            DriverCapabilities capabilities,
            boolean wantsHeaders,
            boolean wantsPartitionTelemetry,
            boolean wantsSharedSubscriptions) {
        if (wantsHeaders && !capabilities.headers()) {
            throw headers();
        }
        if (wantsPartitionTelemetry && !capabilities.partitionTelemetry()) {
            throw partitionTelemetry();
        }
        if (wantsSharedSubscriptions && !capabilities.sharedSubscriptions()) {
            throw sharedSubscriptions();
        }
    }
}
