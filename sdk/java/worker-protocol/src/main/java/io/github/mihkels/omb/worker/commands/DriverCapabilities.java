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

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Optional capabilities supported by an initialized driver.
 *
 * @param headers whether producers support message headers
 * @param partitionTelemetry whether producers and consumers report per-partition telemetry and
 *     rebalances
 * @param sharedSubscriptions whether multiple consumers may share a subscription
 */
public record DriverCapabilities(
        @JsonProperty(value = "headers", required = true) boolean headers,
        @JsonProperty(value = "partitionTelemetry", required = true) boolean partitionTelemetry,
        @JsonProperty(value = "sharedSubscriptions", required = true) boolean sharedSubscriptions) {}
