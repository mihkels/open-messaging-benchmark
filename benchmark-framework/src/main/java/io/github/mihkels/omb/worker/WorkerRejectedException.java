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

import io.github.mihkels.omb.worker.commands.ErrorResponse;
import org.jspecify.annotations.Nullable;

/**
 * Raised when a worker rejects a request for a permanent reason, such as invalid configuration,
 * unsupported workload options, or rejected authentication. Retrying the same run will fail the
 * same way.
 */
public final class WorkerRejectedException extends IllegalStateException {
    private static final long serialVersionUID = 1L;

    private final ErrorResponse.@Nullable Kind kind;

    /**
     * Creates a permanent worker rejection exception.
     *
     * @param message the HTTP error description
     */
    public WorkerRejectedException(String message) {
        this(message, null);
    }

    /**
     * Creates a permanent worker rejection exception with a structured protocol error kind.
     *
     * @param message the HTTP error description
     * @param kind the structured protocol error kind, or {@code null} when absent
     */
    public WorkerRejectedException(String message, ErrorResponse.@Nullable Kind kind) {
        super(message);
        this.kind = kind;
    }

    /**
     * The structured error kind reported by the worker, or {@code null} when the response carried no
     * JSON {@link ErrorResponse} body.
     *
     * @return the error kind, or {@code null}
     */
    public ErrorResponse.@Nullable Kind kind() {
        return kind;
    }
}
