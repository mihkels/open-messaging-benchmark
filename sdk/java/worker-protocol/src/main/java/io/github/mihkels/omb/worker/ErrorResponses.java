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
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import org.jspecify.annotations.Nullable;
import tools.jackson.core.JacksonException;
import tools.jackson.core.TokenStreamLocation;
import tools.jackson.databind.DatabindException;
import tools.jackson.databind.exc.UnrecognizedPropertyException;

/** Creates the error bodies of the worker API and the driver process protocol. */
public final class ErrorResponses {

    private ErrorResponses() {}

    /**
     * Describes a failure with the messages of its causes and suppressed failures, leaving out the
     * exception class names the JDK and Jackson put into them.
     *
     * @param kind the error category
     * @param failure the failure to describe
     * @return the error payload
     */
    public static ErrorResponse of(ErrorResponse.Kind kind, Throwable failure) {
        StringBuilder message = new StringBuilder();
        appendDescription(message, failure, "", Collections.newSetFromMap(new IdentityHashMap<>()));
        if (!message.isEmpty()) {
            return new ErrorResponse(kind, message.toString());
        }
        return new ErrorResponse(
                kind,
                switch (kind) {
                    case INVALID_REQUEST -> "Invalid request";
                    case UNSUPPORTED -> "Unsupported capability";
                    case INTERNAL -> "Internal server error";
                });
    }

    private static void appendDescription(
            StringBuilder message, @Nullable Throwable failure, String relation, Set<Throwable> visited) {
        if (failure == null || !visited.add(failure)) {
            return;
        }
        String detail = detail(failure);
        if (detail != null && !detail.isBlank()) {
            if (!message.isEmpty()) {
                message.append(" | ");
            }
            message.append(relation).append(detail);
        }
        appendDescription(message, failure.getCause(), "caused by: ", visited);
        for (Throwable suppressed : failure.getSuppressed()) {
            appendDescription(message, suppressed, "suppressed: ", visited);
        }
    }

    private static @Nullable String detail(Throwable failure) {
        if (failure instanceof JacksonException e) {
            return jacksonDetail(e);
        }
        String message = failure.getMessage();
        Throwable cause = failure.getCause();
        // An exception created from only a cause repeats the cause's class name and message
        return cause != null && cause.toString().equals(message) ? null : message;
    }

    // Mapping messages name the target Java type, so only the field and the position are kept
    private static String jacksonDetail(JacksonException e) {
        String problem = e.getOriginalMessage();
        if (e instanceof DatabindException) {
            StringBuilder path = new StringBuilder();
            for (JacksonException.Reference step : e.getPath()) {
                String name = step.getPropertyName();
                if (name == null) {
                    path.append('[').append(step.getIndex()).append(']');
                } else {
                    path.append(path.isEmpty() ? "" : ".").append(name);
                }
            }
            problem = e instanceof UnrecognizedPropertyException ? "Unrecognized field" : "Invalid value";
            if (!path.isEmpty()) {
                problem += " " + path;
            }
        }
        TokenStreamLocation location = e.getLocation();
        // Absent when the value came from a tree instead of text
        return location == null || location.getLineNr() < 1
                ? problem
                : problem + " (line " + location.getLineNr() + ", column " + location.getColumnNr() + ")";
    }
}
