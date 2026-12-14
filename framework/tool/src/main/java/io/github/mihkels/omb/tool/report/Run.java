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
package io.github.mihkels.omb.tool.report;

import io.github.mihkels.omb.ClientStack;
import io.github.mihkels.omb.TestResult;
import io.github.mihkels.omb.worker.jackson.ObjectMappers;
import java.nio.file.Path;
import tools.jackson.databind.ObjectReader;

/**
 * One benchmark result file.
 *
 * @param name the file name, used to label the run in reports
 * @param result the parsed result
 */
record Run(String name, TestResult result) {
    // Unknown properties are ignored, so files written by older and newer versions both load
    private static final ObjectReader READER =
            ObjectMappers.DEFAULT.mapper().readerFor(TestResult.class);

    /**
     * Reads a result file.
     *
     * @throws tools.jackson.core.JacksonException if the file cannot be read or parsed
     * @throws IllegalArgumentException if the file is JSON but not a result, such as a --repeat
     *     summary
     */
    static Run read(Path file) {
        TestResult result = READER.readValue(file.toFile());
        // Unknown fields are ignored, so any JSON object parses. Version 2 results carry metadata,
        // version 1 results their per-period rates; a --repeat summary has neither.
        if (result.metadata == null && result.publishRate.isEmpty()) {
            throw new IllegalArgumentException(
                    file + " is not a benchmark result: it has neither metadata nor publishRate");
        }
        return new Run(String.valueOf(file.getFileName()), result);
    }

    /**
     * Whether the file has the run metadata and summary of schema version 2 or later. {@code
     * schemaVersion} cannot tell, because a version 1 file without the field reads back as the
     * current default.
     */
    boolean hasMetadata() {
        return result.metadata != null;
    }

    /** Returns the run's client stack, or {@link ClientStack#UNKNOWN} for legacy results. */
    ClientStack clientStack() {
        return ClientStack.of(result);
    }
}
