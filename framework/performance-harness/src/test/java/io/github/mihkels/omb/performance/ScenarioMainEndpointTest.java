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
package io.github.mihkels.omb.performance;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

class ScenarioMainEndpointTest {
    private static final String ENDPOINT = "http://127.0.0.1:12345";

    @Test
    @Timeout(60)
    void readerPollingForTheFileNeverSeesItEmpty(@TempDir Path directory) throws Exception {
        for (int i = 0; i < 200; i++) {
            Path file = directory.resolve("endpoint-" + i);
            // Polls the way the harness waits for a supervisor
            CompletableFuture<String> reader =
                    CompletableFuture.supplyAsync(() -> {
                        try {
                            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                            while (!Files.exists(file)) {
                                if (System.nanoTime() > deadline) {
                                    throw new IllegalStateException("No file written: " + file);
                                }
                                Thread.onSpinWait();
                            }
                            return Files.readString(file);
                        } catch (Exception e) {
                            throw new IllegalStateException(e);
                        }
                    });
            ScenarioMain.writeAtomically(file, ENDPOINT);
            assertEquals(ENDPOINT, reader.get(5, TimeUnit.SECONDS));
        }
        try (var files = Files.list(directory)) {
            assertFalse(files.anyMatch(f -> f.toString().endsWith(".tmp")));
        }
    }

    @Test
    void replacesAnExistingFile(@TempDir Path directory) throws Exception {
        Path file = directory.resolve("endpoint");
        Files.writeString(file, "stale");
        ScenarioMain.writeAtomically(file, ENDPOINT);
        assertEquals(ENDPOINT, Files.readString(file));
    }
}
