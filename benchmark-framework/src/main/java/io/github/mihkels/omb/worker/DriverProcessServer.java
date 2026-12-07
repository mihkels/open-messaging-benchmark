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

import io.javalin.config.JavalinConfig;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.Set;
import java.util.function.Supplier;

/**
 * The HTTP API of a driver process started by {@link DriverProcess}: the {@link WorkerHandler}
 * routes and {@value HttpWorkerClient#METRICS_PATH}, all behind a per-process bearer token.
 *
 * <p>The supervisor hands over the token through a file in its owner-only work directory, never
 * through argv or the environment.
 */
final class DriverProcessServer implements AutoCloseable {
    static final String PORT_FILE = "port";
    static final String TOKEN_FILE = "token";

    private static final int TOKEN_BYTES = 32;
    private static final SecureRandom RANDOM = new SecureRandom();

    private final Supplier<String> metrics;
    private final WorkerHandler handler;

    /**
     * Creates the API of a driver process.
     *
     * @param worker the worker that runs the driver
     * @param metrics produces the Prometheus metrics of this process
     * @param token the token every request must carry
     */
    DriverProcessServer(Worker worker, Supplier<String> metrics, String token) {
        this.metrics = metrics;
        this.handler = new WorkerHandler(worker, new BearerTokenAuth(token, Set.of()));
    }

    /**
     * Generates a token for one driver process.
     *
     * @return {@value #TOKEN_BYTES} random bytes, base64url-encoded without padding
     */
    static String newToken() {
        byte[] bytes = new byte[TOKEN_BYTES];
        RANDOM.nextBytes(bytes);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    /**
     * Reads the token the supervisor wrote and deletes its file, so the token stays on disk only
     * until the driver process has started.
     *
     * @param tokenFile the token file
     * @return the token
     * @throws UncheckedIOException if the file cannot be read or deleted
     * @throws IllegalArgumentException if the file is blank
     */
    static String readToken(Path tokenFile) {
        boolean unreadable = false;
        try {
            return BearerTokenAuth.readTokenFile(tokenFile);
        } catch (UncheckedIOException e) {
            // Leave a file that cannot be read in place; a blank one is deleted like a valid one
            unreadable = true;
            throw e;
        } finally {
            if (!unreadable) {
                deleteTokenFile(tokenFile);
            }
        }
    }

    private static void deleteTokenFile(Path tokenFile) {
        try {
            Files.delete(tokenFile);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot delete driver process token file " + tokenFile, e);
        }
    }

    /**
     * Registers the driver process routes, with the token check ahead of every other handler.
     *
     * @param config the Javalin configuration
     */
    void configure(JavalinConfig config) {
        handler.configure(config);
        config.routes.get(HttpWorkerClient.METRICS_PATH, ctx -> ctx.result(metrics.get()));
    }

    /**
     * Closes the worker handler and with it the worker.
     *
     * @throws Exception if the worker cannot be closed
     */
    @Override
    public void close() throws Exception {
        handler.close();
    }
}
