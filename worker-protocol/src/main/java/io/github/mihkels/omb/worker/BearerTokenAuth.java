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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.jspecify.annotations.Nullable;

/**
 * Authenticates worker HTTP requests against a shared {@code Authorization: Bearer <token>} header.
 */
public final class BearerTokenAuth {
    /** Environment variable that holds the shared worker token. */
    public static final String TOKEN_ENV = "OMB_WORKER_TOKEN";

    public static final String AUTHORIZATION = "Authorization";
    public static final String BEARER_PREFIX = "Bearer ";

    private static final int TOKEN_BYTES = 32;
    private static final SecureRandom RANDOM = new SecureRandom();

    private final byte[] expected;
    private final Set<String> openPaths;

    /**
     * Creates an authenticator that requires {@code token} on every path except {@code openPaths}.
     *
     * @param token the expected token; must not be blank
     * @param openPaths exact request paths served without a token, such as {@code /metrics}
     */
    public BearerTokenAuth(String token, Set<String> openPaths) {
        if (token.isBlank()) {
            throw new IllegalArgumentException("Worker token must not be blank");
        }
        this.expected = token.getBytes(StandardCharsets.UTF_8);
        this.openPaths = Set.copyOf(openPaths);
    }

    /**
     * Returns whether a request to {@code path} carrying {@code authorization} is authorized.
     *
     * @param path the request path
     * @param authorization the {@code Authorization} header value, or {@code null}
     * @return {@code true} when {@code path} is open or {@code authorization} matches the token
     */
    public boolean isAuthorized(String path, @Nullable String authorization) {
        return openPaths.contains(path) || matches(authorization);
    }

    public boolean matches(@Nullable String authorization) {
        if (authorization == null
                || authorization.length() < BEARER_PREFIX.length()
                || !authorization.regionMatches(true, 0, BEARER_PREFIX, 0, BEARER_PREFIX.length())) {
            return false;
        }
        byte[] presented =
                authorization.substring(BEARER_PREFIX.length()).getBytes(StandardCharsets.UTF_8);
        return MessageDigest.isEqual(expected, presented);
    }

    /**
     * Generates a per-process bearer token.
     *
     * @return {@value #TOKEN_BYTES} random bytes, base64url-encoded without padding
     */
    public static String newToken() {
        byte[] bytes = new byte[TOKEN_BYTES];
        RANDOM.nextBytes(bytes);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    /**
     * Resolves the shared worker token from {@code tokenFile} if given, otherwise from the {@value
     * #TOKEN_ENV} environment variable. The token is trimmed; a blank result means no token.
     *
     * @param environment the process environment, usually {@link System#getenv()}
     * @param tokenFile a file holding the token, or {@code null}
     * @return the token, or empty when none is configured
     * @throws IllegalArgumentException when {@code tokenFile} is given but blank
     * @throws UncheckedIOException when {@code tokenFile} cannot be read
     */
    public static Optional<String> resolveToken(
            Map<String, String> environment, @Nullable Path tokenFile) {
        if (tokenFile != null) {
            return Optional.of(readTokenFile(tokenFile));
        }
        String token = environment.get(TOKEN_ENV);
        if (token == null || token.isBlank()) {
            return Optional.empty();
        }
        return Optional.of(token.strip());
    }

    /**
     * Reads a bearer token from {@code tokenFile} as UTF-8, stripped of surrounding whitespace.
     *
     * @param tokenFile a file holding the token
     * @return the token, never blank
     * @throws IllegalArgumentException when the file is blank
     * @throws UncheckedIOException when the file cannot be read
     */
    public static String readTokenFile(Path tokenFile) {
        String token;
        try {
            token = Files.readString(tokenFile, StandardCharsets.UTF_8).strip();
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot read token file " + tokenFile, e);
        }
        if (token.isEmpty()) {
            throw new IllegalArgumentException("Token file " + tokenFile + " is empty");
        }
        return token;
    }
}
