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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

class BearerTokenAuthTest {
    private static final String TOKEN = "s3cret-tökén";

    @TempDir Path directory;

    private final BearerTokenAuth auth = new BearerTokenAuth(TOKEN, Set.of());

    @Test
    void acceptsTheConfiguredTokenWithAnyCaseScheme() {
        assertThat(auth.matches("Bearer " + TOKEN)).isTrue();
        assertThat(auth.matches("bearer " + TOKEN)).isTrue();
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(
            strings = {
                "",
                "Bearer",
                "Bearer ",
                "Bearer wrong",
                "Bearer s3cret-tökén ",
                "Bearer s3cret-töké",
                "Basic czNjcmV0",
                "s3cret-tökén",
                "Bearer  s3cret-tökén"
            })
    void rejectsMissingWrongAndMalformedHeaders(String header) {
        assertThat(auth.matches(header)).isFalse();
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "  "})
    void rejectsBlankTokens(String token) {
        assertThatThrownBy(() -> new BearerTokenAuth(token, Set.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void resolvesTokenFromEnvironmentTrimmed() {
        assertThat(BearerTokenAuth.resolveToken(Map.of(BearerTokenAuth.TOKEN_ENV, " abc\n"), null))
                .contains("abc");
        assertThat(BearerTokenAuth.resolveToken(Map.of(BearerTokenAuth.TOKEN_ENV, "  "), null))
                .isEmpty();
        assertThat(BearerTokenAuth.resolveToken(Map.of(), null)).isEmpty();
    }

    @Test
    void tokenFileOverridesEnvironmentAndIsTrimmed() throws Exception {
        Path file = Files.writeString(directory.resolve("token"), "  from-file\n");
        assertThat(BearerTokenAuth.resolveToken(Map.of(BearerTokenAuth.TOKEN_ENV, "env"), file))
                .contains("from-file");
    }

    @Test
    void readsTokenFileAsUtf8AndStripsIt() throws Exception {
        Path file =
                Files.writeString(directory.resolve("token"), "\t t\u00f6ken \n", StandardCharsets.UTF_8);
        assertThat(BearerTokenAuth.readTokenFile(file)).isEqualTo("t\u00f6ken");
    }

    @Test
    void readTokenFileRejectsBlankOrMissingFileNamingIt() throws Exception {
        Path blank = Files.writeString(directory.resolve("blank"), " \n");
        assertThatThrownBy(() -> BearerTokenAuth.readTokenFile(blank))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Token file " + blank + " is empty");
        Path missing = directory.resolve("missing");
        assertThatThrownBy(() -> BearerTokenAuth.readTokenFile(missing))
                .isInstanceOf(UncheckedIOException.class)
                .hasMessage("Cannot read token file " + missing);
    }

    @Test
    void rejectsEmptyOrMissingTokenFile() throws Exception {
        Path empty = Files.writeString(directory.resolve("empty"), " \n");
        assertThatThrownBy(() -> BearerTokenAuth.resolveToken(Map.of(), empty))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("empty");
        Path missing = directory.resolve("missing");
        assertThatThrownBy(() -> BearerTokenAuth.resolveToken(Map.of(), missing))
                .isInstanceOf(UncheckedIOException.class);
    }

    @Test
    void generatesDistinctUrlSafeTokensOfAtLeast32Bytes() {
        Set<String> tokens = new HashSet<>();
        for (int i = 0; i < 100; i++) {
            String token = BearerTokenAuth.newToken();
            assertThat(token).matches("[A-Za-z0-9_-]+");
            assertThat(Base64.getUrlDecoder().decode(token)).hasSizeGreaterThanOrEqualTo(32);
            tokens.add(token);
        }
        assertThat(tokens).hasSize(100);
    }

    @Test
    void allowsOpenPathsWithoutToken() {
        BearerTokenAuth withOpenPath = new BearerTokenAuth(TOKEN, Set.of("/health"));
        assertThat(withOpenPath.isAuthorized("/health", null)).isTrue();
        assertThat(withOpenPath.isAuthorized("/info", null)).isFalse();
        assertThat(withOpenPath.isAuthorized("/info", "Bearer " + TOKEN)).isTrue();
    }
}
