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
package io.github.mihkels.omb.e2e;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sun.net.httpserver.HttpServer;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import org.junit.jupiter.api.Test;

class ArtifactResolverIT extends BaseE2eIT {
    @Test
    void rejectsACorruptCachedArtifact() throws Exception {
        Path artifact = tempDir.resolve("provider.jar");
        Files.writeString(artifact, "not the pinned artifact");
        assertThatThrownBy(() ->
                        ArtifactResolver.verify(
                                artifact, "0000000000000000000000000000000000000000000000000000000000000000"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("SHA-256 mismatch");
    }

    @Test
    void replacesACachedArtifactWhenItsPinChanges() throws Exception {
        byte[] current = "current".getBytes(UTF_8);
        HttpServer server =
                HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext(
                "/provider.jar",
                exchange -> {
                    exchange.sendResponseHeaders(200, current.length);
                    try (var body = exchange.getResponseBody()) {
                        body.write(current);
                    }
                });
        server.start();
        String home = System.getProperty("omb.home");
        try {
            String url = "http://127.0.0.1:" + server.getAddress().getPort() + "/provider.jar";
            String checksum =
                    HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(current));
            Path manifest = tempDir.resolve("e2e-tests/compose/artifacts.txt");
            Files.createDirectories(manifest.getParent());
            Files.writeString(manifest, "provider | " + url + " | " + checksum + "\n");
            Path cached = tempDir.resolve("e2e-tests/target/e2e-cache/provider/provider.jar");
            Files.createDirectories(cached.getParent());
            Files.writeString(cached, "older pin");
            System.setProperty("omb.home", tempDir.toString());

            assertThat(ArtifactResolver.resolve("provider")).isEqualTo(cached).hasBinaryContent(current);
        } finally {
            System.setProperty("omb.home", home);
            server.stop(0);
        }
    }
}
