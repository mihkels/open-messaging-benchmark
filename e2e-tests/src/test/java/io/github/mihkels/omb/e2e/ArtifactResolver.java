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

import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;

final class ArtifactResolver {
    private static final int DOWNLOAD_ATTEMPTS = 6;

    private ArtifactResolver() {}

    static synchronized Path resolve(String name) throws Exception {
        Path root = Path.of(System.getProperty("omb.home"));
        Path manifest = root.resolve("e2e-tests/compose/artifacts.txt");
        List<String> rows = Files.readAllLines(manifest);
        for (String row : rows) {
            if (row.isBlank() || row.stripLeading().startsWith("#")) {
                continue;
            }
            String[] fields = row.split("\\|", -1);
            if (fields.length != 3) {
                throw new IllegalStateException("Invalid artifact manifest row: " + row);
            }
            if (fields[0].trim().equals(name)) {
                URI uri = URI.create(fields[1].trim());
                String checksum = fields[2].trim();
                String filename = Path.of(uri.getPath()).getFileName().toString();
                // Shared with run-e2e.sh, whose --fetch-artifacts option fills it before the CI lanes start
                Path cache = root.resolve("e2e-tests/target/e2e-cache").resolve(name);
                Files.createDirectories(cache);
                Path artifact = cache.resolve(filename);
                if (!Files.isRegularFile(artifact) || !sha256(artifact).equalsIgnoreCase(checksum)) {
                    download(uri, artifact, checksum);
                }
                return artifact;
            }
        }
        throw new IllegalArgumentException("Artifact is not listed in " + manifest + ": " + name);
    }

    private static void download(URI uri, Path target, String checksum) throws Exception {
        Path temporary = Files.createTempFile(target.getParent(), "artifact-", ".download");
        try {
            try (HttpClient client =
                    HttpClient.newBuilder()
                            .followRedirects(HttpClient.Redirect.NORMAL)
                            .connectTimeout(Duration.ofSeconds(30))
                            .build()) {
                HttpRequest request =
                        HttpRequest.newBuilder(uri).timeout(Duration.ofMinutes(5)).GET().build();
                // Maven Central throttles CI runners with 429, so throttling and server errors are retried
                for (int attempt = 1; ; attempt++) {
                    HttpResponse<InputStream> response =
                            client.send(request, HttpResponse.BodyHandlers.ofInputStream());
                    int status = response.statusCode();
                    try (InputStream input = response.body()) {
                        if (status == 200) {
                            Files.copy(input, temporary, StandardCopyOption.REPLACE_EXISTING);
                            break;
                        }
                    }
                    if ((status != 429 && status < 500) || attempt == DOWNLOAD_ATTEMPTS) {
                        throw new IllegalStateException("Downloading " + uri + " failed with HTTP " + status);
                    }
                    Thread.sleep(Duration.ofSeconds(10L * attempt));
                }
            }
            verify(temporary, checksum);
            Files.move(temporary, target, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(temporary);
        }
    }

    static void verify(Path artifact, String expected) throws Exception {
        String actual = sha256(artifact);
        if (!actual.equalsIgnoreCase(expected)) {
            throw new IllegalStateException(
                    "SHA-256 mismatch for " + artifact + ": expected " + expected + ", got " + actual);
        }
    }

    private static String sha256(Path artifact) throws Exception {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        try (InputStream input = new DigestInputStream(Files.newInputStream(artifact), digest)) {
            input.transferTo(OutputStream.nullOutputStream());
        }
        return HexFormat.of().formatHex(digest.digest());
    }
}
