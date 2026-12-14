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
package io.github.mihkels.omb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.github.mihkels.omb.utils.SecretRedaction;
import io.github.mihkels.omb.worker.Worker;
import io.github.mihkels.omb.worker.commands.DriverCapabilities;
import io.github.mihkels.omb.worker.commands.DriverInfo;
import io.github.mihkels.omb.worker.commands.SdkInfo;
import io.github.mihkels.omb.worker.commands.WorkerHealth;
import io.github.mihkels.omb.worker.jackson.ObjectMappers;
import java.nio.file.Path;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ResultMetadataTest {
    /** The JVM option rule that {@link SecretRedaction#redactString(String)} replaced. */
    private static final Pattern FORMER_JVM_OPTION = Pattern.compile("^(--?D?)([^=]+)=(.*)$");

    private static final List<Path> NO_GIT = List.of(Path.of("/nonexistent/git"));

    private static String formerRedactJvmOption(String option) {
        Matcher matcher = FORMER_JVM_OPTION.matcher(option);
        if (!matcher.matches() || !SecretRedaction.isSecretKey(matcher.group(2))) {
            return option;
        }
        return matcher.group(1) + matcher.group(2) + "=" + SecretRedaction.REDACTED;
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "-Dkafka.sasl.jaas.config=secret",
                "-Dfoo.password=x",
                "-Dpassword=hunter2",
                "-DredisPass=x",
                "-Ddb.pwd=x",
                "-Dapi.key=a:b",
                "-Dtoken=a=b=c",
                "-Dsecret=amqp://u:p@h",
                "--apiKey=abc",
                "--client-secret=abc",
                "-authToken=abc",
                "--DaccessKey=abc",
                "-Xmx1g",
                "-XX:+UseZGC",
                "-XX:MaxRAMPercentage=75",
                "-Dtopic=password",
                "-Dfile.encoding=UTF-8",
                "-Dpassword",
                "--add-opens=java.base/java.lang=ALL-UNNAMED",
                "-Xlog:gc*:file=gc.log",
                "-agentlib:jdwp=transport=dt_socket,server=y,suspend=n"
            })
    void redactStringMasksEveryJvmOptionTheFormerRuleMasked(String option) {
        assertThat(SecretRedaction.redactString(option)).isEqualTo(formerRedactJvmOption(option));
    }

    @Test
    void redactStringAlsoMasksUriPasswordsInJvmOptions() {
        assertThat(formerRedactJvmOption("-Dbroker.url=amqp://u:p@h:5672"))
                .isEqualTo("-Dbroker.url=amqp://u:p@h:5672");
        assertThat(SecretRedaction.redactString("-Dbroker.url=amqp://u:p@h:5672"))
                .isEqualTo("-Dbroker.url=amqp://u:[REDACTED]@h:5672");
    }

    @Test
    void constructorRedactsDriverConfigIntoAnUnmodifiableMapInOrder() {
        Map<String, Object> config = new LinkedHashMap<>();
        config.put("name", "driver");
        config.put("password", "driver-password");
        config.put("authToken", "driver-token");
        config.put("nested", Map.of("clientSecret", "driver-secret", "username", "user"));

        ResultMetadata metadata =
                new ResultMetadata(
                        "run",
                        "start",
                        "end",
                        "1.2.3",
                        "abc",
                        "25",
                        "",
                        1,
                        new Workload(),
                        config,
                        List.of(),
                        null,
                        null);

        assertThat(metadata.driverConfig())
                .containsExactly(
                        Map.entry("name", "driver"),
                        Map.entry("password", "[REDACTED]"),
                        Map.entry("authToken", "[REDACTED]"),
                        Map.entry("nested", Map.of("clientSecret", "[REDACTED]", "username", "user")));
        assertThat(metadata.driverConfig()).isSameAs(metadata.driverConfig());
        Map<String, Object> redacted = metadata.driverConfig();
        assertThatThrownBy(() -> redacted.put("password", "x"))
                .isInstanceOf(UnsupportedOperationException.class);
        config.put("password", "changed");
        assertThat(metadata.driverConfig()).containsEntry("password", "[REDACTED]");
    }

    @Test
    void gitCommitPrefersPropertyThenGitCommitThenGithubSha() {
        Map<String, String> env = Map.of("GIT_COMMIT", "env-commit", "GITHUB_SHA", "github-sha");

        assertThat(ResultMetadata.resolveGitCommit("prop", env, NO_GIT)).isEqualTo("prop");
        assertThat(ResultMetadata.resolveGitCommit(null, env, NO_GIT)).isEqualTo("env-commit");
        assertThat(ResultMetadata.resolveGitCommit(null, Map.of("GITHUB_SHA", "github-sha"), NO_GIT))
                .isEqualTo("github-sha");
    }

    @Test
    void gitCommitFallsBackToGitWhenNothingIsConfigured() {
        assertThat(ResultMetadata.resolveGitCommit(null, Map.of(), NO_GIT)).isEqualTo("unknown");
        assertThat(ResultMetadata.resolveGitCommit(" ", Map.of("GIT_COMMIT", "env-commit"), NO_GIT))
                .isEqualTo("unknown");
        assertThat(ResultMetadata.resolveGitCommit(null, Map.of("GIT_COMMIT", ""), NO_GIT))
                .isEqualTo("unknown");
    }

    @Test
    void recordsAndRoundTripsWorkerStackFromInfoWithHealthFallback() {
        Worker infoWorker = mock(Worker.class);
        when(infoWorker.info())
                .thenReturn(
                        Optional.of(
                                new DriverInfo(
                                        1,
                                        new SdkInfo("rust", "0.1.0"),
                                        "rust",
                                        "librdkafka 2.16.0",
                                        new DriverCapabilities(true, false, true))));

        ResultMetadata fromInfo =
                ResultMetadata.create(
                        "run-1",
                        Instant.parse("2026-01-01T00:00:00Z"),
                        Instant.parse("2026-01-01T00:01:00Z"),
                        infoWorker,
                        new Workload(),
                        Map.of(),
                        List.of());
        assertThat(fromInfo.workerRuntime()).isEqualTo("rust");
        assertThat(fromInfo.workerSdk()).isEqualTo("rust 0.1.0");
        assertThat(fromInfo.workerClient()).isEqualTo("librdkafka 2.16.0");

        var mapper = ObjectMappers.DEFAULT.mapper();
        String json = mapper.writeValueAsString(fromInfo);
        ResultMetadata roundTripped = mapper.readValue(json, ResultMetadata.class);
        assertThat(roundTripped.runId()).isEqualTo("run-1");
        assertThat(roundTripped.workerRuntime()).isEqualTo("rust");
        assertThat(roundTripped.workerSdk()).isEqualTo("rust 0.1.0");
        assertThat(roundTripped.workerClient()).isEqualTo("librdkafka 2.16.0");

        Worker legacyWorker = mock(Worker.class);
        when(legacyWorker.info()).thenReturn(Optional.empty());
        when(legacyWorker.health())
                .thenReturn(
                        new WorkerHealth(
                                true,
                                WorkerHealth.DriverState.RUNNING,
                                null,
                                null,
                                null,
                                "rust",
                                "librdkafka 2.16.0"));
        ResultMetadata fromHealth =
                ResultMetadata.create(
                        "run-2",
                        Instant.parse("2026-01-01T00:00:00Z"),
                        Instant.parse("2026-01-01T00:01:00Z"),
                        legacyWorker,
                        new Workload(),
                        Map.of(),
                        List.of());
        assertThat(fromHealth.workerRuntime()).isEqualTo("rust");
        assertThat(fromHealth.workerSdk()).isNull();
        assertThat(fromHealth.workerClient()).isEqualTo("librdkafka 2.16.0");
        assertThat(mapper.writeValueAsString(fromHealth)).doesNotContain("workerSdk");

        ClientStack stack = ClientStack.of(fromInfo);
        assertThat(stack.isUnknown()).isFalse();
        assertThat(stack.displayLabel()).isEqualTo("rust / rust 0.1.0 / librdkafka 2.16.0");
        assertThat(ClientStack.of((TestResult) null)).isEqualTo(ClientStack.UNKNOWN);
        assertThat(ClientStack.UNKNOWN.isUnknown()).isTrue();
        assertThat(ClientStack.UNKNOWN.displayLabel()).isEqualTo("unknown");
        assertThat(new ClientStack(" ", "", null)).isEqualTo(ClientStack.UNKNOWN);
        assertThat(ClientStack.UNKNOWN.withoutVersions()).isEqualTo(ClientStack.UNKNOWN);
        assertThat(
                        new ClientStack(
                                        "java,rust",
                                        "java 0.6.0,java 0.7.0-SNAPSHOT,rust 0.1.0",
                                        "kafka-clients 4.0.0 / pulsar-client 4.1.2,librdkafka v2.16.0,nsq-client")
                                .withoutVersions())
                .isEqualTo(
                        new ClientStack(
                                "java,rust", "java,rust", "kafka-clients / pulsar-client,librdkafka,nsq-client"));
    }
}
