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
import static org.assertj.core.api.Assertions.catchThrowable;

import io.github.mihkels.omb.worker.commands.ConsumerAssignment;
import io.github.mihkels.omb.worker.commands.ErrorResponse;
import io.github.mihkels.omb.worker.commands.ProducerWorkAssignment;
import io.github.mihkels.omb.worker.commands.RunPhase;
import io.github.mihkels.omb.worker.commands.TopicsInfo;
import io.github.mihkels.omb.worker.jackson.ObjectMappers;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

class ErrorResponsesTest {

    @Test
    void describesMappingFailuresWithoutJavaTypes() {
        assertThat(mappingError("{\"numberOfTopics\":\n\"many\"}", TopicsInfo.class))
                .startsWith("Invalid value numberOfTopics (line 2, column ");
        assertThat(mappingError("{\"payloadWeights\":[1,\"x\"]}", ProducerWorkAssignment.class))
                .startsWith("Invalid value payloadWeights[1] (line 1, column ");
        assertThat(mappingError("\"LUNCH\"", RunPhase.class)).startsWith("Invalid value (line 1");
        assertThat(mappingError("{\"numberOfTopics\":]", TopicsInfo.class))
                .startsWith("Unexpected character (']'");
        // A failed check in a constructor stays readable
        assertThat(mappingError("{\"kind\":\"internal\",\"message\":\" \"}", ErrorResponse.class))
                .contains("| caused by: Error message must not be blank");
    }

    @Test
    void namesAnUnrecognizedField() {
        ObjectMapper strict =
                JsonMapper.builder().enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES).build();

        assertThatThrownBy(() -> strict.readValue("{\"topics\":1}", TopicsInfo.class))
                .satisfies(e ->
                        assertThat(ErrorResponses.of(ErrorResponse.Kind.INVALID_REQUEST, e).message())
                                .startsWith("Unrecognized field topics (line 1, column "));
    }

    @Test
    void leavesOutTheClassNameAnExceptionCopiesFromItsCause() {
        ErrorResponse wrapped =
                ErrorResponses.of(
                        ErrorResponse.Kind.INTERNAL,
                        new CompletionException(new IllegalStateException("broker is down")));
        assertThat(wrapped.message()).isEqualTo("caused by: broker is down");

        ErrorResponse silent =
                ErrorResponses.of(
                        ErrorResponse.Kind.INTERNAL, new RuntimeException(new TimeoutException()));
        assertThat(silent.message()).isEqualTo("Internal server error");
    }

    @Test
    void describesAValueReadFromATreeWithoutAPosition() {
        ObjectMapper mapper = ObjectMappers.DEFAULT.mapper();
        JsonNode tree = mapper.readTree("{\"topicsSubscriptions\":[{\"topic\":[]}]}");

        Throwable failure = catchThrowable(() -> mapper.treeToValue(tree, ConsumerAssignment.class));

        assertThat(ErrorResponses.of(ErrorResponse.Kind.INVALID_REQUEST, failure).message())
                .isEqualTo("Invalid value topicsSubscriptions[0].topic");
    }

    @Test
    void joinsCausesAndSuppressedFailuresOnce() {
        IllegalStateException failure =
                new IllegalStateException("send failed", new IllegalStateException("no leader"));
        failure.addSuppressed(new IllegalStateException("close failed"));
        failure.addSuppressed(failure.getCause());

        assertThat(ErrorResponses.of(ErrorResponse.Kind.INTERNAL, failure))
                .isEqualTo(
                        new ErrorResponse(
                                ErrorResponse.Kind.INTERNAL,
                                "send failed | caused by: no leader | suppressed: close failed"));
    }

    @Test
    void namesTheKindWhenAFailureHasNoMessage() {
        RuntimeException blank = new RuntimeException(" ");

        assertThat(ErrorResponses.of(ErrorResponse.Kind.INVALID_REQUEST, blank).message())
                .isEqualTo("Invalid request");
        assertThat(ErrorResponses.of(ErrorResponse.Kind.UNSUPPORTED, blank).message())
                .isEqualTo("Unsupported capability");
        assertThat(ErrorResponses.of(ErrorResponse.Kind.INTERNAL, blank).message())
                .isEqualTo("Internal server error");
    }

    private static String mappingError(String json, Class<?> type) {
        String message =
                ErrorResponses.of(
                                ErrorResponse.Kind.INVALID_REQUEST,
                                catchThrowable(() -> ObjectMappers.DEFAULT.mapper().readValue(json, type)))
                        .message();
        assertThat(message).doesNotContain("io.github", "java.", "TopicsInfo", "RunPhase");
        return message;
    }
}
