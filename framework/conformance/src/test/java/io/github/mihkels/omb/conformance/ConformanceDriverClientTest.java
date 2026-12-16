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
package io.github.mihkels.omb.conformance;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import org.junit.jupiter.api.Test;

class ConformanceDriverClientTest {
    @Test
    void limitedBodyCollectsBodiesUpToTheLimit() throws Exception {
        ConformanceDriverClient.LimitedBody body = new ConformanceDriverClient.LimitedBody(5);
        body.onSubscribe(new NoopSubscription());
        body.onNext(List.of(utf8("ab"), utf8("cde")));
        body.onComplete();
        assertThat(body.getBody().toCompletableFuture().get()).isEqualTo("abcde");
    }

    @Test
    void limitedBodyFailsAndCancelsOnceTheLimitIsExceeded() {
        NoopSubscription subscription = new NoopSubscription();
        ConformanceDriverClient.LimitedBody body = new ConformanceDriverClient.LimitedBody(4);
        body.onSubscribe(subscription);
        body.onNext(List.of(utf8("abc"), utf8("de")));
        assertThat(subscription.cancelled).isTrue();
        assertThatThrownBy(() -> body.getBody().toCompletableFuture().get())
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(ConformanceDriverClient.ResponseTooLarge.class);
    }

    private static ByteBuffer utf8(String text) {
        return ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8));
    }

    private static final class NoopSubscription implements Flow.Subscription {
        private boolean cancelled;

        @Override
        public void request(long n) {
            // demand is unbounded in the subscriber under test
        }

        @Override
        public void cancel() {
            cancelled = true;
        }
    }
}
