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
package io.github.mihkels.omb.driver.natsstreaming;

import io.github.mihkels.omb.driver.BenchmarkProducer;
import io.github.mihkels.omb.driver.PublicationLifecycle;
import io.nats.streaming.AckHandler;
import io.nats.streaming.StreamingConnection;
import java.io.IOException;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeoutException;

public class NatsStreamingBenchmarkProducer implements BenchmarkProducer {
    private final StreamingConnection natsStreamingPublisher;
    private final String topic;
    private final Set<CompletableFuture<Void>> unacknowledged;
    private final PublicationLifecycle lifecycle =
            new PublicationLifecycle("NATS Streaming producer");

    public NatsStreamingBenchmarkProducer(StreamingConnection natsStreamingPublisher, String topic) {
        this(natsStreamingPublisher, topic, ConcurrentHashMap.newKeySet());
    }

    /**
     * Creates a producer on a shared connection.
     *
     * @param natsStreamingPublisher the connection, owned by the driver
     * @param topic the channel to publish to
     * @param unacknowledged holds a future for each message until the client acknowledges or expires
     *     it, which can be after this producer has closed
     */
    NatsStreamingBenchmarkProducer(
            StreamingConnection natsStreamingPublisher,
            String topic,
            Set<CompletableFuture<Void>> unacknowledged) {
        this.natsStreamingPublisher = natsStreamingPublisher;
        this.topic = topic;
        this.unacknowledged = unacknowledged;
    }

    @Override
    public CompletableFuture<Void> sendAsync(Optional<String> key, byte[] payload) {
        byte[] ownedPayload;
        try {
            ownedPayload = payload.clone();
        } catch (Exception e) {
            return CompletableFuture.failedFuture(e);
        }
        return lifecycle.publish(settle -> publish(ownedPayload, settle));
    }

    private void publish(byte[] ownedPayload, PublicationLifecycle.Settle settle)
            throws IOException, InterruptedException, TimeoutException {
        CompletableFuture<String> expectedGuid = new CompletableFuture<>();
        CompletableFuture<Void> acknowledged = new CompletableFuture<>();
        unacknowledged.add(acknowledged);
        AckHandler acb = ackHandler(settle, expectedGuid, acknowledged);
        // The client may clear the caller's interrupt status while publishing
        boolean wasInterrupted = Thread.currentThread().isInterrupted();
        try {
            String guid = natsStreamingPublisher.publish(topic, ownedPayload, acb);
            if (guid == null || guid.isEmpty()) {
                throw new IllegalStateException("Expected non-empty guid to be returned.");
            }
            expectedGuid.complete(guid);
        } catch (Exception e) {
            // The client never calls the handler of a message it refused
            endWait(acknowledged);
            throw e;
        } finally {
            if (wasInterrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    // Futures compare by identity, so removing one by reference is well defined
    @SuppressWarnings("UndefinedEquals")
    private void endWait(CompletableFuture<Void> acknowledged) {
        unacknowledged.remove(acknowledged);
        acknowledged.complete(null);
    }

    private AckHandler ackHandler(
            PublicationLifecycle.Settle settle,
            CompletableFuture<String> expectedGuid,
            CompletableFuture<Void> acknowledged) {
        return (s, e) -> {
            endWait(acknowledged);
            if (e != null) {
                settle.complete(e);
                return;
            }
            expectedGuid.thenAccept(guid -> {
                if (guid.equals(s)) {
                    settle.complete(null);
                } else {
                    settle.complete(new IllegalStateException("guid != nuid"));
                }
            });
        };
    }

    @Override
    public void close() {
        lifecycle.close();
    }
}
