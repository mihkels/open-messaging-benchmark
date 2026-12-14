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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.mihkels.omb.driver.BenchmarkConsumer;
import io.github.mihkels.omb.driver.BenchmarkProducer;
import io.github.mihkels.omb.driver.ConsumerCallback;
import io.nats.streaming.AckHandler;
import io.nats.streaming.Message;
import io.nats.streaming.MessageHandler;
import io.nats.streaming.StreamingConnection;
import io.nats.streaming.Subscription;
import io.nats.streaming.SubscriptionOptions;
import java.io.IOException;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.ArgumentCaptor;

@Timeout(10)
class NatsStreamingBenchmarkDriverTest {
    @Test
    void consumerCallbackConvertsNanosecondTimestampToMilliseconds() throws Exception {
        StreamingConnection connection = mock(StreamingConnection.class);
        Subscription subscription = mock(Subscription.class);
        when(connection.subscribe(
                        anyString(), anyString(), any(MessageHandler.class), any(SubscriptionOptions.class)))
                .thenReturn(subscription);
        NatsStreamingBenchmarkDriver driver =
                new NatsStreamingBenchmarkDriver((cluster, client, options) -> connection);
        ConsumerCallback callback = mock(ConsumerCallback.class);

        BenchmarkConsumer consumer = driver.createConsumer("topic", "group", callback).join();

        ArgumentCaptor<MessageHandler> handler = ArgumentCaptor.forClass(MessageHandler.class);
        verify(connection)
                .subscribe(anyString(), anyString(), handler.capture(), any(SubscriptionOptions.class));
        Message message = mock(Message.class);
        byte[] payload = {1, 2, 3};
        when(message.getData()).thenReturn(payload);
        when(message.getTimestamp()).thenReturn(TimeUnit.MILLISECONDS.toNanos(1234L));
        handler.getValue().onMessage(message);

        verify(callback).messageReceived(payload, 1234L);
        consumer.close();
        verify(connection).close();
    }

    @Test
    void producerConnectionFailureIsAnExceptionalFuture() {
        IOException failure = new IOException("connect failed");
        NatsStreamingBenchmarkDriver driver =
                new NatsStreamingBenchmarkDriver((cluster, client, options) -> {
                    throw failure;
                });
        CompletableFuture<BenchmarkProducer> future = driver.createProducer("topic");
        assertThat(future).isNotNull();
        assertThatThrownBy(future::join).hasCause(failure);
    }

    @Test
    void interruptedConnectionPreservesTheInterrupt() {
        InterruptedException failure = new InterruptedException("interrupted");
        NatsStreamingBenchmarkDriver driver =
                new NatsStreamingBenchmarkDriver((cluster, client, options) -> {
                    throw failure;
                });
        try {
            assertThatThrownBy(() -> driver.createProducer("topic").join()).hasCause(failure);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void failedSubscriptionClosesConnectionAndPreservesBothFailures() throws Exception {
        StreamingConnection connection = mock(StreamingConnection.class);
        IOException subscribeFailure = new IOException("subscribe failed");
        IOException closeFailure = new IOException("close failed");
        when(connection.subscribe(
                        anyString(), anyString(), any(MessageHandler.class), any(SubscriptionOptions.class)))
                .thenThrow(subscribeFailure);
        doThrow(closeFailure).when(connection).close();
        NatsStreamingBenchmarkDriver driver =
                new NatsStreamingBenchmarkDriver((cluster, client, options) -> connection);

        CompletableFuture<BenchmarkConsumer> future =
                driver.createConsumer("topic", "group", mock(ConsumerCallback.class));
        assertThat(future).isNotNull();
        assertThatThrownBy(() -> future.get(2, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCause(subscribeFailure);
        assertThat(subscribeFailure.getSuppressed()).containsExactly(closeFailure);
        verify(connection).close();
    }

    @Test
    void failedConsumerCreationCleansUpOnlyWhatWasOpened() throws Exception {
        IOException connectFailure = new IOException("connect failed");
        NatsStreamingBenchmarkDriver refused =
                new NatsStreamingBenchmarkDriver((cluster, client, options) -> {
                    throw connectFailure;
                });
        assertThatThrownBy(() -> refused.createConsumer("t", "g", mock(ConsumerCallback.class)).join())
                .hasCause(connectFailure);
        assertThat(connectFailure.getSuppressed()).isEmpty();

        IOException sameFailure = new IOException("subscribe and close failed");
        StreamingConnection reused = failingSubscription(sameFailure);
        doThrow(sameFailure).when(reused).close();
        assertThatThrownBy(() -> consumerOn(reused).join()).hasCause(sameFailure);
        assertThat(sameFailure.getSuppressed()).isEmpty();

        IOException cleanFailure = new IOException("subscribe failed");
        StreamingConnection clean = failingSubscription(cleanFailure);
        assertThatThrownBy(() -> consumerOn(clean).join()).hasCause(cleanFailure);
        assertThat(cleanFailure.getSuppressed()).isEmpty();
        verify(clean).close();

        IOException interruptedClose = new IOException("subscribe failed before interrupt");
        InterruptedException closeInterrupt = new InterruptedException("close interrupted");
        StreamingConnection interrupting = failingSubscription(interruptedClose);
        doThrow(closeInterrupt).when(interrupting).close();
        try {
            assertThatThrownBy(() -> consumerOn(interrupting).join()).hasCause(interruptedClose);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
        assertThat(interruptedClose.getSuppressed()).containsExactly(closeInterrupt);
    }

    private static StreamingConnection failingSubscription(Exception failure) throws Exception {
        StreamingConnection connection = mock(StreamingConnection.class);
        when(connection.subscribe(
                        anyString(), anyString(), any(MessageHandler.class), any(SubscriptionOptions.class)))
                .thenThrow(failure);
        return connection;
    }

    private static CompletableFuture<BenchmarkConsumer> consumerOn(StreamingConnection connection) {
        return new NatsStreamingBenchmarkDriver((cluster, client, options) -> connection)
                .createConsumer("topic", "group", mock(ConsumerCallback.class));
    }

    @Test
    void producerHandlesShareTheDriverOwnedConnection() throws Exception {
        StreamingConnection connection = mock(StreamingConnection.class);
        AtomicInteger connections = new AtomicInteger();
        NatsStreamingBenchmarkDriver driver =
                new NatsStreamingBenchmarkDriver((cluster, client, options) -> {
                    connections.incrementAndGet();
                    return connection;
                });
        BenchmarkProducer first = driver.createProducer("one").join();
        BenchmarkProducer second = driver.createProducer("two").join();
        first.close();
        second.close();
        verify(connection, never()).close();
        driver.close();
        driver.close();
        assertThat(connections).hasValue(1);
        verify(connection, times(1)).close();
        assertThatThrownBy(() -> driver.createProducer("after-close").join())
                .hasCauseInstanceOf(IllegalStateException.class);
    }

    @Test
    void closeWaitsForAcknowledgementsOfClosedProducers() throws Exception {
        Map<String, AckHandler> unacknowledged = new ConcurrentHashMap<>();
        StreamingConnection connection = connectionTracking(unacknowledged);
        NatsStreamingBenchmarkDriver driver =
                new NatsStreamingBenchmarkDriver((cluster, client, options) -> connection);
        BenchmarkProducer first = driver.createProducer("one").join();
        BenchmarkProducer second = driver.createProducer("two").join();
        first.sendAsync(Optional.empty(), new byte[] {1});
        second.sendAsync(Optional.empty(), new byte[] {2});
        first.close();
        second.close();
        CompletableFuture.delayedExecutor(200, TimeUnit.MILLISECONDS)
                .execute(() ->
                        unacknowledged
                                .keySet()
                                .forEach(guid -> {
                                    AckHandler handler = unacknowledged.remove(guid);
                                    handler.onAck(guid, null);
                                }));

        driver.close();

        verify(connection).close();
    }

    @Test
    void closeStillClosesTheConnectionWhenAcknowledgementsNeverArrive() throws Exception {
        StreamingConnection connection = mock(StreamingConnection.class);
        when(connection.publish(anyString(), any(byte[].class), any(AckHandler.class)))
                .thenReturn("message-id");
        NatsStreamingBenchmarkDriver driver =
                new NatsStreamingBenchmarkDriver(
                        (cluster, client, options) -> connection, Duration.ofMillis(50));
        BenchmarkProducer producer = driver.createProducer("topic").join();
        producer.sendAsync(Optional.empty(), new byte[] {1});
        producer.close();

        driver.close();

        verify(connection).close();
    }

    @Test
    void interruptedCloseStillClosesTheConnection() throws Exception {
        Map<String, AckHandler> unacknowledged = new ConcurrentHashMap<>();
        StreamingConnection connection = connectionTracking(unacknowledged);
        NatsStreamingBenchmarkDriver driver =
                new NatsStreamingBenchmarkDriver((cluster, client, options) -> connection);
        BenchmarkProducer producer = driver.createProducer("topic").join();
        producer.sendAsync(Optional.empty(), new byte[] {1});
        producer.close();

        Thread.currentThread().interrupt();
        try {
            assertThatThrownBy(driver::close)
                    .isInstanceOf(InterruptedException.class)
                    .hasSuppressedException(new NullPointerException("ac.ch"));
        } finally {
            Thread.interrupted();
        }
        verify(connection).close();
    }

    @Test
    void closeDoesNotWaitForRejectedPublications() throws Exception {
        StreamingConnection connection = mock(StreamingConnection.class);
        when(connection.publish(anyString(), any(byte[].class), any(AckHandler.class)))
                .thenThrow(new IllegalArgumentException("payload too large"));
        NatsStreamingBenchmarkDriver driver =
                new NatsStreamingBenchmarkDriver((cluster, client, options) -> connection);
        BenchmarkProducer producer = driver.createProducer("topic").join();
        assertThat(producer.sendAsync(Optional.empty(), new byte[] {1})).isCompletedExceptionally();

        driver.close();

        verify(connection).close();
    }

    // Like the client, close fails while a message published with a handler is unacknowledged
    private static StreamingConnection connectionTracking(Map<String, AckHandler> unacknowledged)
            throws Exception {
        StreamingConnection connection = mock(StreamingConnection.class);
        AtomicInteger guids = new AtomicInteger();
        when(connection.publish(anyString(), any(byte[].class), any(AckHandler.class)))
                .thenAnswer(invocation -> {
                    String guid = "guid-" + guids.incrementAndGet();
                    unacknowledged.put(guid, invocation.getArgument(2));
                    return guid;
                });
        doAnswer(
                        _ -> {
                            if (!unacknowledged.isEmpty()) {
                                throw new NullPointerException("ac.ch");
                            }
                            return null;
                        })
                .when(connection)
                .close();
        return connection;
    }

    @Test
    void reportsClientLibraryWithVersion() {
        assertThat(new NatsStreamingBenchmarkDriver().clientLibrary())
                .isPresent()
                .get()
                .asString()
                .matches("^java-nats-streaming \\S*\\d\\S*$");
    }
}
