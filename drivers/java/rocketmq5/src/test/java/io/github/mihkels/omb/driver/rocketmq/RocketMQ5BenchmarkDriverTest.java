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
package io.github.mihkels.omb.driver.rocketmq;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.mihkels.omb.driver.ConsumerCallback;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.rocketmq.client.apis.ClientException;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.consumer.ConsumeResult;
import org.apache.rocketmq.client.apis.consumer.MessageListener;
import org.apache.rocketmq.client.apis.consumer.PushConsumer;
import org.apache.rocketmq.client.apis.consumer.PushConsumerBuilder;
import org.apache.rocketmq.client.apis.message.MessageView;
import org.apache.rocketmq.client.apis.producer.ProducerBuilder;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.remoting.RPCHook;
import org.apache.rocketmq.tools.admin.DefaultMQAdminExt;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

class RocketMQ5BenchmarkDriverTest {
    @ParameterizedTest
    @CsvSource({"1, 1", "3, 1;1;1", "10, 4;3;3"})
    void queuesForMasterCreatesExactlyPartitionsQueuesOverThreeMasters(
            int partitions, String expected) {
        String actual =
                IntStream.range(0, Math.min(partitions, 3))
                        .mapToObj(
                                i -> String.valueOf(RocketMQ5BenchmarkDriver.queuesForMaster(partitions, 3, i)))
                        .collect(Collectors.joining(";"));
        assertThat(actual).isEqualTo(expected);
    }

    @Test
    void consumerCallbackReturnsSuccessAndConsumerHandleClosesClient() throws Exception {
        TestDriver driver = new TestDriver();
        driver.initialize(configPath(), null);
        PushConsumerBuilder consumerBuilder = mock(PushConsumerBuilder.class, RETURNS_SELF);
        PushConsumer pushConsumer = mock(PushConsumer.class);
        when(driver.provider.newPushConsumerBuilder()).thenReturn(consumerBuilder);
        when(consumerBuilder.build()).thenReturn(pushConsumer);
        ConsumerCallback callback = mock(ConsumerCallback.class);

        var handle = driver.createConsumer("topic", "group", callback).join();

        ArgumentCaptor<MessageListener> listener = ArgumentCaptor.forClass(MessageListener.class);
        verify(consumerBuilder).setMessageListener(listener.capture());
        MessageView message = mock(MessageView.class);
        ByteBuffer body = ByteBuffer.wrap(new byte[] {1, 2, 3});
        when(message.getBody()).thenReturn(body);
        when(message.getBornTimestamp()).thenReturn(123L);
        assertThat(listener.getValue().consume(message)).isEqualTo(ConsumeResult.SUCCESS);
        verify(callback).messageReceived(body, 123L);

        handle.close();
        verify(pushConsumer).close();
        driver.close();
    }

    @Test
    void adminStartupFailurePropagatesAndClosesPartialAdmin() throws Exception {
        TestDriver driver = new TestDriver();
        MQClientException startupFailure = new MQClientException("admin failed", null);
        RuntimeException closeFailure = new RuntimeException("shutdown failed");
        doThrow(startupFailure).when(driver.admin).start();
        doThrow(closeFailure).when(driver.admin).shutdown();
        assertThatThrownBy(() -> driver.initialize(configPath(), null))
                .isInstanceOf(IOException.class)
                .hasCause(startupFailure);
        assertThat(startupFailure.getSuppressed()).containsExactly(closeFailure);
        driver.close();
        verify(driver.admin, times(1)).shutdown();
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "delayTimeInSec: 0\n"})
    void delayMessagesWithoutDelayTimeFailAtInit(String delay, @TempDir Path dir) throws Exception {
        Path config = dir.resolve("rocketmq.yaml");
        Files.writeString(config, "namesrvAddr: localhost:9876\nsendDelayMsg: true\n" + delay);
        TestDriver driver = new TestDriver();
        assertThatThrownBy(() -> driver.initialize(config, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("delayTimeInSec");
        verify(driver.admin, times(0)).start();
    }

    @ParameterizedTest
    @CsvSource({"'clusterName: c1\n', grpcEndpoint", "'grpcEndpoint: localhost:8081\n', clusterName"})
    void initializationRequiresEndpointAndCluster(String present, String missing, @TempDir Path dir)
            throws Exception {
        Path config = dir.resolve("rocketmq.yaml");
        Files.writeString(config, "namesrvAddr: localhost:9876\n" + present);
        TestDriver driver = new TestDriver();
        assertThatThrownBy(() -> driver.initialize(config, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("RocketMQ5 config needs " + missing);
        verify(driver.admin, times(0)).start();
    }

    @Test
    void closedDriverFailsTopicCreation() throws Exception {
        TestDriver driver = new TestDriver();
        driver.initialize(configPath(), null);
        driver.close();
        assertThat(driver.createTopic("topic", 1))
                .failsWithin(1, TimeUnit.SECONDS)
                .withThrowableOfType(ExecutionException.class)
                .havingRootCause()
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void closeShutsDownTheOwnedAdminOnce() throws Exception {
        TestDriver driver = new TestDriver();
        driver.initialize(configPath(), null);
        driver.close();
        driver.close();
        verify(driver.admin, times(1)).shutdown();
    }

    @Test
    void subscriptionGroupFailureCompletesConsumerCreationExceptionally() throws Exception {
        TestDriver driver = new TestDriver();
        driver.initialize(configPath(), null);
        RuntimeException failure = new RuntimeException("group failed");
        driver.subscriptionFailure = failure;
        assertThatThrownBy(
                        () -> driver.createConsumer("topic", "group", mock(ConsumerCallback.class)).join())
                .hasCause(failure);
        driver.close();
    }

    @Test
    void clientBuilderFailuresCompleteCreationFuturesExceptionally() throws Exception {
        TestDriver driver = new TestDriver();
        driver.initialize(configPath(), null);
        ProducerBuilder producerBuilder = mock(ProducerBuilder.class, RETURNS_SELF);
        PushConsumerBuilder consumerBuilder = mock(PushConsumerBuilder.class, RETURNS_SELF);
        when(driver.provider.newProducerBuilder()).thenReturn(producerBuilder);
        when(driver.provider.newPushConsumerBuilder()).thenReturn(consumerBuilder);
        ClientException producerFailure = new ClientException("producer failed");
        ClientException consumerFailure = new ClientException("consumer failed");
        doThrow(producerFailure).when(producerBuilder).build();
        doThrow(consumerFailure).when(consumerBuilder).build();
        assertThatThrownBy(() -> driver.createProducer("topic").join()).hasCause(producerFailure);
        assertThatThrownBy(
                        () -> driver.createConsumer("topic", "group", mock(ConsumerCallback.class)).join())
                .hasCause(consumerFailure);
        driver.close();
    }

    @Test
    void reportsClientLibraryWithVersion() {
        assertThat(new RocketMQ5BenchmarkDriver().clientLibrary())
                .isPresent()
                .get()
                .asString()
                .matches("^rocketmq-client-java \\S*\\d\\S*$");
    }

    private static Path configPath() {
        Path inModule = Path.of("configuration", "rocketmq5.yaml");
        return Files.exists(inModule)
                ? inModule
                : Path.of("drivers", "java", "rocketmq5", "configuration", "rocketmq5.yaml");
    }

    private static final class TestDriver extends RocketMQ5BenchmarkDriver {
        final DefaultMQAdminExt admin = mock(DefaultMQAdminExt.class);
        final ClientServiceProvider provider = mock(ClientServiceProvider.class);
        RuntimeException subscriptionFailure;

        @Override
        DefaultMQAdminExt newAdmin(RPCHook hook) {
            return admin;
        }

        @Override
        ClientServiceProvider clientProvider() {
            return provider;
        }

        @Override
        public void createSubscriptionGroup(String fullSubName) {
            if (subscriptionFailure != null) {
                throw subscriptionFailure;
            }
        }
    }
}
