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
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import io.github.mihkels.omb.driver.BenchmarkConsumer;
import io.github.mihkels.omb.driver.BenchmarkProducer;
import io.github.mihkels.omb.driver.ConsumerCallback;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.remoting.RPCHook;
import org.apache.rocketmq.tools.admin.DefaultMQAdminExt;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class RocketMQBenchmarkDriverTest {
    @ParameterizedTest
    @CsvSource({"1, 1", "3, 1;1;1", "10, 4;3;3"})
    void queuesForMasterCreatesExactlyPartitionsQueuesOverThreeMasters(
            int partitions, String expected) {
        String actual =
                IntStream.range(0, Math.min(partitions, 3))
                        .mapToObj(
                                i -> String.valueOf(RocketMQBenchmarkDriver.queuesForMaster(partitions, 3, i)))
                        .collect(Collectors.joining(";"));
        assertThat(actual).isEqualTo(expected);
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

    @Test
    void failedProducerIsClosedAndCanBeRetriedWithoutClosingTheSharedClient() throws Exception {
        TestDriver driver = new TestDriver();
        driver.initialize(configPath(), null);
        DefaultMQProducer failed = mock(DefaultMQProducer.class);
        DefaultMQProducer started = mock(DefaultMQProducer.class);
        driver.producers.add(failed);
        driver.producers.add(started);
        MQClientException startupFailure = new MQClientException("producer failed", null);
        doThrow(startupFailure).when(failed).start();

        assertThatThrownBy(() -> driver.createProducer("topic").join()).hasCause(startupFailure);
        verify(failed).shutdown();
        BenchmarkProducer first = driver.createProducer("topic").join();
        BenchmarkProducer second = driver.createProducer("another").join();
        first.close();
        second.close();
        verify(started, times(1)).start();
        verify(started, never()).shutdown();
        driver.close();
        verify(started, times(1)).shutdown();
        verify(driver.admin, times(1)).shutdown();
    }

    @Test
    void subscriptionAndConsumerStartupFailuresClosePartialConsumers() throws Exception {
        TestDriver driver = new TestDriver();
        driver.initialize(configPath(), null);
        MQClientException subscribeFailure = new MQClientException("subscribe failed", null);
        doThrow(subscribeFailure).when(driver.consumer).subscribe("topic", "*");
        CompletableFuture<BenchmarkConsumer> failedSubscription =
                driver.createConsumer("topic", "group", mock(ConsumerCallback.class));
        assertThatThrownBy(failedSubscription::join).hasCause(subscribeFailure);
        verify(driver.consumer).shutdown();

        DefaultMQPushConsumer second = mock(DefaultMQPushConsumer.class);
        driver.consumer = second;
        MQClientException startFailure = new MQClientException("consumer failed", null);
        doThrow(startFailure).when(second).start();
        CompletableFuture<BenchmarkConsumer> failedStart =
                driver.createConsumer("topic", "group", mock(ConsumerCallback.class));
        assertThatThrownBy(failedStart::join).hasCause(startFailure);
        verify(second).shutdown();
        driver.close();
    }

    @Test
    void closingAttemptsAdminEvenWhenSharedProducerShutdownFails() throws Exception {
        TestDriver driver = new TestDriver();
        driver.initialize(configPath(), null);
        DefaultMQProducer shared = mock(DefaultMQProducer.class);
        driver.producers.add(shared);
        driver.createProducer("topic").join();
        RuntimeException failure = new RuntimeException("producer shutdown failed");
        RuntimeException adminFailure = new RuntimeException("admin shutdown failed");
        doThrow(failure).when(shared).shutdown();
        doThrow(adminFailure).when(driver.admin).shutdown();
        assertThatThrownBy(driver::close).isSameAs(failure);
        assertThat(failure.getSuppressed()).containsExactly(adminFailure);
        verify(driver.admin).shutdown();
        driver.close();
        verify(shared, times(1)).shutdown();
    }

    @Test
    void reportsClientLibraryWithVersion() {
        assertThat(new RocketMQBenchmarkDriver().clientLibrary())
                .isPresent()
                .get()
                .asString()
                .matches("^rocketmq-client \\S*\\d\\S*$");

        assertThat(RocketMQBenchmarkDriver.clientLibrary(Optional.of("rocketmq-client")))
                .isPresent()
                .get()
                .asString()
                .matches("^rocketmq-client \\S*\\d\\S*$");
    }

    private static Path configPath() {
        Path inModule = Path.of("configuration", "rocketmq.yaml");
        return Files.exists(inModule)
                ? inModule
                : Path.of("drivers", "java", "rocketmq", "configuration", "rocketmq.yaml");
    }

    private static final class TestDriver extends RocketMQBenchmarkDriver {
        final DefaultMQAdminExt admin = mock(DefaultMQAdminExt.class);
        final Queue<DefaultMQProducer> producers = new ArrayDeque<>();
        DefaultMQPushConsumer consumer = mock(DefaultMQPushConsumer.class);

        @Override
        DefaultMQAdminExt newAdmin(RPCHook hook) {
            return admin;
        }

        @Override
        DefaultMQProducer newProducer(String group, RPCHook hook) {
            return producers.remove();
        }

        @Override
        DefaultMQPushConsumer newConsumer(String subscription, RPCHook hook) {
            return consumer;
        }
    }
}
