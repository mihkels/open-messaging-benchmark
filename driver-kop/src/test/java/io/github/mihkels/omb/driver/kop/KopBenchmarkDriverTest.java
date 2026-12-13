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
package io.github.mihkels.omb.driver.kop;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.mihkels.omb.driver.kop.config.ClientType;
import io.github.mihkels.omb.driver.kop.config.Config;
import io.github.mihkels.omb.driver.kop.config.PulsarConfig;
import java.io.IOException;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.Path;
import java.util.Properties;
import org.junit.jupiter.api.Test;

class KopBenchmarkDriverTest {

    @Test
    void uninitializedDriverRejectsTopicCreation() {
        assertThatThrownBy(() -> new KopBenchmarkDriver().createTopic("topic", 1))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("KoP admin client is not initialized or already closed");
    }

    @Test
    void testLoadDefaultConfig() throws URISyntaxException, IOException {
        final URL url = getClass().getClassLoader().getResource("kop_required.yaml");
        assertThat(url).isNotNull();

        final Config config = KopBenchmarkDriver.loadConfig(Path.of(url.toURI()));
        assertThat(config.producerType()).isEqualTo(ClientType.PULSAR);
        assertThat(config.consumerType()).isEqualTo(ClientType.KAFKA);
        assertThat(config.pollTimeoutMs()).isEqualTo(100);

        final PulsarConfig pulsarConfig = config.pulsarConfig();
        assertThat(pulsarConfig.serviceUrl()).isEqualTo("pulsar://localhost:6650");
        assertThat(pulsarConfig.batchingEnabled()).isTrue();
        assertThat(pulsarConfig.batchingMaxPublishDelayMs()).isEqualTo(1);
        assertThat(pulsarConfig.batchingMaxBytes()).isEqualTo(131072);
        assertThat(pulsarConfig.blockIfQueueFull()).isTrue();
        assertThat(pulsarConfig.pendingQueueSize()).isEqualTo(1000);
        assertThat(pulsarConfig.maxPendingMessagesAcrossPartitions()).isEqualTo(50000);
        assertThat(pulsarConfig.maxTotalReceiverQueueSizeAcrossPartitions()).isEqualTo(50000);
        assertThat(pulsarConfig.receiverQueueSize()).isEqualTo(1000);

        assertThat(config.getKafkaProperties()).containsEntry("bootstrap.servers", "localhost:9092");
    }

    @Test
    void nullConfigValuesFallBackToDefaults() {
        Config config = new Config(null, null, null, (Long) null, null);

        assertThat(config.producerType()).isEqualTo(ClientType.KAFKA);
        assertThat(config.consumerType()).isEqualTo(ClientType.KAFKA);
        assertThat(config.pollTimeoutMs()).isEqualTo(100);
        assertThat(config.kafkaConfig()).isEmpty();
        assertThat(config.pulsarConfig().serviceUrl()).isEqualTo("pulsar://localhost:6650");
        assertThat(PulsarConfig.fromMap(null).receiverQueueSize()).isEqualTo(1000);
    }

    @Test
    void kafkaPropertiesRequireBootstrapServers() {
        Config missing = new Config();
        Config blank = new Config(null, null, null, 100L, "   ");
        Config withoutBootstrap = new Config(null, null, null, 100L, "client.id=x");
        assertThatThrownBy(missing::getKafkaProperties).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(blank::getKafkaProperties).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(withoutBootstrap::getKafkaProperties)
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testLoadCustomConfig() throws Exception {
        final URL url = this.getClass().getClassLoader().getResource("kop_custom.yaml");
        assertThat(url).isNotNull();

        final Config config = KopBenchmarkDriver.loadConfig(Path.of(url.toURI()));
        assertThat(config.producerType()).isEqualTo(ClientType.KAFKA);
        assertThat(config.consumerType()).isEqualTo(ClientType.PULSAR);
        assertThat(config.pollTimeoutMs()).isEqualTo(1000);

        final PulsarConfig pulsarConfig = config.pulsarConfig();
        assertThat(pulsarConfig.serviceUrl()).isEqualTo("pulsar+ssl://localhost:6651");
        assertThat(pulsarConfig.batchingEnabled()).isFalse();
        assertThat(pulsarConfig.batchingMaxPublishDelayMs()).isEqualTo(10);
        assertThat(pulsarConfig.batchingMaxBytes()).isEqualTo(1310720);
        assertThat(pulsarConfig.blockIfQueueFull()).isFalse();
        assertThat(pulsarConfig.pendingQueueSize()).isEqualTo(10000);
        assertThat(pulsarConfig.maxPendingMessagesAcrossPartitions()).isEqualTo(500000);
        assertThat(pulsarConfig.maxTotalReceiverQueueSizeAcrossPartitions()).isEqualTo(500000);
        assertThat(pulsarConfig.receiverQueueSize()).isEqualTo(10000);

        final Properties props = config.getKafkaProperties();
        assertThat(props)
                .hasSize(3)
                .containsEntry("bootstrap.servers", "localhost:9092")
                .containsEntry("linger.ms", "1")
                .containsEntry("batch.size", "1048576");
    }

    @Test
    void testLoadWrongKafkaConfig() throws Exception {
        final URL url = this.getClass().getClassLoader().getResource("kop_wrong_kafka_config.yaml");
        assertThat(url).isNotNull();

        final Config config = KopBenchmarkDriver.loadConfig(Path.of(url.toURI()));
        assertThatThrownBy(config::getKafkaProperties)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("bootstrap.servers is not set");
    }

    @Test
    void reportsActiveClientLibrariesWithVersions() throws Exception {
        KopBenchmarkDriver driver = new KopBenchmarkDriver();
        assertThat(driver.clientLibrary())
                .isPresent()
                .get()
                .asString()
                .matches("^kafka-clients \\S*\\d\\S* / pulsar-client \\S*\\d\\S*$");

        var configField = KopBenchmarkDriver.class.getDeclaredField("config");
        configField.setAccessible(true);

        configField.set(driver, new Config(ClientType.KAFKA, ClientType.KAFKA, null, 100L, ""));
        assertThat(driver.clientLibrary())
                .isPresent()
                .get()
                .asString()
                .matches("^kafka-clients \\S*\\d\\S*$");

        configField.set(driver, new Config(ClientType.PULSAR, ClientType.KAFKA, null, 100L, ""));
        assertThat(driver.clientLibrary())
                .isPresent()
                .get()
                .asString()
                .matches("^kafka-clients \\S*\\d\\S* / pulsar-client \\S*\\d\\S*$");

        configField.set(driver, new Config(ClientType.KAFKA, ClientType.PULSAR, null, 100L, ""));
        assertThat(driver.clientLibrary())
                .isPresent()
                .get()
                .asString()
                .matches("^kafka-clients \\S*\\d\\S* / pulsar-client \\S*\\d\\S*$");
    }
}
