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
package io.github.mihkels.omb.worker.jackson;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import java.util.Random;
import org.HdrHistogram.Histogram;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.module.SimpleModule;

class HistogramSerDeTest {

    @Test
    void decodesAndReencodesGoldenCompressedV2Sample() throws Exception {
        ObjectMapper mapper = mapper();
        try (InputStream input =
                HistogramSerDeTest.class.getResourceAsStream("/golden/driver-protocol/histogram-v2.json")) {
            String expected = new String(input.readAllBytes(), StandardCharsets.UTF_8).trim();
            Histogram decoded = mapper.readValue(expected, Histogram.class);
            Histogram reference = new Histogram(100_000, 3);
            reference.recordValue(1);
            reference.recordValue(100);
            reference.recordValue(10_000);

            assertThat(decoded).isEqualTo(reference);
            assertThat(decoded.getTotalCount()).isEqualTo(3);
            assertThat(mapper.writeValueAsString(decoded)).isEqualTo(expected);
        }
    }

    @Test
    void deserialize() {
        Histogram value = new Histogram(100_000, 3);
        value.recordValue(1);
        value.recordValue(100);
        value.recordValue(10_000);

        SimpleModule module = new SimpleModule();
        module.addSerializer(Histogram.class, new HistogramSerializer());
        module.addDeserializer(Histogram.class, new HistogramDeserializer());

        ObjectMapper mapper = JsonMapper.builder().addModule(module).build();

        byte[] serialized = mapper.writeValueAsBytes(value);
        Histogram deserialized = mapper.readValue(serialized, Histogram.class);

        assertThat(deserialized).isEqualTo(value);
    }

    @Test
    void roundTripsEmptyHistogram() {
        ObjectMapper mapper = mapper();
        Histogram histogram = new Histogram(100_000, 3);

        assertThat(mapper.readValue(mapper.writeValueAsBytes(histogram), Histogram.class))
                .isEqualTo(histogram);
    }

    @Test
    void roundTripsHistogramFromBinaryPayloadLargerThanEightMegabytes() throws Exception {
        ObjectMapper mapper = mapper();
        Histogram histogram = new Histogram(100_000, 3);
        histogram.recordValue(1);
        histogram.recordValue(100);
        byte[] encodedHistogram =
                HistogramSerializer.toByteArray(
                        HistogramSerializer.serializeHistogram(histogram, ByteBuffer.allocate(32)));
        byte[] oversizedEncoding = Arrays.copyOf(encodedHistogram, 8 * 1024 * 1024 + 1);
        byte[] json =
                ("\"" + Base64.getEncoder().encodeToString(oversizedEncoding) + "\"")
                        .getBytes(java.nio.charset.StandardCharsets.UTF_8);

        assertThat(oversizedEncoding).hasSizeGreaterThan(8 * 1024 * 1024);
        assertThat(mapper.readValue(json, Histogram.class)).isEqualTo(histogram);
    }

    @Test
    void rejectsInvalidHistogramEncoding() {
        ObjectMapper mapper = mapper();

        assertThatThrownBy(() -> mapper.readValue("\"\"", Histogram.class))
                .isInstanceOf(RuntimeException.class);
    }

    @Test
    void encodesCompressedBytesAndProvidesPrettyWriter() throws Exception {
        Histogram histogram = new Histogram(100_000, 3);
        histogram.recordValue(42);
        byte[] encoded = HistogramSerializer.encode(histogram, 128);
        Histogram decoded =
                Histogram.decodeFromCompressedByteBuffer(ByteBuffer.wrap(encoded), Long.MIN_VALUE);
        assertThat(decoded).isEqualTo(histogram);
        assertThat(ObjectMappers.DEFAULT.writer().writeValueAsString(histogram))
                .isEqualTo(ObjectMappers.DEFAULT.mapper().writeValueAsString(histogram));
    }

    private static ObjectMapper mapper() {
        SimpleModule module = new SimpleModule();
        module.addSerializer(Histogram.class, new HistogramSerializer());
        module.addDeserializer(Histogram.class, new HistogramDeserializer());
        return JsonMapper.builder().addModule(module).build();
    }

    /**
     * Create a random histogram and insert the given number of samples.
     *
     * @param samples the number of samples to record into the histogram
     * @return a Histogram with the given number of samples
     */
    private Histogram randomHisto(int samples) {
        Random r = new Random(0xBADBEEF);
        Histogram h = new org.HdrHistogram.Histogram(5);
        for (int i = 0; i < samples; i++) {
            h.recordValue(r.nextInt(10000000));
        }

        return h;
    }

    byte[] serializeRandomHisto(int samples, int initialBufferSize) throws Exception {
        ByteBuffer inbuffer = ByteBuffer.allocate(initialBufferSize);
        Histogram inHisto = randomHisto(samples);
        byte[] serialBytes =
                HistogramSerializer.toByteArray(HistogramSerializer.serializeHistogram(inHisto, inbuffer));

        // check roundtrip
        Histogram outHisto =
                Histogram.decodeFromCompressedByteBuffer(ByteBuffer.wrap(serialBytes), Long.MIN_VALUE);
        assertThat(inHisto).isEqualTo(outHisto);

        return serialBytes;
    }

    @Test
    void testHistogram() throws Exception {

        // in the worker it's 8 MB but it takes a while to make a histogram that big
        final int bufSize = 1002;

        int samples = 300;

        // we do an exponential search to fit the crossover point where we need to grow the buffer
        while (true) {
            byte[] serialBytes = serializeRandomHisto(samples, bufSize);
            if (serialBytes.length >= bufSize) {
                break;
            }
            samples = (int) (samples * 1.05);
        }

        // then walk backwards across the point linearly with increment of 1 to check the boundary
        // carefully
        while (true) {
            samples--;
            byte[] serialBytes = serializeRandomHisto(samples, bufSize);
            if (serialBytes.length < bufSize - 10) {
                break;
            }
        }
    }
}
