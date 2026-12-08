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

import static java.nio.charset.StandardCharsets.UTF_8;

import io.github.mihkels.omb.worker.jackson.ObjectMappers;
import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.io.Writer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.text.MessageFormat;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.DoubleSummaryStatistics;
import java.util.List;
import java.util.Locale;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.ObjectMapper;

public class ResultsToCsv {

    private static final Logger log = LoggerFactory.getLogger(ResultsToCsv.class);
    private static final ObjectMapper MAPPER = ObjectMappers.DEFAULT.mapper();

    public void writeAllResultFiles(String directory) {
        writeAllResultFiles(directory, outputFile(System.getenv(Benchmark.RESULTS_DIR_ENV)));
    }

    // A generated name in the results directory, or in the working directory without one
    static File outputFile(@Nullable String resultsDirectory) {
        String fileName = "results-" + Instant.now().getEpochSecond() + ".csv";
        return resultsDirectory == null || resultsDirectory.isEmpty()
                ? new File(fileName)
                : Path.of(resultsDirectory, fileName).toFile();
    }

    void writeAllResultFiles(String directory, File outputFile) {
        try {
            File dir = new File(directory);
            File[] directoryListing = dir.listFiles();
            if (directoryListing == null) {
                throw new IllegalArgumentException("Not a directory: " + directory);
            }
            Arrays.sort(directoryListing);

            List<String> lines = new ArrayList<>();
            lines.add(
                    "topics,partitions,message-size,producers-per-topic,consumers-per-topic,"
                            + "prod-rate-min,prod-rate-avg,prod-rate-std-dev,prod-rate-max,"
                            + "con-rate-min,con-rate-avg,con-rate-std-dev,con-rate-max,"
                            + "validity,workload,driver,worker-runtime,worker-sdk,worker-client");

            List<TestResult> results = new ArrayList<>();
            for (File file : directoryListing) {
                // --repeat summaries sit next to the results but are not results
                if (file.isFile()
                        && file.getName().endsWith(".json")
                        && !file.getName().endsWith("-summary.json")) {
                    TestResult tr = MAPPER.readValue(new File(file.getAbsolutePath()), TestResult.class);
                    // Any JSON object parses, since unknown fields are ignored; a result has periods
                    if (tr.publishRate.isEmpty()) {
                        log.warn("Skipping {}: not a benchmark result", file.getName());
                    } else {
                        results.add(tr);
                    }
                }
            }

            List<TestResult> sortedResults =
                    results.stream()
                            .sorted(
                                    Comparator.comparingLong(TestResult::getMessageSize)
                                            .thenComparingInt(TestResult::getTopics)
                                            .thenComparingInt(TestResult::getPartitions))
                            .toList();
            for (TestResult tr : sortedResults) {
                lines.add(extractResults(tr));
            }

            Path outputPath = outputFile.toPath();
            Path parent = outputPath.toAbsolutePath().getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            try (Writer writer = Files.newBufferedWriter(outputPath, UTF_8)) {
                for (String str : lines) {
                    writer.write(str + System.lineSeparator());
                }
                log.info("Results extracted into CSV {}", outputFile);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed creating csv file " + outputFile, e);
        }
    }

    public String extractResults(TestResult tr) {
        ResultMetadata metadata = tr.metadata;
        return format(
                        "{0,number,#},{1,number,#},{2,number,#},{3,number,#},{4,number,#},",
                        tr.topics,
                        tr.partitions,
                        tr.messageSize,
                        tr.producersPerTopic,
                        tr.consumersPerTopic)
                + rateStatistics(TestResult.measured(tr.phase, tr.publishRate))
                + ","
                + rateStatistics(TestResult.measured(tr.phase, tr.consumeRate))
                + ","
                // empty for files older than schema version 3
                + (tr.validity == null ? "" : tr.validity.status().label())
                + ","
                + csvField(tr.workload)
                + ","
                + csvField(tr.driver)
                + ","
                + csvField(metadata == null ? null : metadata.workerRuntime())
                + ","
                + csvField(metadata == null ? null : metadata.workerSdk())
                + ","
                + csvField(metadata == null ? null : metadata.workerClient());
    }

    // min,avg,std-dev,max of the period rates; empty fields when there are no periods
    private static String rateStatistics(List<Double> rates) {
        DoubleSummaryStatistics stats =
                rates.stream().mapToDouble(Double::doubleValue).summaryStatistics();
        if (stats.getCount() == 0) {
            return ",,,";
        }
        double mean = stats.getAverage();
        double squaredDeviations =
                rates.stream().mapToDouble(rate -> (rate - mean) * (rate - mean)).sum();
        return format(
                "{0,number,#},{1,number,#},{2,number,#.##},{3,number,#}",
                stats.getMin(),
                mean,
                Math.sqrt(squaredDeviations / stats.getCount()),
                stats.getMax());
    }

    // Locale.ROOT, so a decimal comma never adds a column
    private static String format(String pattern, Object... arguments) {
        return new MessageFormat(pattern, Locale.ROOT).format(arguments);
    }

    // RFC 4180 quoting for free-text fields such as the workload name
    private static String csvField(@Nullable String value) {
        if (value == null) {
            return "";
        }
        if (value.contains(",")
                || value.contains("\"")
                || value.contains("\n")
                || value.contains("\r")) {
            return "\"" + value.replace("\"", "\"\"") + "\"";
        }
        return value;
    }
}
