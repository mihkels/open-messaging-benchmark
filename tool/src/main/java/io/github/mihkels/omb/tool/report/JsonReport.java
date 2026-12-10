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
package io.github.mihkels.omb.tool.report;

import io.github.mihkels.omb.ClientStack;
import io.github.mihkels.omb.tool.report.Comparison.Row;
import io.github.mihkels.omb.tool.report.DiffReport.StackSeries;
import io.github.mihkels.omb.tool.report.RunContext.SettingDifference;
import io.github.mihkels.omb.worker.jackson.ObjectMappers;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.function.Function;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * The JSON form of a {@link DiffReport}. Values that are not available, such as the relative delta
 * from a zero baseline, are null.
 */
final class JsonReport {
    /** Version of this output's shape; bumped on incompatible changes. */
    static final int SCHEMA_VERSION = 1;

    private static final String BASELINE = "baseline";
    private static final String CANDIDATE = "candidate";
    private static final ObjectMapper MAPPER = ObjectMappers.DEFAULT.mapper();

    private JsonReport() {}

    static String render(DiffReport report) {
        ObjectNode root = MAPPER.createObjectNode();
        root.put("schemaVersion", SCHEMA_VERSION);
        root.put("workload", report.workload());
        root.put("latencySource", report.latencySource().name().toLowerCase(java.util.Locale.ROOT));
        strings(root.putArray("baselineFiles"), report.baselineFiles());
        strings(root.putArray("candidateFiles"), report.candidateFiles());
        strings(root.putArray("warnings"), report.warnings());

        writeSettingDifferences(root.putArray("settingDifferences"), report.settingDifferences());
        writeRows(root.putArray("rows"), report.rows());

        if (report.series().size() > 1) {
            ArrayNode seriesArray = root.putArray("series");
            for (StackSeries series : report.series()) {
                ObjectNode seriesNode = seriesArray.addObject();
                writeStack(seriesNode.putObject("stack"), series.stack());
                strings(seriesNode.putArray("baselineFiles"), series.baselineFiles());
                strings(seriesNode.putArray("candidateFiles"), series.candidateFiles());
                writeSettingDifferences(
                        seriesNode.putArray("settingDifferences"), series.settingDifferences());
                writeRows(seriesNode.putArray("rows"), series.rows());
            }
        }

        bencher(root.putObject(BASELINE), report, Row::baseline);
        bencher(root.putObject(CANDIDATE), report, Row::candidate);
        return ObjectMappers.DEFAULT.writer().writeValueAsString(root);
    }

    private static void writeStack(ObjectNode node, ClientStack stack) {
        nullableString(node, "runtime", stack.runtime());
        nullableString(node, "sdk", stack.sdk());
        nullableString(node, "client", stack.client());
    }

    private static void nullableString(ObjectNode node, String field, @Nullable String value) {
        if (value == null) {
            node.putNull(field);
        } else {
            node.put(field, value);
        }
    }

    private static void writeSettingDifferences(
            ArrayNode settings, List<SettingDifference> settingDifferences) {
        for (SettingDifference difference : settingDifferences) {
            ObjectNode setting = settings.addObject();
            setting.put("name", difference.name());
            strings(setting.putArray(BASELINE), difference.baseline());
            strings(setting.putArray(CANDIDATE), difference.candidate());
        }
    }

    private static void writeRows(ArrayNode rowsArray, List<Row> rows) {
        for (Row row : rows) {
            ObjectNode node = rowsArray.addObject();
            node.put("metric", row.metric().id);
            node.put("unit", row.metric().unit.symbol);
            node.put(
                    "direction",
                    row.metric().direction == Metric.Direction.HIGHER_IS_BETTER ? "higher" : "lower");
            spread(node, BASELINE, row.baseline());
            spread(node, CANDIDATE, row.candidate());
            number(node, "delta", row.delta());
            number(node, "deltaPercent", row.deltaPercent());
            node.put("status", row.status().name().toLowerCase(java.util.Locale.ROOT));
        }
    }

    // Bencher Metric Format: per workload, one measure per metric id with value, lower_value and
    // upper_value. With several stacks each gets its own benchmark key, so stacks are never pooled.
    private static void bencher(
            ObjectNode side, DiffReport report, Function<Row, @Nullable Spread> spreadOfSide) {
        if (report.series().size() > 1) {
            for (StackSeries series : report.series()) {
                measures(
                        side, report.workload() + " " + stackKey(series.stack()), series.rows(), spreadOfSide);
            }
        } else {
            measures(side, report.workload(), report.rows(), spreadOfSide);
        }
    }

    // A JSON array keeps positions, escapes separators and tells null from any string, so every
    // distinct stack gets a distinct key, unlike displayLabel
    private static String stackKey(ClientStack stack) {
        ArrayNode parts = MAPPER.createArrayNode();
        for (String part : Arrays.asList(stack.runtime(), stack.sdk(), stack.client())) {
            if (part == null) {
                parts.addNull();
            } else {
                parts.add(part);
            }
        }
        return parts.toString(); // compact JSON
    }

    private static void measures(
            ObjectNode side,
            String benchmark,
            List<Row> rows,
            Function<Row, @Nullable Spread> spreadOfSide) {
        ObjectNode measures = side.putObject(benchmark);
        for (Row row : rows) {
            Spread spread = spreadOfSide.apply(row);
            if (spread != null) {
                ObjectNode measure = measures.putObject(row.metric().id);
                measure.put("value", spread.median());
                measure.put("lower_value", spread.min());
                measure.put("upper_value", spread.max());
            }
        }
    }

    private static void spread(ObjectNode node, String field, @Nullable Spread spread) {
        if (spread == null) {
            node.putNull(field);
            return;
        }
        ObjectNode value = node.putObject(field);
        value.put("median", spread.median());
        value.put("min", spread.min());
        value.put("max", spread.max());
        value.put("runs", spread.runs());
    }

    private static void number(ObjectNode node, String field, double value) {
        if (Double.isNaN(value)) {
            node.putNull(field);
        } else {
            node.put(field, value);
        }
    }

    private static void strings(ArrayNode array, Collection<String> values) {
        values.forEach(array::add);
    }
}
