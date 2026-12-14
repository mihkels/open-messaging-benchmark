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
import io.github.mihkels.omb.tool.report.Comparison.Status;
import io.github.mihkels.omb.tool.report.MetricExtractor.LatencySource;
import io.github.mihkels.omb.tool.report.RunContext.SettingDifference;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.jspecify.annotations.Nullable;

/**
 * Everything a formatter prints about one comparison.
 *
 * @param workload the workload name
 * @param baselineFiles the baseline file names
 * @param candidateFiles the candidate file names
 * @param latencySource where the latency values come from
 * @param settingDifferences the environment settings that differ between the sides
 * @param warnings problems that do not stop the comparison, such as a mismatched workload
 * @param rows one row per metric when the comparison is a single pair of series, empty when a side
 *     mixes multiple client stacks
 * @param series per-client-stack comparisons, keeping distinct stacks separated
 */
record DiffReport(
        String workload,
        List<String> baselineFiles,
        List<String> candidateFiles,
        LatencySource latencySource,
        List<SettingDifference> settingDifferences,
        List<String> warnings,
        List<Row> rows,
        List<StackSeries> series) {

    /**
     * Comparison for one client stack series.
     *
     * @param stack the client stack
     * @param baselineFiles baseline files for this stack
     * @param candidateFiles candidate files for this stack
     * @param settingDifferences differing environment settings within this stack
     * @param rows one row per metric for this stack
     */
    record StackSeries(
            ClientStack stack,
            List<String> baselineFiles,
            List<String> candidateFiles,
            List<SettingDifference> settingDifferences,
            List<Row> rows) {}

    DiffReport(
            String workload,
            List<String> baselineFiles,
            List<String> candidateFiles,
            LatencySource latencySource,
            List<SettingDifference> settingDifferences,
            List<String> warnings,
            List<Row> rows) {
        this(
                workload,
                baselineFiles,
                candidateFiles,
                latencySource,
                settingDifferences,
                warnings,
                rows,
                List.of());
    }

    /**
     * Builds the report of two non-empty lists of runs. Runs with differing client stacks are grouped
     * into separate series and never compared as regressions or improvements.
     *
     * @param baseline the baseline runs
     * @param candidate the candidate runs
     * @param minChangePercent the smallest relative change that counts as a difference
     * @param warnings problems that do not stop the comparison
     * @return the report
     */
    static DiffReport of(
            List<Run> baseline, List<Run> candidate, double minChangePercent, List<String> warnings) {
        List<Run> all = RunContext.all(baseline, candidate);
        LatencySource source = MetricExtractor.latencySource(all);
        Map<ClientStack, List<Run>> baselineByStack = RunContext.groupByStack(baseline);
        Map<ClientStack, List<Run>> candidateByStack = RunContext.groupByStack(candidate);
        Set<ClientStack> allStacks = new LinkedHashSet<>(baselineByStack.keySet());
        allStacks.addAll(candidateByStack.keySet());

        List<StackSeries> series = new ArrayList<>();
        for (ClientStack stack : allStacks) {
            List<Run> bRuns = baselineByStack.getOrDefault(stack, List.of());
            List<Run> cRuns = candidateByStack.getOrDefault(stack, List.of());
            List<SettingDifference> stackDiffs =
                    (!bRuns.isEmpty() && !cRuns.isEmpty())
                            ? RunContext.settingDifferences(bRuns, cRuns)
                            : List.of();
            series.add(
                    new StackSeries(
                            RunContext.commonStack(RunContext.all(bRuns, cRuns)),
                            bRuns.stream().map(Run::name).toList(),
                            cRuns.stream().map(Run::name).toList(),
                            stackDiffs,
                            Comparison.compare(
                                    extractAll(bRuns, source), extractAll(cRuns, source), minChangePercent)));
        }

        List<String> allWarnings = new ArrayList<>(warnings);
        List<SettingDifference> settingDifferences;
        List<Row> rows;
        if (allStacks.size() <= 1) {
            settingDifferences = RunContext.settingDifferences(baseline, candidate);
            rows = series.isEmpty() ? List.of() : series.getFirst().rows();
        } else if (baselineByStack.size() == 1 && candidateByStack.size() == 1) {
            ClientStack bStack = RunContext.commonStack(baseline);
            ClientStack cStack = RunContext.commonStack(candidate);
            allWarnings.add(
                    "Client stacks differ (baseline: "
                            + bStack.displayLabel()
                            + "; candidate: "
                            + cStack.displayLabel()
                            + "); differing client stacks are treated as separate series and not"
                            + " compared as regressions or improvements.");
            settingDifferences = RunContext.settingDifferences(baseline, candidate);
            rows =
                    Comparison.compareSeparateStacks(
                            extractAll(baseline, source), extractAll(candidate, source));
        } else {
            allWarnings.add(
                    "Multiple client stacks present ("
                            + series.stream().map(s -> s.stack().displayLabel()).collect(Collectors.joining(", "))
                            + "); each client stack is reported as a separate series and results are not"
                            + " compared across stacks.");
            settingDifferences = List.of();
            rows = List.of();
        }

        return new DiffReport(
                RunContext.workloadName(all),
                baseline.stream().map(Run::name).toList(),
                candidate.stream().map(Run::name).toList(),
                source,
                settingDifferences,
                List.copyOf(allWarnings),
                rows,
                List.copyOf(series));
    }

    private static List<Map<Metric, Double>> extractAll(List<Run> runs, LatencySource source) {
        return runs.stream().map(run -> MetricExtractor.extract(run, source)).toList();
    }

    /** Returns whether any client stack has runs on both sides. */
    boolean comparesAnyStack() {
        return series.stream()
                .anyMatch(s -> !s.baselineFiles().isEmpty() && !s.candidateFiles().isEmpty());
    }

    /** Counts the rows per status, such as "2 regressed, 1 improved, 16 unchanged". */
    String statusSummary() {
        List<Row> source =
                rows.isEmpty() ? series.stream().flatMap(s -> s.rows().stream()).toList() : rows;
        return statusSummary(source);
    }

    static String statusSummary(List<Row> source) {
        Map<Status, Integer> counts = new EnumMap<>(Status.class);
        source.forEach(row -> counts.merge(row.status(), 1, Integer::sum));
        List<String> parts = new ArrayList<>();
        counts.forEach((status, count) -> parts.add(count + " " + status.label));
        return String.join(", ", parts);
    }

    /** Formats a value in the unit of its metric, with thousands separators. */
    static String value(Metric metric, double value) {
        return String.format(Locale.ROOT, metric.unit.pattern, value);
    }

    /** Formats a spread as "median [min – max]", or only the median when all runs agree. */
    static String spread(Metric metric, @Nullable Spread spread) {
        if (spread == null) {
            return "n/a";
        }
        String median = value(metric, spread.median());
        if (spread.min() == spread.max()) {
            return median;
        }
        return median + " [" + value(metric, spread.min()) + " – " + value(metric, spread.max()) + "]";
    }

    /** Formats the delta with its sign. */
    static String delta(Row row) {
        if (Double.isNaN(row.delta())) {
            return "n/a";
        }
        return (row.delta() > 0 ? "+" : "") + value(row.metric(), row.delta());
    }

    /** Formats the relative delta with its sign and one decimal. */
    static String deltaPercent(Row row) {
        if (Double.isNaN(row.deltaPercent())) {
            return "n/a";
        }
        return String.format(Locale.ROOT, "%+.1f%%", row.deltaPercent());
    }
}
