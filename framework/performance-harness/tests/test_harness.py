#!/usr/bin/env python3
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

import argparse
import contextlib
import copy
import importlib.util
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

SPEC = importlib.util.spec_from_file_location("harness", Path(__file__).parents[1] / "run.py")
harness = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(harness)


class HarnessTest(unittest.TestCase):
    def result(self):
        return {
            "schemaVersion": 1,
            "status": "complete",
            "scenario": {
                "topology": "local", "mode": "sync", "rate": 1000,
                "topics": 1, "producers": 1, "smoke": False,
            },
            "completed": 1000, "received": 1000, "errors": 0, "achievedRate": 1000,
            "publishHistogramSamples": 1000, "delayHistogramSamples": 1000,
            "pollSeconds": 0.1, "treeRssPeakBytes": 123,
            "resourceStart": {"driver": {"pid": 42, "cpu_seconds": 2, "gc_count": 0, "gc_collection_seconds": 0}},
            "resourceEnd": {"driver": {"pid": 42, "cpu_seconds": 3, "gc_count": 1, "gc_collection_seconds": 0.01}},
        }

    def test_cpu_normalizes_by_completed_work_and_gc_uses_seconds(self):
        summary = harness.summarize(self.result())
        self.assertTrue(summary["valid"])
        self.assertEqual(summary["treeCpuNsPerMessage"], 1_000_000)
        self.assertEqual(summary["perRole"]["driver"]["gc_collection_seconds"], 0.01)

    def test_missing_cpu_is_unavailable_not_zero(self):
        result = self.result()
        result["resourceEnd"]["driver"]["cpu_seconds"] = None
        self.assertIsNone(harness.summarize(result)["treeCpuNsPerMessage"])

    def test_missed_load_is_not_an_efficiency_win(self):
        result = self.result()
        result["achievedRate"] = 900
        self.assertIn("Missed requested fixed load", harness.summarize(result)["invalidReasons"])

    def test_schedule_lag_is_invalid_even_when_rate_is_met(self):
        result = self.result()
        result["achievedRate"] = 1050
        result["delayP99Micros"] = 6_000_000
        self.assertIn("Fell behind the send schedule (publish delay p99 above 100 ms)",
                      harness.summarize(result)["invalidReasons"])
        result["delayP99Micros"] = 900
        self.assertTrue(harness.summarize(result)["valid"])

    def test_histogram_loss_and_send_failure_are_visible(self):
        result = self.result()
        result["publishHistogramSamples"] = 500
        result["errors"] = 1
        self.assertFalse(harness.summarize(result)["valid"])
        self.assertEqual(len(harness.summarize(result)["invalidReasons"]), 2)

    def test_delivery_backlog_is_not_a_win(self):
        result = self.result()
        result["received"] = 500
        self.assertFalse(harness.summarize(result)["valid"])

    def test_decreased_counters_and_restarted_processes_are_invalid(self):
        result = self.result()
        result["resourceEnd"]["driver"]["cpu_seconds"] = 1
        self.assertFalse(harness.summarize(result)["valid"])
        result["resourceEnd"]["driver"]["pid"] = 43
        self.assertFalse(harness.summarize(result)["valid"])

    def test_distribution_retains_spread_and_missing_values(self):
        self.assertEqual(harness.distribution([1, 2, 6])["median"], 2)
        self.assertEqual(harness.distribution([1, 2, 6])["relativeRange"], 2.5)
        self.assertIsNone(harness.distribution([1, None])["median"])
        self.assertIsNone(harness.distribution([float("nan")])["median"])

    def test_rss_requires_numeric_pid(self):
        with self.assertRaises(ValueError):
            harness.rss_bytes("42; malicious")
        if os.name == "posix":
            self.assertGreater(harness.rss_bytes(os.getpid()), 0)

    def make_experiment(self, root, name, repetitions=3, results=None):
        directory = root / name
        directory.mkdir()
        env = dict.fromkeys(("os", "osRelease", "arch", "host", "processors", "jdk"), "same")
        env["gitRevision"] = name
        items = list(results) if results is not None else [self.result() for _ in range(repetitions)]
        manifest = {
            "schemaVersion": 1, "status": "complete", "repetitions": len(items),
            "profiled": False, "minRateRatio": 0.98,
            "scenario": items[0]["scenario"], "environment": env,
        }
        harness.write_json(directory / "manifest.json", manifest)
        for i, item in enumerate(items):
            iteration = directory / f"run-{i + 1:03}"
            iteration.mkdir()
            result = copy.deepcopy(item)
            result["summary"] = harness.summarize(result)
            harness.write_json(iteration / "result.json", result)
        return directory, manifest

    def test_comparison_accepts_revision_changes_but_rejects_environment_changes(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            before, _ = self.make_experiment(root, "before")
            after, manifest = self.make_experiment(root, "after")
            args = argparse.Namespace(baseline=before, candidate=after, output=root / "report.json")
            with contextlib.redirect_stdout(io.StringIO()):
                harness.compare(args)
            self.assertIn('"deltaPercent": 0.0', args.output.read_text())
            manifest["environment"]["host"] = "different"
            harness.write_json(after / "manifest.json", manifest)
            with self.assertRaisesRegex(ValueError, "environment.host"):
                harness.compare(args)

    def test_smoke_and_incomplete_runs_are_not_baselines(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            before, manifest = self.make_experiment(root, "before")
            after, _ = self.make_experiment(root, "after")
            manifest["scenario"]["smoke"] = True
            harness.write_json(before / "manifest.json", manifest)
            for path in before.glob("run-*/result.json"):
                result = self.result()
                result["scenario"]["smoke"] = True
                result["summary"] = harness.summarize(result)
                harness.write_json(path, result)
            args = argparse.Namespace(baseline=before, candidate=after, output=None)
            with self.assertRaisesRegex(ValueError, "Smoke"):
                harness.compare(args)
            manifest["status"] = "failed"
            harness.write_json(before / "manifest.json", manifest)
            with self.assertRaisesRegex(ValueError, "failed"):
                harness.load_run(before)

    def test_profile_and_scenario_mismatches_are_rejected(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            before, _ = self.make_experiment(root, "before")
            after, manifest = self.make_experiment(root, "after")
            for key, value in (("profiled", True), ("scenario", {"smoke": False, "rate": 2000})):
                altered = copy.deepcopy(manifest)
                altered[key] = value
                harness.write_json(after / "manifest.json", altered)
                with self.assertRaises(ValueError):
                    harness.compare(argparse.Namespace(baseline=before, candidate=after, output=None))

    def set_scenario(self, directory, manifest, change):
        change(manifest["scenario"])
        harness.write_json(directory / "manifest.json", manifest)
        for path in directory.glob("run-*/result.json"):
            result = json.loads(path.read_text())
            change(result["scenario"])
            result["summary"] = harness.summarize(result)
            harness.write_json(path, result)

    def test_missing_consumers_compares_as_one_consumer(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            before, legacy = self.make_experiment(root, "before")
            after, manifest = self.make_experiment(root, "after")
            self.set_scenario(before, legacy, lambda s: s.pop("consumers", None))
            args = argparse.Namespace(baseline=before, candidate=after, output=None)
            for consumers, compatible in ((1, True), (4, False)):
                self.set_scenario(after, manifest, lambda s, c=consumers: s.update(consumers=c))
                with contextlib.redirect_stdout(io.StringIO()):
                    if compatible:
                        harness.compare(args)
                    else:
                        with self.assertRaisesRegex(ValueError, "scenario"):
                            harness.compare(args)

    def test_jmh_comparison_checks_settings_and_reports_allocation(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            before, manifest = self.make_experiment(root, "before")
            after, _ = self.make_experiment(root, "after")
            row = {
                "benchmark": "test.aggregate", "params": {"workers": "8"}, "mode": "avgt",
                "jvmArgs": ["-Xmx1g"], "forks": 3,
                "primaryMetric": {"scoreUnit": "us/op", "rawData": [[10, 11], [9, 10]]},
                "secondaryMetrics": {
                    "gc.alloc.rate.norm": {"scoreUnit": "B/op", "rawData": [[100, 100], [100, 100]]},
                },
            }
            for directory in (before, after):
                harness.write_json(directory / "environment.json", manifest["environment"])
                harness.write_json(directory / "jmh.json", [row])
            candidate = copy.deepcopy(row)
            candidate["secondaryMetrics"]["gc.alloc.rate.norm"]["rawData"] = [[50, 50], [50, 50]]
            harness.write_json(after / "jmh.json", [candidate])
            args = argparse.Namespace(baseline=before, candidate=after, output=root / "report.json", micro=True)
            with contextlib.redirect_stdout(io.StringIO()):
                harness.compare(args)
            self.assertIn('"deltaPercent": -50.0', args.output.read_text())
            candidate["jvmArgs"] = ["-Xmx2g"]
            harness.write_json(after / "jmh.json", [candidate])
            with self.assertRaisesRegex(ValueError, "settings"):
                harness.compare(args)

    def test_consumer_count_reaches_the_scenario(self):
        args = harness.parser().parse_args(["run", "--output", "x", "--consumers", "4"])
        self.assertEqual(harness.scenario_from(args)["consumers"], 4)
        defaults = harness.parser().parse_args(["run", "--output", "x"])
        self.assertEqual(harness.scenario_from(defaults)["consumers"], 1)
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            harness.parser().parse_args(["run", "--output", "x", "--consumers", "0"])

    def test_failed_repetition_leaves_a_failure_record_and_fails_the_run(self):
        def misbehaving_driver(_args, _scenario, directory, _classpath):
            directory.mkdir()
            raise RuntimeError("driver returned a truncated histogram")

        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "out"
            args = harness.parser().parse_args(["run", "--output", str(output), "--repetitions", "2"])
            with mock.patch.multiple(
                harness, classpath=lambda: "", environment=dict, execute_scenario=misbehaving_driver
            ), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(ValueError):
                harness.run(args)

            for run in ("run-001", "run-002"):
                self.assertEqual(
                    json.loads((output / run / "failure.json").read_text()),
                    {"run": run, "error": "driver returned a truncated histogram"},
                )
            self.assertEqual(json.loads((output / "manifest.json").read_text())["status"], "failed")

    def test_fixture_callback_failures_are_invalid(self):
        result = self.result()
        result["fixtureReceiveErrors"] = 1
        self.assertIn("Synthetic receive callbacks failed", harness.summarize(result)["invalidReasons"])

    def result_with_poll_seconds(self, poll_seconds, rss=123):
        result = self.result()
        result["pollSeconds"] = poll_seconds
        result["treeRssPeakBytes"] = rss
        return result

    def test_compare_check_passes_within_spread_with_three_repetitions(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            before, _ = self.make_experiment(
                root, "before",
                results=[self.result_with_poll_seconds(v) for v in (0.9, 1.0, 1.1)],
            )
            after, _ = self.make_experiment(
                root, "after",
                results=[self.result_with_poll_seconds(v) for v in (1.2, 1.2, 1.2)],
            )
            report_path = root / "report.json"
            args = harness.parser().parse_args(
                ["compare", "--check", "--output", str(report_path), str(before), str(after)]
            )
            output = io.StringIO()
            with contextlib.redirect_stdout(output):
                harness.compare(args)
            report = json.loads(report_path.read_text())
            self.assertTrue(report["passed"])
            self.assertEqual(report["failedMetrics"], [])
            self.assertTrue(report["gate"]["passed"])
            self.assertFalse(report["gate"]["insufficientRepetitions"])
            self.assertTrue(report["metrics"]["pollSeconds"]["withinSpread"])
            self.assertAlmostEqual(report["metrics"]["pollSeconds"]["maxRelativeRange"], 0.2)
            self.assertIn("PASS:", output.getvalue())

    def test_compare_check_fails_when_delta_exceeds_spread(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            before, _ = self.make_experiment(
                root, "before",
                results=[self.result_with_poll_seconds(v) for v in (0.9, 1.0, 1.1)],
            )
            after, _ = self.make_experiment(
                root, "after",
                results=[self.result_with_poll_seconds(v) for v in (1.21, 1.21, 1.21)],
            )
            report_path = root / "report.json"
            args = harness.parser().parse_args(
                ["compare", "--check", "--output", str(report_path), str(before), str(after)]
            )
            output = io.StringIO()
            with contextlib.redirect_stdout(output), self.assertRaisesRegex(ValueError, "pollSeconds"):
                harness.compare(args)
            report = json.loads(report_path.read_text())
            self.assertFalse(report["passed"])
            self.assertEqual(report["failedMetrics"], ["pollSeconds"])
            self.assertFalse(report["metrics"]["pollSeconds"]["withinSpread"])
            self.assertIn("FAIL:", output.getvalue())
            self.assertIn("exceeded spread", output.getvalue())

    def test_compare_check_fails_with_fewer_than_three_repetitions(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            before, _ = self.make_experiment(root, "before", repetitions=2)
            after, _ = self.make_experiment(root, "after", repetitions=3)
            args = harness.parser().parse_args(["compare", "--check", str(before), str(after)])
            with contextlib.redirect_stdout(io.StringIO()), self.assertRaisesRegex(ValueError, "fewer than 3"):
                harness.compare(args)

            before_three, _ = self.make_experiment(root, "before-three", repetitions=3)
            after_two, _ = self.make_experiment(root, "after-two", repetitions=2)
            args = harness.parser().parse_args(["compare", "--check", str(before_three), str(after_two)])
            with contextlib.redirect_stdout(io.StringIO()), self.assertRaisesRegex(ValueError, "fewer than 3"):
                harness.compare(args)

    def test_compare_without_check_remains_descriptive_and_exits_zero(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            before, _ = self.make_experiment(
                root, "before",
                results=[self.result_with_poll_seconds(0.1), self.result_with_poll_seconds(0.1)],
            )
            after, _ = self.make_experiment(
                root, "after",
                results=[self.result_with_poll_seconds(0.5), self.result_with_poll_seconds(0.5)],
            )
            report_path = root / "report.json"
            proc = subprocess.run(
                [sys.executable, str(Path(__file__).parents[1] / "run.py"),
                 "compare", "--output", str(report_path), str(before), str(after)],
                capture_output=True, text=True, check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            report = json.loads(report_path.read_text())
            self.assertFalse(report["passed"])
            self.assertTrue(report["insufficientRepetitions"])
            self.assertEqual(report["failedMetrics"], ["pollSeconds"])

    def test_compare_check_cli_exit_codes(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            before, _ = self.make_experiment(root, "before", repetitions=3)
            after_same, _ = self.make_experiment(root, "after-same", repetitions=3)
            after_shifted, _ = self.make_experiment(
                root, "after-shifted",
                results=[self.result_with_poll_seconds(0.2) for _ in range(3)],
            )
            script = str(Path(__file__).parents[1] / "run.py")
            ok = subprocess.run(
                [sys.executable, script, "compare", "--check", str(before), str(after_same)],
                capture_output=True, text=True, check=False,
            )
            self.assertEqual(ok.returncode, 0, ok.stderr)
            self.assertIn("PASS:", ok.stdout)

            fail = subprocess.run(
                [sys.executable, script, "compare", "--check", str(before), str(after_shifted)],
                capture_output=True, text=True, check=False,
            )
            self.assertNotEqual(fail.returncode, 0)
            self.assertIn("FAIL:", fail.stdout)
            self.assertIn("ERROR: Comparison gate failed", fail.stderr)

    def test_compare_distributions_edge_cases(self):
        eq_zero_spread = harness.compare_distributions(
            harness.distribution([10, 10, 10]), harness.distribution([10, 10, 10])
        )
        self.assertTrue(eq_zero_spread["passed"])
        self.assertTrue(eq_zero_spread["withinSpread"])
        self.assertEqual(eq_zero_spread["maxRelativeRange"], 0.0)

        shift_zero_spread = harness.compare_distributions(
            harness.distribution([10, 10, 10]), harness.distribution([11, 11, 11])
        )
        self.assertFalse(shift_zero_spread["passed"])
        self.assertFalse(shift_zero_spread["withinSpread"])

        both_zero = harness.compare_distributions(
            harness.distribution([0, 0, 0]), harness.distribution([0, 0, 0])
        )
        self.assertTrue(both_zero["passed"])
        self.assertEqual(both_zero["relativeDelta"], 0.0)

        zero_to_nonzero = harness.compare_distributions(
            harness.distribution([0, 0, 0]), harness.distribution([1, 1, 1])
        )
        self.assertFalse(zero_to_nonzero["passed"])
        self.assertIsNone(zero_to_nonzero["deltaPercent"])

        nonzero_to_zero_tight = harness.compare_distributions(
            harness.distribution([1, 1, 1]), harness.distribution([0, 0, 0])
        )
        self.assertFalse(nonzero_to_zero_tight["passed"])

        nonzero_to_zero_within_spread = harness.compare_distributions(
            harness.distribution([0, 1, 2]), harness.distribution([0, 0, 0])
        )
        self.assertTrue(nonzero_to_zero_within_spread["passed"])

        one_unavailable = harness.compare_distributions(
            harness.distribution([10, 10, 10]), harness.distribution([10, None, 10])
        )
        self.assertFalse(one_unavailable["passed"])

        both_unavailable = harness.compare_distributions(
            harness.distribution([None, None, None]), harness.distribution([None, None, None])
        )
        self.assertTrue(both_unavailable["passed"])
        self.assertIsNone(both_unavailable["withinSpread"])

        float_boundary = harness.compare_distributions(
            harness.distribution([1.0, 1.1, 1.2]), harness.distribution([1.3, 1.3, 1.3])
        )
        self.assertTrue(float_boundary["passed"])

        float_subtraction_zero_spread = harness.compare_distributions(
            harness.distribution([0.020 - 0.013] * 3),
            harness.distribution([0.023 - 0.016] * 3),
        )
        self.assertTrue(float_subtraction_zero_spread["passed"])

    def test_jmh_compare_check_enforces_forks_and_spread(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            before, manifest = self.make_experiment(root, "before")
            after, _ = self.make_experiment(root, "after")
            row = {
                "benchmark": "test.aggregate", "params": {"workers": "8"}, "mode": "avgt",
                "jvmArgs": ["-Xmx1g"], "forks": 3,
                "primaryMetric": {"scoreUnit": "us/op", "rawData": [[9, 10], [10, 10], [10, 11]]},
            }
            for directory in (before, after):
                harness.write_json(directory / "environment.json", manifest["environment"])
                harness.write_json(directory / "jmh.json", [row])
            args = harness.parser().parse_args(
                ["compare", "--micro", "--check", str(before), str(after)]
            )
            with contextlib.redirect_stdout(io.StringIO()):
                harness.compare(args)

            fewer_forks = copy.deepcopy(row)
            fewer_forks["forks"] = 2
            fewer_forks["primaryMetric"]["rawData"] = [[9, 10], [10, 11]]
            harness.write_json(before / "jmh.json", [fewer_forks])
            harness.write_json(after / "jmh.json", [fewer_forks])
            with contextlib.redirect_stdout(io.StringIO()), self.assertRaisesRegex(ValueError, "fewer than 3"):
                harness.compare(args)


if __name__ == "__main__":
    unittest.main()
