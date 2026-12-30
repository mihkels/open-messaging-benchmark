[Edit this page](https://github.com/mihkels/open-messaging-benchmark/edit/main/docs/development/adr/0011-versioned-result-format.md "Edit this page")

# ADR 0011: Version the result format and change it only by addition

- **Status:** Accepted, implemented
- **Date:** 2026-11-06
- **Issue:** [#43](https://github.com/mihkels/open-messaging-benchmark/issues/43), implemented in [#124](https://github.com/mihkels/open-messaging-benchmark/pull/124)
- **Scope:** `benchmark-framework` (`TestResult`), `docs/reference/results-schema.json`, every reader of result files (`tool`, CSV export, HTML report)

## Context

Weeks after a run nobody could tell which driver settings, JVM, worker count or code version had produced a result file. Every consumer, such as charts, run comparison and CI gates, had to recompute the headline numbers itself, and nothing could merge runs or recompute a percentile exactly.

## Decision drivers

- A result file explains itself: what ran, where and with which code.
- Existing readers keep working when the format grows.
- Exact recomputation is possible without making every file large.

## Options considered

- **Change existing fields in place.** Rejected: old readers would break.
- **Always embed raw histograms.** Rejected because of file size; they are opt-in.
- **Add new top-level blocks behind a schema version.** Chosen.

## Decision

Result files carry a `schemaVersion`, a `metadata` block (run ID, timestamps, OMB version and git commit, JDK and JVM options, worker count, the resolved workload, and the driver configuration with secrets redacted) and a `summary` of the measured window after warm-up. `--include-histograms` adds the raw HdrHistograms. The format changes only by addition: existing fields keep their names, units and meanings, readers must keep reading older versions, and the version is bumped once per change set rather than once per field.

## Consequences

- Files from every earlier version still load; readers treat missing blocks as absent.
- Exact merging and percentile recomputation need files written with `--include-histograms`.
- `docs/reference/results-schema.json` is written by hand and rejects unknown nested fields, so every new field needs a schema update in the same change.
- The `tool` JSON report has its own, separate schema version.
- **Enforced by:** `ResultsSchemaTest`, which validates a golden result against `results-schema.json`, and `TestResultJsonTest`, which reads version 1 and 2 files and round-trips the current one. The rules are in [Results schema](../../../reference/results-schema/).

Was this page helpful?

Thanks for your feedback!

Thanks for your feedback! Help us improve this page by [opening an issue](https://github.com/mihkels/open-messaging-benchmark/issues/new?title=%5BDocs%5D+ADR%200011%3A%20Versioned%20result%20format&body=Page:+/development/adr/0011-versioned-result-format/).
