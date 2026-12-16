[Edit this page](https://github.com/mihkels/open-messaging-benchmark/edit/main/docs/guides/ci-gating.md "Edit this page")

# CI performance gates

Use the workload's optional `thresholds` block to make a completed benchmark run fail when its measured steady-state results miss an SLO:

```
name: service-performance
topics: 1
partitionsPerTopic: 16
subscriptionsPerTopic: 1
consumerPerSubscription: 1
producersPerTopic: 1
producerRate: 50000
messageSize: 1024
payloadFile: payload/payload-1Kb.data
warmupDurationMinutes: 1
testDurationMinutes: 10
thresholds:
  maxPublishLatency99Ms: 25
  minThroughputRatio: 0.95
```

The latency limit is checked against the aggregated measured publish p99 in milliseconds. The throughput ratio is average measured publish rate divided by `producerRate`; rate-discovery workloads (`producerRate: 0`) cannot use this check. Warm-up measurements are discarded before threshold evaluation.

To also gate on delivery correctness, add `verifyDelivery: true` and limit the lost and duplicated messages it counts with `maxLostMessages` and `maxDuplicatedMessages`; see [Delivery verification](../results/#delivery-verification).

Run the workload as usual in CI and use its process status as the gate:

```
bin/benchmark --drivers drivers/java/kafka/configuration/kafka-latency.yaml \
  --output result.json ci-workload.yaml
```

Exit status `0` means all configured checks passed. Status `2` means the run completed but a threshold failed; other non-zero statuses indicate a run, configuration or cleanup error. The result JSON is written before the threshold exit and includes a `thresholds` object with the overall status and each check's limit, observed value and status. The coordinator also prints a pass/fail table. Without a `thresholds` block, behavior is unchanged.

Thresholds trust the measurement. Add `--fail-on-invalid` to also fail with status `3` when the run's [validity verdict](../results/#validity-verdict) is `invalid`, for example because the publish rate fell short of the target, or `--fail-on-warning` to fail on `warning` as well. Status `3` wins when a threshold also failed; see [Exit codes](../../reference/cli/#exit-codes).

Keep the workload, driver configuration and result JSON as CI artifacts to make regressions reproducible. To gate on a change relative to an earlier run, rather than on a fixed limit, compare the result files with `bin/benchmark-report diff --fail-on-regression`; see [Comparing runs](../comparing-runs/). Choose limits based on stable repeated measurements and use a sufficiently long measured window for reliable tail latency; see [reproducibility](../../methodology/reproducibility/).

Was this page helpful?

Thanks for your feedback!

Thanks for your feedback! Help us improve this page by [opening an issue](https://github.com/mihkels/open-messaging-benchmark/issues/new?title=%5BDocs%5D+CI%20performance%20gates&body=Page:+/guides/ci-gating/).
