<!--
Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Workload generation

For parameter sweeps, such as latency at increasing producer counts, write a template and let the
`WorkloadGenerationTool` produce one workload file per combination. The tool lives in the `tool`
module and runs from a source checkout.

## Template

```yaml
nameFormat: "${topics}-topics-${partitionsPerTopic}-partitions-${messageSize}b-${producersPerTopic}p-${consumerPerSubscription}c-${producerRate}"
topics: [1]
partitionsPerTopic: [16]
messageSize: [1024]
payloadFile: "payload/payload-1Kb.data"
keyDistributor: "NO_KEY"
useRandomizedPayloads: false
randomBytesRatio: 0.0
randomizedPayloadPoolSize: 0
subscriptionsPerTopic: [1]
consumerPerSubscription: [1, 2, 4]
producersPerTopic: [1, 2, 4]
producerRate: [10000, 50000]
consumerBacklogSizeGB: 0
testDurationMinutes: 15
warmupDurationMinutes: 1
```

These fields are lists, and the tool writes the Cartesian product of their values:

`topics`, `partitionsPerTopic`, `messageSize`, `subscriptionsPerTopic`, `producersPerTopic`,
`consumerPerSubscription`, `producerRate`.

An empty or omitted list defaults to `1` for the topic, partition, subscription, producer, and
consumer counts, `1024` for `messageSize`, and `10000` for `producerRate`.

The other fields are single values copied into every workload. The example produces
`1 × 1 × 1 × 1 × 3 × 3 × 2 = 18` files. The template does not support `messageSizeDistribution`,
`payloadGenerator`, `headers`, `backlogDrainRatio`, `consumerPause`, `thresholds`, `checks`,
`repeat`, `verifyDelivery` or `partitionTelemetry`; add them to the generated files by hand if
needed. With a fixed `payloadFile`, list only one `messageSize`, because the file length must match
it.
For hot-key workloads, set `keyDistributor: ZIPFIAN` and optionally add
`keyDistribution: {keys: 10000, exponent: 0.99}`; the same settings are copied to each workload.

## Names

`nameFormat` builds each workload's `name` and its file name, `<name>.yaml`. Every supported workload
field in the template can be used as `${field}`; `nameFormat` itself and the unsupported fields cannot.
Counts are abbreviated (`50000` becomes `50k`, `2000000` becomes `2m`), and a `producerRate` of
10,000,000 or more is written as `max-rate`.

A template may set [`stages`](rate-profiles.md). They are copied into every workload, which then
has `producerRate: 0` and `testDurationMinutes: 0`; `${producerRate}` is written as `stages` and
`${stages}` as the number of stages. A `producerRate` list cannot be combined with `stages`.

Fields you leave out get defaults: `nameFormat` is
`${topics}-topics-${partitionsPerTopic}-partitions-${messageSize}b-${producersPerTopic}p-${consumerPerSubscription}c-${producerRate}`,
`keyDistributor` is `NO_KEY`, `testDurationMinutes` is 5 and `warmupDurationMinutes` is 1. Unknown
fields are skipped with a warning, so check the log for misspelt names: a list under a misspelt
key is not part of the sweep.

Because results are named after the workload file, a descriptive format makes result files easy to
group later.

## Running the tool

Build the project with JDK 27, create the tool's classpath and run it from the repository root:

```bash
package/build-dist.sh
mvn -q -f framework -pl tool dependency:build-classpath -Dmdep.outputFile=target/classpath.txt
mkdir -p my-workloads
java -cp "framework/tool/target/classes:$(cat framework/tool/target/classpath.txt)" \
  io.github.mihkels.omb.tool.workload.WorkloadGenerationTool \
  --template-file template.yaml --output-folder my-workloads
```

The tool logs `Generated 18 workloads`. See
[Building the project](../development/building-the-project.md) for build prerequisites.

## Running the generated set

```bash
bin/benchmark --drivers drivers/java/kafka/configuration/kafka-latency.yaml --workers-file workers.yaml my-workloads/*.yaml
```

Every workload runs in turn and writes its own result file. Leave out `-o`, which would make all of
them write to the same file. A sweep of 18 workloads at 16 minutes each takes almost five hours, so
estimate the total before starting.
