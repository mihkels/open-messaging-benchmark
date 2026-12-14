# Tool

> **Note:** See [Workload generation](https://mihkels.github.io/open-messaging-benchmark/guides/workload-generation/) and [Comparing runs](https://mihkels.github.io/open-messaging-benchmark/guides/comparing-runs/) in the documentation site for usage guides.

## `BenchmarkReport`

Reports on benchmark result files; run it with `bin/benchmark-report`. The `diff` command compares
baseline result files with candidate result files:

```bash
bin/benchmark-report diff --baseline a1.json a2.json a3.json --candidate b1.json b2.json b3.json \
  --format markdown --fail-on-regression 10%
```

The build writes the tool's runtime classpath to `tool/target/classpath.txt`, which the script uses
when run from the source tree.

## `WorkloadGenerationTool`

Generates a set of `Workload` definition files from a `WorkloadSetTemplate` file.

### Example

Template:

```yaml
nameFormat: "${topics}-topics-${partitionsPerTopic}-partitions-${messageSize}b-${producersPerTopic}p-${consumerPerSubscription}c-${producerRate}"
topics: [1]
partitionsPerTopic: [1]
messageSize: [100]
payloadFile: "payload/payload-100b.data"
keyDistributor: "NO_KEY"
useRandomizedPayloads: false
randomBytesRatio: 0.0
randomizedPayloadPoolSize: 0
subscriptionsPerTopic: [1]
consumerPerSubscription: [1, 2, 4, 8, 16, 32, 64]
producersPerTopic: [1, 2, 4, 8, 16, 32, 64]
producerRate: [50000]
consumerBacklogSizeGB: 0
testDurationMinutes: 15
warmupDurationMinutes: 0
```

Save the template as `template.yaml`. From the repository root, build with JDK 27 and create the
tool's runtime classpath:

```bash
package/build-dist.sh
mvn -q -f framework -pl tool dependency:build-classpath -Dmdep.outputFile=target/classpath.txt
mkdir my-workloads
java -cp "framework/tool/target/classes:$(cat framework/tool/target/classpath.txt)" \
  io.github.mihkels.omb.tool.workload.WorkloadGenerationTool \
  --template-file template.yaml --output-folder my-workloads
```

The tool creates 49 YAML files, one for each producer/consumer combination. When randomized
payloads are disabled, the payload file must contain exactly `messageSize` bytes. Its log includes:

```
Generated 49 workloads
```

Example generated workload:

```yaml
name: "1-topics-1-partitions-100b-64p-2c-50k"
topics: 1
partitionsPerTopic: 1
keyDistributor: "NO_KEY"
messageSize: 100
useRandomizedPayloads: false
randomBytesRatio: 0.0
randomizedPayloadPoolSize: 0
payloadFile: "payload/payload-100b.data"
subscriptionsPerTopic: 1
producersPerTopic: 64
consumerPerSubscription: 2
producerRate: 50000
consumerBacklogSizeGB: 0
testDurationMinutes: 15
warmupDurationMinutes: 0
```

