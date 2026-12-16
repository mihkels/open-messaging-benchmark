#!/usr/bin/env bash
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

# Checks changed-areas.sh: one case per row of the table in docs/development/building-the-project.md.
set -euo pipefail

cd "$(dirname "$0")"

failures=0

# check <roots> <drivers> <distribution> <performance> <changed path>...
check() {
    local expected actual
    expected="$1|$2|$3|$4"
    shift 4
    actual=$(printf '%s\n' "$@" | ./changed-areas.sh | sed -E \
        -e 's/\{"name":"([a-z]*)","dir":"[^"]*"\}/\1/g' -e 's/^roots=\[(.*)\]$/\1/' \
        -e 's/^(drivers|distribution|performance)=//' | paste -s -d'|' -)
    if [[ "$actual" == "$expected" ]]; then
        echo "ok    $*"
    else
        echo "FAIL  $*: expected $expected, got $actual"
        failures=$((failures + 1))
    fi
}

everything() { check sdk,framework,drivers all true true "$@"; }

everything sdk/java/sdk-java/src/main/java/A.java
everything sdk/java/pom.xml
everything sdk/java/worker-protocol/src/test/resources/golden/driver-protocol/vectors/test.json
everything sdk/java/new-module/src/test/java/NewTest.java
everything framework/tool/src/test/java/Test.java sdk/java/sdk-java/src/main/java/Driver.java
check sdk '' false false sdk/java/sdk-java/src/test/java/WorkerTest.java
check sdk '' false false sdk/java/worker-protocol/src/test/java/ProtocolTest.java
check framework '' false false framework/benchmark-framework/src/test/java/WorkerTest.java
check framework '' true true framework/performance-harness/src/test/java/HarnessTest.java
check sdk,framework '' false false sdk/java/metrics-otlp/src/test/java/Test.java framework/tool/src/test/java/Test.java
check drivers kafka,kop false false drivers/java/kafka/src/test/java/KafkaTest.java
everything pom.xml
everything etc/checkstyle.xml
everything .mvn/jvm.config
everything mise.toml
everything package/src/assemble/bin.xml
everything e2e-tests/compose/workloads/a.yaml
everything .github/workflows/pr-build-and-test.yml
everything .github/scripts/changed-areas.sh
everything a-new-directory/file
everything README.md a-new-directory/file

check framework '' true true framework/benchmark-framework/src/main/java/A.java
check framework '' true true bin/omb-launch.sh
check framework '' false false workloads/a.yaml
check framework '' false false workloads/max-rate/a.yaml
check framework '' false false payload/a.data
check framework '' false false examples/quickstart/drivers/kafka.yaml
check '' '' false false examples/quickstart/docker-compose.yaml
check sdk,framework '' false false docs/reference/driver-protocol.md

check drivers redis false false drivers/java/redis/src/main/java/A.java
check framework,drivers redis,nats false false drivers/java/redis/pom.xml drivers/java/nats/pom.xml
check drivers redis false false drivers/java/redis/src/main/plugin/plugin.yaml
# kop depends on the Kafka and Pulsar drivers
check drivers kafka,kop false false drivers/java/kafka/src/main/java/A.java
check framework,drivers redis false false drivers/java/redis/configuration/redis.yaml
# Renames report both the old and new paths.
check framework,drivers redis false false drivers/java/redis/redis.yaml
check drivers all true false drivers/java/pom.xml
check framework,drivers all true false drivers/java/pom.xml drivers/java/redis/pom.xml
check framework,drivers all true false drivers/java/a-removed-driver/pom.xml

check '' '' false false README.md docs/index.md drivers/java/redis/README.md
check '' '' false false deployment/a.yaml docker/Dockerfile docker-bake.hcl
check '' '' false false drivers/rust/kafka/src/main.rs drivers/go/nats/main.go sdk/rust/Cargo.toml sdk/go/go.mod
check framework '' false false drivers/rust/kafka/configuration/kafka-rs.yaml
check framework '' false false sdk/rust/tests/clause_coverage.rs
check framework '' false false sdk/go/loopback/driver_test.go
check '' '' false false .github/workflows/docs.yml examples/external-driver-plugin/pom.xml

exit $((failures > 0))
