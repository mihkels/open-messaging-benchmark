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

# Unit tests for .github/scripts/e2e-matrix.sh.
set -euo pipefail

cd "$(dirname "$0")"
REPO_ROOT=$(cd ../.. && pwd)

failures=0

parse_output() {
    local output="$1"
    run_tc="" tc_json="" run_compose="" compose_json="" run_conformance="" conformance_json=""
    while IFS= read -r line; do
        case "$line" in
            run_testcontainers=*) run_tc=${line#run_testcontainers=} ;;
            testcontainers_matrix=*) tc_json=${line#testcontainers_matrix=} ;;
            run_compose=*) run_compose=${line#run_compose=} ;;
            compose_matrix=*) compose_json=${line#compose_matrix=} ;;
            run_conformance=*) run_conformance=${line#run_conformance=} ;;
            conformance_matrix=*) conformance_json=${line#conformance_matrix=} ;;
        esac
    done <<< "$output"
}

validate_json() {
    local label="$1" json="$2"
    if command -v jq > /dev/null 2>&1; then
        if ! jq -e '.include | type == "array"' <<< "$json" > /dev/null; then
            echo "FAIL  $label: invalid JSON matrix: $json"
            failures=$((failures + 1))
            return 1
        fi
    else
        python3 -c 'import json,sys; d=json.loads(sys.argv[1]); assert isinstance(d.get("include"), list)' "$json"
    fi
}

json_names() {
    local json="$1"
    if command -v jq > /dev/null 2>&1; then
        jq -r '[.include[].name] | join(",")' <<< "$json"
    else
        python3 -c 'import json,sys; d=json.loads(sys.argv[1]); print(",".join(x["name"] for x in d["include"]))' "$json"
    fi
}

json_field_for() {
    local json="$1" name="$2" field="$3"
    if command -v jq > /dev/null 2>&1; then
        jq -r --arg n "$name" --arg f "$field" '.include[] | select(.name == $n) | .[$f] // ""' <<< "$json"
    else
        python3 -c 'import json,sys; d=json.loads(sys.argv[1]); print(next((x.get(sys.argv[3], "") for x in d["include"] if x["name"] == sys.argv[2]), ""))' "$json" "$name" "$field"
    fi
}

assert_eq() {
    local label="$1" expected="$2" actual="$3"
    if [[ "$actual" == "$expected" ]]; then
        echo "ok    $label"
    else
        echo "FAIL  $label: expected '$expected', got '$actual'"
        failures=$((failures + 1))
    fi
}

# A copy without the Kafka JMS provider jar, which a developer may have in the checkout
tmp_root=$(mktemp -d)
trap 'rm -rf "$tmp_root"' EXIT
mkdir -p "$tmp_root/drivers/java" "$tmp_root/e2e-tests/src/test/java/io/github/mihkels/omb/e2e" "$tmp_root/e2e-tests/compose"
cp -R "$REPO_ROOT/drivers/java/"* "$tmp_root/drivers/java/"
if [[ -d "$REPO_ROOT/drivers/rust" ]]; then
    mkdir -p "$tmp_root/drivers/rust"
    cp -R "$REPO_ROOT/drivers/rust/"* "$tmp_root/drivers/rust/"
fi
if [[ -d "$REPO_ROOT/drivers/go" ]]; then
    mkdir -p "$tmp_root/drivers/go"
    cp -R "$REPO_ROOT/drivers/go/"* "$tmp_root/drivers/go/"
fi
cp -R "$REPO_ROOT/e2e-tests/src/test/java/io/github/mihkels/omb/e2e/"* "$tmp_root/e2e-tests/src/test/java/io/github/mihkels/omb/e2e/"
cp "$REPO_ROOT/e2e-tests/compose/stacks.txt" "$REPO_ROOT/e2e-tests/compose/cases.txt" "$REPO_ROOT/e2e-tests/compose/artifacts.txt" "$tmp_root/e2e-tests/compose/"
export E2E_MATRIX_ROOT="$tmp_root"
unset OMB_E2E_KAFKA_JMS_JAR

# 1. Verify schedule mode maps every *E2eIT.java and every Compose stack.
out=$(./e2e-matrix.sh --event schedule)
parse_output "$out"
validate_json "schedule tc" "$tc_json"
validate_json "schedule compose" "$compose_json"
validate_json "schedule conformance" "$conformance_json"
assert_eq "schedule run_testcontainers" "true" "$run_tc"
assert_eq "schedule run_compose" "true" "$run_compose"
assert_eq "schedule run_conformance" "true" "$run_conformance"

expected_tc_drivers="artemis,bookkeeper,jms,kafka,kop,mqtt5,nats,nats-streaming,nsq,pravega,pulsar,rabbitmq,redis,rocketmq,rocketmq5,harness"
assert_eq "schedule tc lanes" "$expected_tc_drivers" "$(json_names "$tc_json")"

expected_compose_stacks="kafka,kafka-rs,pulsar,rabbitmq,redis,artemis,nats,nats-go,nats-streaming,nsq,rocketmq,rocketmq5,mqtt5,bookkeeper,pravega,kop,jms-artemis,jms-pulsar"
assert_eq "schedule compose stacks" "$expected_compose_stacks" "$(json_names "$compose_json")"
assert_eq "schedule conformance drivers" "kafka-rs,nats-go" "$(json_names "$conformance_json")"

scheduled_compose=$compose_json
scheduled_tc=$tc_json
expected_pr_tc="artemis-kafka,bookkeeper-rabbitmq,jms,kop,mqtt5-redis,nats-nats-streaming,nsq-rocketmq5,pravega-rocketmq,pulsar,harness"
expected_pr_compose="contract-kafka,kafka,kafka-2,kafka-rs,pulsar,pulsar-2,rabbitmq,rabbitmq-2,redis,redis-2,artemis,nats,nats-go,nats-streaming,nsq,rocketmq,rocketmq5,mqtt5,bookkeeper,pravega,kop,kop-2,jms-artemis,jms-pulsar,jms-pulsar-2"

# Verify every *E2eIT.java file in the repository appears in the schedule matrix.
all_tc_classes=$(if command -v jq > /dev/null 2>&1; then
    jq -r '[.include[].tests] | join(",")' <<< "$tc_json"
else
    python3 -c 'import json,sys; d=json.loads(sys.argv[1]); print(",".join(x["tests"] for x in d["include"]))' "$tc_json"
fi)
while IFS= read -r f; do
    cls=$(basename "$f" .java)
    [[ "$cls" == "BaseE2eIT" ]] && continue
    if [[ ",$all_tc_classes," != *",$cls,"* ]]; then
        echo "FAIL  *E2eIT.java coverage: $cls is missing from schedule matrix"
        failures=$((failures + 1))
    fi
done < <(find "$REPO_ROOT/e2e-tests/src/test/java" -name '*E2eIT.java')
echo "ok    every *E2eIT.java file is mapped"

touch "$tmp_root/kafka-jms-client.jar"
out=$(OMB_E2E_KAFKA_JMS_JAR="$tmp_root/kafka-jms-client.jar" ./e2e-matrix.sh --event workflow_dispatch --suite compose --driver jms)
parse_output "$out"
assert_eq "jms-kafka runs with a provider jar" "jms-artemis,jms-pulsar,jms-kafka" "$(json_names "$compose_json")"

# 2. Verify workflow_dispatch filtering by suite and driver.
out=$(./e2e-matrix.sh --event workflow_dispatch --suite testcontainers --driver rabbitmq)
parse_output "$out"
validate_json "dispatch tc rabbitmq" "$tc_json"
validate_json "dispatch compose empty" "$compose_json"
assert_eq "dispatch tc rabbitmq run_tc" "true" "$run_tc"
assert_eq "dispatch tc rabbitmq run_compose" "false" "$run_compose"
assert_eq "dispatch tc rabbitmq names" "rabbitmq" "$(json_names "$tc_json")"
assert_eq "dispatch tc rabbitmq tests" "RabbitMqE2eIT,RabbitMq41E2eIT" "$(json_field_for "$tc_json" rabbitmq tests)"

out=$(./e2e-matrix.sh --event workflow_dispatch --suite compose --driver jms)
parse_output "$out"
validate_json "dispatch compose jms" "$compose_json"
assert_eq "dispatch compose jms run_tc" "false" "$run_tc"
assert_eq "dispatch compose jms run_compose" "true" "$run_compose"
assert_eq "dispatch compose jms stacks" "jms-artemis,jms-pulsar" "$(json_names "$compose_json")"
assert_eq "dispatch compose jms-artemis cases" "jms-artemis-contract,jms-artemis-transactions" "$(json_field_for "$compose_json" jms-artemis cases)"
assert_eq "dispatch compose jms run_conformance" "false" "$run_conformance"

out=$(./e2e-matrix.sh --event workflow_dispatch --suite conformance)
parse_output "$out"
validate_json "dispatch conformance all" "$conformance_json"
assert_eq "dispatch conformance run_tc" "false" "$run_tc"
assert_eq "dispatch conformance run_compose" "false" "$run_compose"
assert_eq "dispatch conformance run_conformance" "true" "$run_conformance"
assert_eq "dispatch conformance drivers" "kafka-rs,nats-go" "$(json_names "$conformance_json")"

out=$(./e2e-matrix.sh --event workflow_dispatch --suite conformance --driver nats-go)
parse_output "$out"
assert_eq "dispatch conformance nats-go" "nats-go" "$(json_names "$conformance_json")"

# 3. Verify pull_request path selection.
check_pr() {
    local label="$1" exp_tc="$2" exp_tc_names="$3" exp_compose="$4" exp_compose_names="$5"
    shift 5
    local out
    out=$(printf '%s\n' "$@" | ./e2e-matrix.sh --event pull_request)
    parse_output "$out"
    validate_json "$label tc" "$tc_json"
    validate_json "$label compose" "$compose_json"
    assert_eq "$label run_tc" "$exp_tc" "$run_tc"
    assert_eq "$label tc_names" "$exp_tc_names" "$(json_names "$tc_json")"
    assert_eq "$label run_compose" "$exp_compose" "$run_compose"
    assert_eq "$label compose_names" "$exp_compose_names" "$(json_names "$compose_json")"
}

# RabbitMQ driver PR -> ONLY RabbitMQ TC + RabbitMQ Compose
check_pr "pr rabbitmq" \
    true "rabbitmq" \
    true "contract-rabbitmq,rabbitmq" \
    drivers/java/rabbitmq/src/main/java/RabbitMqDriver.java

check_pr "pr rabbitmq example" \
    true "rabbitmq" \
    true "contract-rabbitmq,rabbitmq" \
    drivers/java/rabbitmq/configuration/rabbitmq.yaml

out=$(printf '%s\n' drivers/java/rabbitmq/src/main/java/RabbitMqDriver.java | ./e2e-matrix.sh --event pull_request)
parse_output "$out"
assert_eq "pr rabbitmq tests" "RabbitMqE2eIT,RabbitMq41E2eIT" "$(json_field_for "$tc_json" rabbitmq tests)"
assert_eq "pr rabbitmq fast check" "rabbitmq-contract" "$(json_field_for "$compose_json" contract-rabbitmq cases)"
assert_eq "pr rabbitmq compose cases" "rabbitmq-classic-fanout,rabbitmq-stream" "$(json_field_for "$compose_json" rabbitmq cases)"

# Kafka driver PR -> includes dependent kop
check_pr "pr kafka" \
    true "kafka,kop" \
    true "contract-kafka,kafka,kafka-2,kop,kop-2" \
    drivers/java/kafka/src/main/java/KafkaDriver.java

# Pulsar driver PR -> includes dependent kop
check_pr "pr pulsar" \
    true "kop,pulsar" \
    true "contract-pulsar,pulsar,kop,kop-2" \
    drivers/java/pulsar/src/main/java/PulsarDriver.java

# Docs-only PR -> empty matrices
check_pr "pr docs only" \
    false "" \
    false "" \
    README.md docs/development/testing-a-driver.md drivers/java/redis/README.md e2e-tests/compose/README.md

# Unrelated workflows / docker / k8s -> empty matrices
check_pr "pr unrelated" \
    false "" \
    false "" \
    .github/workflows/docs.yml docker/Dockerfile deployment/a.yaml

check_pr "pr Java unit tests" false "" false "" \
    sdk/java/sdk-java/src/test/java/DriverTest.java framework/tool/src/test/java/ToolTest.java \
    drivers/java/kafka/src/test/java/KafkaTest.java
check_pr "pr tests and runtime" true "redis" true "contract-redis,redis" \
    drivers/java/kafka/src/test/java/Test.java drivers/java/redis/src/main/java/Driver.java
check_pr "pr contract only" true "mqtt5" true "mqtt5" drivers/java/mqtt5/src/main/java/Driver.java
check_pr "pr deleted driver" true "$expected_pr_tc" true "$expected_pr_compose" \
    drivers/java/removed/src/test/java/Test.java
check_pr "pr shared fixtures" true "$expected_pr_tc" true "$expected_pr_compose" \
    sdk/java/worker-protocol/src/test/resources/golden/driver-protocol/vectors/test.json

# SDK / framework / root pom -> full matrices
check_pr "pr sdk" \
    true "$expected_pr_tc" \
    true "$expected_pr_compose" \
    sdk/java/sdk-java/src/main/java/Driver.java

check_pr "pr framework" \
    true "$expected_pr_tc" \
    true "$expected_pr_compose" \
    framework/benchmark-framework/src/main/java/Worker.java

check_pr "pr root pom" \
    true "$expected_pr_tc" \
    true "$expected_pr_compose" \
    pom.xml

# Compare actual cases, including duplicates and stack assignments, not just lane names.
python3 - "$scheduled_compose" "$compose_json" "$scheduled_tc" "$tc_json" <<'PYTHON'
import json
import sys

def tests(matrix):
    return sorted(test for lane in json.loads(matrix)["include"] for test in lane["tests"].split(","))

if tests(sys.argv[3]) != tests(sys.argv[4]):
    sys.exit("Full PR and scheduled Testcontainers classes differ")

def cases(matrix):
    lanes = json.loads(matrix)["include"]
    return sorted((lane["stack"], case) for lane in lanes for case in lane["cases"].split(","))

lanes = json.loads(sys.argv[2])["include"]
for lane in lanes:
    if not 1 <= len(lane["cases"].split(",")) <= 2:
        sys.exit(f"Unexpected PR case count: {lane}")
    if lane["pinned"] != (lane["stack"] in {"jms-artemis", "jms-pulsar", "kop"}):
        sys.exit(f"Incorrect pinned artifact selection: {lane}")
if cases(sys.argv[1]) != cases(sys.argv[2]):
    sys.exit("Full PR and scheduled Compose cases differ")
PYTHON

check_pr "pr jms" true "jms" true "contract-jms-artemis,jms-artemis,jms-pulsar,jms-pulsar-2" \
    drivers/java/jms/src/main/java/Driver.java
assert_eq "jms second shard stack" jms-pulsar "$(json_field_for "$compose_json" jms-pulsar-2 stack)"
assert_eq "jms second shard cases" jms-pulsar-transactions "$(json_field_for "$compose_json" jms-pulsar-2 cases)"

check_pr "pr driver selection of the distribution" \
    true "$expected_pr_tc" \
    true "$expected_pr_compose" \
    docker/select-drivers.sh

check_pr "pr driver list of the distribution" \
    true "$expected_pr_tc" \
    true "$expected_pr_compose" \
    docker/drivers.txt

# Targeted e2e-tests changes
check_pr "pr single E2eIT" \
    true "rabbitmq" \
    false "" \
    e2e-tests/src/test/java/io/github/mihkels/omb/e2e/RabbitMqE2eIT.java

check_pr "pr harness IT" \
    true "harness" \
    false "" \
    e2e-tests/src/test/java/io/github/mihkels/omb/e2e/FunctionalSmokeIT.java

check_pr "pr shared testcontainers harness" \
    true "$expected_tc_drivers" \
    false "" \
    e2e-tests/src/test/java/io/github/mihkels/omb/e2e/BaseE2eIT.java

check_pr "pr shared compose harness" \
    false "" \
    true "$expected_pr_compose" \
    e2e-tests/compose/run-e2e.sh

check_pr "pr compose stack redis" \
    false "" \
    true "contract-redis,redis" \
    e2e-tests/compose/stacks/redis.yaml

check_pr "pr compose stack artemis" \
    false "" \
    true "contract-artemis,artemis,jms-artemis" \
    e2e-tests/compose/stacks/artemis.yaml

check_pr "pr compose driver yaml" \
    true "redis" \
    true "contract-redis,redis" \
    e2e-tests/compose/drivers/redis.yaml

check_pr "pr drivers/rust/kafka" \
    false "" \
    true "kafka-rs" \
    drivers/rust/kafka/src/main.rs
assert_eq "pr drivers/rust/kafka conformance" "kafka-rs" "$(json_names "$conformance_json")"

check_pr "pr drivers/rust/kafka config" \
    false "" \
    true "kafka-rs" \
    drivers/rust/kafka/configuration/kafka-rs.yaml
assert_eq "pr drivers/rust/kafka config conformance" "kafka-rs" "$(json_names "$conformance_json")"

check_pr "pr compose kafka-rs driver yaml" \
    false "" \
    true "kafka-rs" \
    e2e-tests/compose/drivers/kafka-rs.yaml
assert_eq "pr compose kafka-rs conformance" "kafka-rs" "$(json_names "$conformance_json")"

check_pr "pr drivers/go/nats" \
    false "" \
    true "nats-go" \
    drivers/go/nats/driver.go
assert_eq "pr drivers/go/nats conformance" "nats-go" "$(json_names "$conformance_json")"

check_pr "pr drivers/go/nats config" \
    false "" \
    true "nats-go" \
    drivers/go/nats/configuration/nats-go.yaml
assert_eq "pr drivers/go/nats config conformance" "nats-go" "$(json_names "$conformance_json")"

check_pr "pr compose nats-go driver yaml" \
    false "" \
    true "nats-go" \
    e2e-tests/compose/drivers/nats-go.yaml
assert_eq "pr compose nats-go conformance" "nats-go" "$(json_names "$conformance_json")"

check_pr "pr compose nats-go stack" \
    false "" \
    true "nats-go" \
    e2e-tests/compose/stacks/nats-go.yaml
assert_eq "pr compose nats-go stack conformance" "false" "$run_conformance"

check_pr "pr sdk/rust" \
    false "" \
    true "kafka-rs" \
    sdk/rust/src/lib.rs
assert_eq "pr sdk/rust conformance" "kafka-rs" "$(json_names "$conformance_json")"

check_pr "pr sdk/go" \
    false "" \
    true "nats-go" \
    sdk/go/driver.go
assert_eq "pr sdk/go conformance" "nats-go" "$(json_names "$conformance_json")"

check_pr "pr e2e workflow" \
    true "$expected_pr_tc" \
    true "$expected_pr_compose" \
    .github/workflows/e2e.yml

check_pr "pr e2e-matrix script" \
    true "$expected_pr_tc" \
    true "$expected_pr_compose" \
    .github/scripts/e2e-matrix.sh

# 4. Verify loud failures on unmapped *E2eIT.java, unmapped driver, and bad inputs.
# In a subpackage, where Maven finds it too
mkdir "$tmp_root/e2e-tests/src/test/java/io/github/mihkels/omb/e2e/sub"
touch "$tmp_root/e2e-tests/src/test/java/io/github/mihkels/omb/e2e/sub/UnmappedNewE2eIT.java"
if err=$(./e2e-matrix.sh --event schedule 2>&1); then
    echo "FAIL  unmapped E2eIT should fail loudly"
    failures=$((failures + 1))
else
    if [[ "$err" == *"Unmapped E2E test class: UnmappedNewE2eIT.java"* ]]; then
        echo "ok    unmapped E2eIT fails loudly"
    else
        echo "FAIL  unexpected error for unmapped E2eIT: $err"
        failures=$((failures + 1))
    fi
fi
rm -r "$tmp_root/e2e-tests/src/test/java/io/github/mihkels/omb/e2e/sub"

mkdir -p "$tmp_root/drivers/java/brandnew"
touch "$tmp_root/drivers/java/brandnew/pom.xml"
if err=$(./e2e-matrix.sh --event schedule 2>&1); then
    echo "FAIL  driver without E2eIT should fail loudly"
    failures=$((failures + 1))
else
    if [[ "$err" == *"Driver 'brandnew' has no mapped *E2eIT.java"* ]]; then
        echo "ok    driver without E2eIT fails loudly"
    else
        echo "FAIL  unexpected error for driver without E2eIT: $err"
        failures=$((failures + 1))
    fi
fi

rm -r "$tmp_root/drivers/java/brandnew"

sed -i.bak '/^kop-nar/d' "$tmp_root/e2e-tests/compose/artifacts.txt"
if err=$(./e2e-matrix.sh --event workflow_dispatch --suite compose --driver kop 2>&1); then
    echo "FAIL  missing kop-nar artifact should fail loudly"
    failures=$((failures + 1))
else
    assert_eq "missing kop-nar artifact fails loudly" \
        "Stack 'kop' needs a kop-nar entry in $tmp_root/e2e-tests/compose/artifacts.txt" "$err"
fi
mv "$tmp_root/e2e-tests/compose/artifacts.txt.bak" "$tmp_root/e2e-tests/compose/artifacts.txt"

# Without changed-areas.sh next to it
cp e2e-matrix.sh "$tmp_root/"
if echo drivers/java/redis/pom.xml | "$tmp_root/e2e-matrix.sh" --event pull_request > /dev/null 2>&1; then
    echo "FAIL  failing changed-areas.sh should fail the selection"
    failures=$((failures + 1))
else
    echo "ok    failing changed-areas.sh fails the selection"
fi

if ./e2e-matrix.sh --event workflow_dispatch --driver unknown-driver 2>/dev/null; then
    echo "FAIL  unknown driver should fail"
    failures=$((failures + 1))
else
    echo "ok    unknown driver rejected"
fi

if ./e2e-matrix.sh --event workflow_dispatch --suite invalid 2>/dev/null; then
    echo "FAIL  invalid suite should fail"
    failures=$((failures + 1))
else
    echo "ok    invalid suite rejected"
fi

exit $((failures > 0))
