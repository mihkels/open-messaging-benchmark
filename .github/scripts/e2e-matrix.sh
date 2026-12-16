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

# Computes GitHub Actions matrices for the end-to-end Testcontainers and Compose suites.
#
# Usage:
#   .github/scripts/e2e-matrix.sh [--event <schedule|workflow_dispatch|pull_request>]
#                                 [--suite <all|testcontainers|compose|conformance>]
#                                 [--driver <name|all>]
#
# For pull_request, changed repository paths are read from stdin.
# Prints GitHub Actions outputs:
#   run_testcontainers=true|false
#   testcontainers_matrix={"include":[...]}
#   run_compose=true|false
#   compose_matrix={"include":[...]}
#   run_conformance=true|false
#   conformance_matrix={"include":[...]}
set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
REPO_ROOT="${E2E_MATRIX_ROOT:-$(cd "$SCRIPT_DIR/../.." && pwd)}"
CHANGED_AREAS_SCRIPT="$SCRIPT_DIR/changed-areas.sh"

event="${GITHUB_EVENT_NAME:-schedule}"
suite="all"
driver_filter=""

while [[ $# -gt 0 ]]; do
    case "$1" in
        --event)
            [[ $# -ge 2 ]] || { echo "Missing value for --event" >&2; exit 2; }
            event="$2"
            shift 2
            ;;
        --suite)
            [[ $# -ge 2 ]] || { echo "Missing value for --suite" >&2; exit 2; }
            suite="$2"
            shift 2
            ;;
        --driver)
            [[ $# -ge 2 ]] || { echo "Missing value for --driver" >&2; exit 2; }
            driver_filter="$2"
            shift 2
            ;;
        -h | --help)
            echo "Usage: $0 [--event schedule|workflow_dispatch|pull_request] [--suite all|testcontainers|compose|conformance] [--driver name|all]"
            exit 0
            ;;
        *)
            echo "Unknown option: $1" >&2
            exit 2
            ;;
    esac
done

case "$event" in
    schedule | workflow_dispatch | pull_request) ;;
    *)
        echo "Unsupported --event value: $event" >&2
        exit 2
        ;;
esac

case "$suite" in
    all | testcontainers | compose | conformance) ;;
    *)
        echo "Unsupported --suite value: $suite" >&2
        exit 2
        ;;
esac

# Maps each *E2eIT class to its driver directory under drivers/java/.
driver_for_it_class() {
    case "$1" in
        ArtemisE2eIT) echo "artemis" ;;
        BookKeeperE2eIT) echo "bookkeeper" ;;
        JmsArtemisE2eIT | JmsPulsarE2eIT | JmsKafkaOptionalE2eIT) echo "jms" ;;
        KafkaE2eIT) echo "kafka" ;;
        KopE2eIT) echo "kop" ;;
        Mqtt5E2eIT) echo "mqtt5" ;;
        NatsE2eIT) echo "nats" ;;
        NatsStreamingE2eIT) echo "nats-streaming" ;;
        NsqE2eIT) echo "nsq" ;;
        PravegaE2eIT) echo "pravega" ;;
        PulsarE2eIT | PulsarHeadersE2eIT) echo "pulsar" ;;
        RabbitMqE2eIT | RabbitMq41E2eIT) echo "rabbitmq" ;;
        RedisE2eIT) echo "redis" ;;
        RocketMqE2eIT) echo "rocketmq" ;;
        RocketMq5E2eIT) echo "rocketmq5" ;;
        *) return 1 ;;
    esac
}

# Canonical Testcontainers class order when a driver has multiple IT classes.
it_class_rank() {
    case "$1" in
        RabbitMqE2eIT) echo "01" ;;
        RabbitMq41E2eIT) echo "02" ;;
        JmsArtemisE2eIT) echo "01" ;;
        JmsPulsarE2eIT) echo "02" ;;
        JmsKafkaOptionalE2eIT) echo "03" ;;
        PulsarE2eIT) echo "01" ;;
        PulsarHeadersE2eIT) echo "02" ;;
        *) echo "50" ;;
    esac
}

known_drivers=()
while IFS= read -r drv_name; do
    [[ -n "$drv_name" ]] && known_drivers+=("$drv_name")
done < <(
    for pom in "$REPO_ROOT"/drivers/java/*/pom.xml; do
        [[ -f "$pom" ]] || continue
        basename "$(dirname "$pom")"
    done | LC_ALL=C sort
)

if [[ ${#known_drivers[@]} -eq 0 ]]; then
    echo "No Java driver modules found under $REPO_ROOT/drivers/java/" >&2
    exit 1
fi

is_known_driver() {
    local target="$1" d
    for d in "${known_drivers[@]}"; do
        if [[ "$d" == "$target" ]]; then
            return 0
        fi
    done
    return 1
}

known_native_plugins=()
while IFS= read -r plugin_id; do
    [[ -n "$plugin_id" ]] && known_native_plugins+=("$plugin_id")
done < <(
    for yaml in "$REPO_ROOT"/drivers/rust/*/plugin.yaml "$REPO_ROOT"/drivers/go/*/plugin.yaml; do
        [[ -f "$yaml" ]] || continue
        sed -n 's/^id:[[:space:]]*//p' "$yaml" | head -n 1
    done | LC_ALL=C sort -u
)

is_known_native_plugin() {
    local target="$1" p
    for p in "${known_native_plugins[@]-}"; do
        if [[ "$p" == "$target" ]]; then
            return 0
        fi
    done
    return 1
}

contains_item() {
    local csv="$1" item="$2"
    [[ -n "$csv" ]] && [[ ",$csv," == *",$item,"* ]]
}

append_unique() {
    local csv="$1" item="$2"
    if [[ -z "$item" ]]; then
        printf '%s' "$csv"
    elif contains_item "$csv" "$item"; then
        printf '%s' "$csv"
    else
        printf '%s' "${csv:+$csv,}$item"
    fi
}

# Discover every *E2eIT.java and harness *IT.java under e2e-tests.
e2e_test_dir="$REPO_ROOT/e2e-tests/src/test/java"
discovered_it_pairs=()
harness_tests=""

while IFS= read -r test_file; do
    cls=$(basename "$test_file" .java)
    if [[ "$cls" == "BaseE2eIT" ]]; then
        continue
    fi
    if [[ "$cls" == *E2eIT ]]; then
        drv=""
        if ! drv=$(driver_for_it_class "$cls"); then
            echo "Unmapped E2E test class: $cls.java (add it to driver_for_it_class in $0)" >&2
            exit 1
        fi
        if ! is_known_driver "$drv"; then
            echo "E2E test class $cls.java maps to unknown driver '$drv'" >&2
            exit 1
        fi
        rank=$(it_class_rank "$cls")
        discovered_it_pairs+=("$rank|$drv|$cls")
    else
        harness_tests=$(append_unique "$harness_tests" "$cls")
    fi
done < <(find "$e2e_test_dir" -name '*IT.java' | LC_ALL=C sort)

if [[ ${#discovered_it_pairs[@]} -eq 0 ]]; then
    echo "No *E2eIT.java files found under $e2e_test_dir" >&2
    exit 1
fi

sorted_it_pairs=()
while IFS= read -r line; do
    sorted_it_pairs+=("$line")
done < <(printf '%s\n' "${discovered_it_pairs[@]}" | LC_ALL=C sort)

tests_for_driver() {
    local target="$1" result="" pair drv cls
    for pair in "${sorted_it_pairs[@]}"; do
        drv=${pair#*|}
        cls=${drv#*|}
        drv=${drv%%|*}
        if [[ "$drv" == "$target" ]]; then
            result=$(append_unique "$result" "$cls")
        fi
    done
    printf '%s' "$result"
}

for d in "${known_drivers[@]}"; do
    if [[ -z "$(tests_for_driver "$d")" ]]; then
        echo "Driver '$d' has no mapped *E2eIT.java test class" >&2
        exit 1
    fi
done

# Parse Compose stacks, artifacts, and cases.
COMPOSE_DIR="$REPO_ROOT/e2e-tests/compose"
STACKS_FILE="$COMPOSE_DIR/stacks.txt"
CASES_FILE="$COMPOSE_DIR/cases.txt"
ARTIFACTS_FILE="$COMPOSE_DIR/artifacts.txt"

matrix_rows() {
    sed -e 's/#.*//' "$1" | awk -F'|' 'NF > 1 {
        out = ""
        for (i = 1; i <= NF; i++) {
            gsub(/^[ \t]+|[ \t]+$/, "", $i)
            out = out (i > 1 ? "|" : "") $i
        }
        print out
    }'
}

stack_rows=()
while IFS= read -r row; do
    stack_rows+=("$row")
done < <(matrix_rows "$STACKS_FILE")

case_rows=()
while IFS= read -r row; do
    case_rows+=("$row")
done < <(matrix_rows "$CASES_FILE")

artifact_names=()
while IFS= read -r row; do
    artifact_names+=("${row%%|*}")
done < <(matrix_rows "$ARTIFACTS_FILE")

has_artifact() {
    local target="$1" name
    for name in "${artifact_names[@]}"; do
        if [[ "$name" == "$target" ]]; then
            return 0
        fi
    done
    return 1
}

stack_exists() {
    local target="$1" row
    for row in "${stack_rows[@]}"; do
        if [[ "${row%%|*}" == "$target" ]]; then
            return 0
        fi
    done
    return 1
}

stack_is_runnable() {
    local target="$1" row rest prereq provider jar
    for row in "${stack_rows[@]}"; do
        if [[ "${row%%|*}" != "$target" ]]; then
            continue
        fi
        # fields: stack|files|arch|prereq|description
        rest=${row#*|}
        rest=${rest#*|}
        rest=${rest#*|}
        prereq=${rest%%|*}
        case "$prereq" in
            -) return 0 ;;
            kop-nar)
                has_artifact "kop-nar" && return 0
                echo "Stack '$target' needs a kop-nar entry in $ARTIFACTS_FILE" >&2
                exit 1
                ;;
            jms:*)
                provider=${prereq#jms:}
                if has_artifact "jms-$provider"; then
                    return 0
                fi
                if [[ "$provider" == "kafka" ]]; then
                    if [[ -n "${OMB_E2E_KAFKA_JMS_JAR:-}" && -f "${OMB_E2E_KAFKA_JMS_JAR}" ]]; then
                        return 0
                    fi
                    for jar in "$COMPOSE_DIR"/jms-providers/kafka/*.jar; do
                        if [[ -f "$jar" ]]; then
                            return 0
                        fi
                    done
                    return 1
                fi
                echo "Unknown JMS prerequisite '$prereq' for stack '$target'" >&2
                exit 1
                ;;
            *)
                echo "Unknown prerequisite '$prereq' for stack '$target'" >&2
                exit 1
                ;;
        esac
    done
    return 1
}

# Validate all cases reference known stacks and drivers, and every driver has a Compose case.
compose_plugins_seen=""
for row in "${case_rows[@]}"; do
    rest=${row#*|}
    plugin=${rest%%|*}
    rest=${rest#*|}
    stack=${rest%%|*}
    if ! stack_exists "$stack"; then
        echo "Compose case '${row%%|*}' references unknown stack '$stack'" >&2
        exit 1
    fi
    if ! is_known_driver "$plugin" && ! is_known_native_plugin "$plugin"; then
        echo "Compose case '${row%%|*}' references unknown driver plugin '$plugin'" >&2
        exit 1
    fi
    compose_plugins_seen=$(append_unique "$compose_plugins_seen" "$plugin")
done

for d in "${known_drivers[@]}"; do
    if ! contains_item "$compose_plugins_seen" "$d"; then
        echo "Driver '$d' has no Compose case in $CASES_FILE" >&2
        exit 1
    fi
done

# Preserve the stack filter and prerequisite in every shard. Only the job and
# report names differ, so each runner gets its own broker and report.
compose_items=()
add_compose_job() {
    local name=$1 stack=$2 cases=$3 pinned=$4
    compose_items+=("{\"name\":\"$name\",\"stack\":\"$stack\",\"cases\":\"$cases\",\"pinned\":$pinned}")
}

split_contract=false
add_compose_stack() {
    local target="$1" pinned=false row id stack kind contract="" name="$1" part=1
    local -a cases=()
    [[ "$2" == - ]] || pinned=true
    for row in "${case_rows[@]}"; do
        IFS='|' read -r id _ stack kind _ <<< "$row"
        [[ "$stack" == "$target" ]] || continue
        if [[ "$event" == pull_request && "$split_contract" == false && "$kind" == contract && -z "$contract" ]]; then
            contract=$id
        else
            cases+=("$id")
        fi
    done
    if [[ -n "$contract" && ${#cases[@]} -gt 0 ]]; then
        add_compose_job "contract-$target" "$target" "$contract" "$pinned"
        split_contract=true
    elif [[ -n "$contract" ]]; then
        cases+=("$contract")
    fi

    # A case takes about 80 seconds. Keep at most two on a PR runner, while
    # nightly and manual runs still exercise the entire stack in sequence.
    local IFS=,
    while [[ "$event" == pull_request && ${#cases[@]} -gt 2 ]]; do
        add_compose_job "$name" "$target" "${cases[0]},${cases[1]}" "$pinned"
        cases=("${cases[@]:2}")
        part=$((part + 1))
        name="$target-$part"
    done
    if [[ ${#cases[@]} -gt 0 ]]; then
        add_compose_job "$name" "$target" "${cases[*]}" "$pinned"
    fi
}

stacks_for_plugin() {
    local target="$1" result="" row rest plugin stack
    for row in "${case_rows[@]}"; do
        rest=${row#*|}
        plugin=${rest%%|*}
        rest=${rest#*|}
        stack=${rest%%|*}
        if [[ "$plugin" == "$target" ]] && stack_is_runnable "$stack"; then
            result=$(append_unique "$result" "$stack")
        fi
    done
    printf '%s' "$result"
}

plugins_for_driver_yaml() {
    local file="$1" result="" row rest plugin drv_cfg
    for row in "${case_rows[@]}"; do
        rest=${row#*|}
        plugin=${rest%%|*}
        rest=${rest#*|}
        rest=${rest#*|}
        rest=${rest#*|}
        drv_cfg=${rest%%|*}
        if [[ "$drv_cfg" == "$file" ]]; then
            result=$(append_unique "$result" "$plugin")
        fi
    done
    printf '%s' "$result"
}

stacks_for_stack_yaml() {
    local file="$1" result="" row stack files f
    for row in "${stack_rows[@]}"; do
        stack=${row%%|*}
        files=${row#*|}
        files=${files%%|*}
        for f in $files; do
            if [[ "$f" == "$file" ]] && stack_is_runnable "$stack"; then
                result=$(append_unique "$result" "$stack")
            fi
        done
    done
    printf '%s' "$result"
}

# Selection accumulators.
select_all_tc=false
select_harness_tc=false
selected_tc_drivers=""
select_all_compose=false
selected_compose_stacks=""
select_all_conformance=false
selected_conformance_drivers=""

add_driver_selection() {
    local d="$1" stacks stack
    if is_known_driver "$d"; then
        selected_tc_drivers=$(append_unique "$selected_tc_drivers" "$d")
    elif is_known_native_plugin "$d"; then
        selected_conformance_drivers=$(append_unique "$selected_conformance_drivers" "$d")
    else
        echo "Unknown driver '$d'" >&2
        exit 1
    fi
    stacks=$(stacks_for_plugin "$d")
    if [[ -n "$stacks" ]]; then
        IFS=',' read -r -a stack_arr <<< "$stacks"
        for stack in "${stack_arr[@]}"; do
            selected_compose_stacks=$(append_unique "$selected_compose_stacks" "$stack")
        done
    fi
}

select_native_plugins_in() {
    local base="$1" yaml id
    for yaml in "$REPO_ROOT"/"$base"/*/plugin.yaml; do
        [[ -f "$yaml" ]] || continue
        id=$(sed -n 's/^id:[[:space:]]*//p' "$yaml" | head -n 1)
        [[ -n "$id" ]] && add_driver_selection "$id"
    done
}

if [[ "$event" == "schedule" || "$event" == "workflow_dispatch" ]]; then
    if [[ -z "$driver_filter" || "$driver_filter" == "all" ]]; then
        select_all_tc=true
        select_all_compose=true
        select_all_conformance=true
    else
        IFS=',' read -r -a requested_drivers <<< "$driver_filter"
        for d in "${requested_drivers[@]}"; do
            [[ -n "$d" ]] || { echo "Empty entry in --driver '$driver_filter'" >&2; exit 2; }
            add_driver_selection "$d"
        done
    fi
else
    # pull_request: read changed paths on stdin.
    non_e2e_paths=()
    while IFS= read -r path; do
        [[ -n "$path" ]] || continue
        case "$path" in
            *.md)
                ;;
            .github/workflows/e2e.yml | .github/scripts/e2e-matrix.sh | .github/scripts/test-e2e-matrix.sh \
                | docker/select-drivers.sh | docker/drivers.txt)
                select_all_tc=true
                select_all_compose=true
                select_all_conformance=true
                ;;
            drivers/java/*/src/test/java/*.java)
                # Maven still verifies the driver and its dependents. Fall back for
                # deleted modules or a nested path outside the module's test tree.
                module=${path#drivers/java/}
                module=${module%%/*}
                if [[ ! -f "$REPO_ROOT/drivers/java/$module/pom.xml" || "$path" != "drivers/java/$module/src/test/java/"* ]]; then
                    non_e2e_paths+=("$path")
                fi
                ;;
            drivers/rust/*/* | drivers/go/*/*)
                lang=${path#drivers/}
                lang=${lang%%/*}
                module=${path#drivers/"$lang"/}
                module=${module%%/*}
                yaml="$REPO_ROOT/drivers/$lang/$module/plugin.yaml"
                if [[ -f "$yaml" ]]; then
                    plugin_id=$(sed -n 's/^id:[[:space:]]*//p' "$yaml" | head -n 1)
                    if [[ -n "$plugin_id" ]]; then
                        add_driver_selection "$plugin_id"
                    fi
                else
                    select_all_compose=true
                    select_all_conformance=true
                fi
                non_e2e_paths+=("$path")
                ;;
            sdk/rust/*)
                select_native_plugins_in "drivers/rust"
                non_e2e_paths+=("$path")
                ;;
            sdk/go/*)
                select_native_plugins_in "drivers/go"
                non_e2e_paths+=("$path")
                ;;
            e2e-tests/src/test/java/io/github/mihkels/omb/e2e/BaseE2eIT.java)
                select_all_tc=true
                ;;
            e2e-tests/src/test/java/io/github/mihkels/omb/e2e/*E2eIT.java)
                cls=$(basename "$path" .java)
                if drv=$(driver_for_it_class "$cls" 2>/dev/null); then
                    selected_tc_drivers=$(append_unique "$selected_tc_drivers" "$drv")
                else
                    select_all_tc=true
                fi
                ;;
            e2e-tests/src/test/java/io/github/mihkels/omb/e2e/*IT.java)
                select_harness_tc=true
                ;;
            e2e-tests/src/* | e2e-tests/pom.xml)
                select_all_tc=true
                ;;
            e2e-tests/compose/artifacts.txt)
                select_all_tc=true
                select_all_compose=true
                ;;
            e2e-tests/compose/drivers/*.yaml)
                cfg=$(basename "$path")
                matched_plugins=$(plugins_for_driver_yaml "$cfg")
                if [[ -n "$matched_plugins" ]]; then
                    IFS=',' read -r -a matched_arr <<< "$matched_plugins"
                    for p in "${matched_arr[@]}"; do
                        add_driver_selection "$p"
                    done
                else
                    select_all_tc=true
                    select_all_compose=true
                fi
                ;;
            e2e-tests/compose/stacks/*.yaml)
                sfile=$(basename "$path")
                matched_stacks=$(stacks_for_stack_yaml "$sfile")
                if [[ -n "$matched_stacks" ]]; then
                    IFS=',' read -r -a matched_arr <<< "$matched_stacks"
                    for s in "${matched_arr[@]}"; do
                        selected_compose_stacks=$(append_unique "$selected_compose_stacks" "$s")
                    done
                else
                    select_all_compose=true
                fi
                ;;
            e2e-tests/compose/*)
                select_all_compose=true
                ;;
            e2e-tests/*)
                select_all_tc=true
                select_all_compose=true
                ;;
            *)
                non_e2e_paths+=("$path")
                ;;
        esac
    done

    if [[ ${#non_e2e_paths[@]} -gt 0 ]]; then
        ca_drivers=""
        ca_distribution=false
        ca_output=$(printf '%s\n' "${non_e2e_paths[@]}" | "$CHANGED_AREAS_SCRIPT")
        while IFS= read -r ca_line; do
            case "$ca_line" in
                drivers=*) ca_drivers=${ca_line#drivers=} ;;
                distribution=*) ca_distribution=${ca_line#distribution=} ;;
            esac
        done <<< "$ca_output"

        if [[ "$ca_distribution" == "true" || "$ca_drivers" == "all" ]]; then
            select_all_tc=true
            select_all_compose=true
            select_all_conformance=true
        elif [[ -n "$ca_drivers" ]]; then
            IFS=',' read -r -a ca_driver_arr <<< "$ca_drivers"
            for d in "${ca_driver_arr[@]}"; do
                add_driver_selection "$d"
            done
        fi
    fi
fi

# During a full PR run, share Maven and artifact downloads between shorter
# contracts. This offsets the six additional Compose jobs. Keep the longest
# suites (JMS, KoP and Pulsar) and any new drivers on their own runners.
tc_items=()
if [[ "$suite" == "all" || "$suite" == "testcontainers" ]]; then
    paired=""
    for d in "${known_drivers[@]}"; do
        if [[ "$select_all_tc" != true ]] && ! contains_item "$selected_tc_drivers" "$d"; then
            continue
        fi
        contains_item "$paired" "$d" && continue
        partner=""
        if [[ "$event" == pull_request && "$select_all_tc" == true && "$select_all_compose" == true ]]; then
            case "$d" in
                artemis) partner=kafka ;;
                bookkeeper) partner=rabbitmq ;;
                mqtt5) partner=redis ;;
                nats) partner=nats-streaming ;;
                nsq) partner=rocketmq5 ;;
                pravega) partner=rocketmq ;;
            esac
        fi
        name=$d
        tests=$(tests_for_driver "$d")
        if [[ -n "$partner" ]] && is_known_driver "$partner"; then
            paired=$(append_unique "$paired" "$partner")
            name="$d-$partner"
            tests="$tests,$(tests_for_driver "$partner")"
        fi
        tc_items+=("{\"name\":\"$name\",\"tests\":\"$tests\"}")
    done
    if [[ -n "$harness_tests" && ( "$select_all_tc" == true || "$select_harness_tc" == true ) ]]; then
        tc_items+=("{\"name\":\"harness\",\"tests\":\"$harness_tests\"}")
    fi
fi

# Build final Compose matrix items (in stacks.txt order).
if [[ "$suite" == "all" || "$suite" == "compose" ]]; then
    for row in "${stack_rows[@]}"; do
        IFS='|' read -r stack _ _ prereq _ <<< "$row"
        stack_is_runnable "$stack" || continue
        if [[ "$select_all_compose" == "true" ]] || contains_item "$selected_compose_stacks" "$stack"; then
            add_compose_stack "$stack" "$prereq"
        fi
    done
fi

# Build final broker-conformance matrix items for native driver bundles.
conformance_items=()
if [[ "$suite" == "all" || "$suite" == "conformance" ]]; then
    for p in "${known_native_plugins[@]-}"; do
        [[ -n "$p" ]] || continue
        if [[ "$select_all_conformance" == "true" ]] || contains_item "$selected_conformance_drivers" "$p"; then
            conformance_items+=("{\"name\":\"$p\",\"driver\":\"$p\"}")
        fi
    done
fi

if [[ ${#tc_items[@]} -gt 0 ]]; then
    run_tc=true
else
    run_tc=false
fi

if [[ ${#compose_items[@]} -gt 0 ]]; then
    run_compose=true
else
    run_compose=false
fi

if [[ ${#conformance_items[@]} -gt 0 ]]; then
    run_conformance=true
else
    run_conformance=false
fi

printf 'run_testcontainers=%s\n' "$run_tc"
printf 'testcontainers_matrix={"include":[%s]}\n' "$(IFS=,; echo "${tc_items[*]-}")"
printf 'run_compose=%s\n' "$run_compose"
printf 'compose_matrix={"include":[%s]}\n' "$(IFS=,; echo "${compose_items[*]-}")"
printf 'run_conformance=%s\n' "$run_conformance"
printf 'conformance_matrix={"include":[%s]}\n' "$(IFS=,; echo "${conformance_items[*]-}")"
