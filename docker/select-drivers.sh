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

# Driver selection for docker/Dockerfile and package/build-dist.sh.
#
#   select-drivers.sh maven-args <drivers>      prints the arguments that limit drivers/java to <drivers>
#                                               (or "--none" when only native drivers are selected)
#   select-drivers.sh native-drivers <drivers>  prints selected native driver IDs (one per line)
#   select-drivers.sh prune <drivers> <dir>     removes the plugins and configurations of every other
#                                               driver from the unpacked distribution in <dir>
#
# <drivers> is "all" or a comma-separated list of names from docker/drivers.txt.
set -euo pipefail

script_dir=$(cd "$(dirname "$0")" && pwd)
known=$(grep -v -E '^[[:space:]]*(#|$)' "$script_dir/drivers.txt")

is_native_driver() {
    case "$1" in
        kafka-rs | nats-go) return 0 ;;
        *) return 1 ;;
    esac
}

selected() {
    local list=$1 name
    if [[ "$list" == "all" ]]; then
        printf '%s\n' "$known"
        return
    fi
    IFS=',' read -r -a names <<< "$list"
    if [[ ${#names[@]} -eq 0 ]]; then
        echo "DRIVERS is empty; use \"all\" or a comma-separated list" >&2
        exit 1
    fi
    for name in "${names[@]}"; do
        if ! grep -qx -- "$name" <<< "$known"; then
            echo "Unknown driver '$name'. Known drivers: all, $(paste -s -d, - <<< "$known")" >&2
            exit 1
        fi
        printf '%s\n' "$name"
    done
}

case "${1:-}" in
    maven-args)
        [[ $# -eq 2 ]] || { echo "usage: $0 maven-args <drivers>" >&2; exit 2; }
        if [[ "$2" == "all" ]]; then
            exit 0
        fi
        # A plain assignment fails the script on an unknown driver; < <(selected) would not
        selection=$(selected "$2")
        java_modules=()
        while IFS= read -r name; do
            [[ -n "$name" ]] || continue
            if ! is_native_driver "$name"; then
                java_modules+=("$name")
            fi
        done <<< "$selection"
        if [[ ${#java_modules[@]} -eq 0 ]]; then
            printf -- '--none\n'
            exit 0
        fi
        modules=$(printf '%s\n' "${java_modules[@]}" | paste -s -d, -)
        printf -- '-pl %s -am\n' "$modules"
        ;;
    native-drivers)
        [[ $# -eq 2 ]] || { echo "usage: $0 native-drivers <drivers>" >&2; exit 2; }
        selection=$(selected "$2")
        while IFS= read -r name; do
            [[ -n "$name" ]] || continue
            if is_native_driver "$name"; then
                printf '%s\n' "$name"
            fi
        done <<< "$selection"
        ;;
    prune)
        [[ $# -eq 3 ]] || { echo "usage: $0 prune <drivers> <dir>" >&2; exit 2; }
        keep=$(selected "$2")
        while read -r name; do
            if ! grep -qx -- "$name" <<< "$keep"; then
                case "$name" in
                    kafka-rs)
                        rm -rf -- "$3/drivers/driver-kafka-rs" "$3/drivers/rust/kafka"
                        ;;
                    nats-go)
                        rm -rf -- "$3/drivers/driver-nats-go" "$3/drivers/go/nats"
                        ;;
                    *)
                        rm -rf -- "$3/drivers/driver-$name" "$3/drivers/java/$name"
                        ;;
                esac
            fi
        done <<< "$known"
        ;;
    *)
        echo "usage: $0 maven-args <drivers> | native-drivers <drivers> | prune <drivers> <dir>" >&2
        exit 2
        ;;
esac
