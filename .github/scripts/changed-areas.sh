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

# Decides what a pull request has to build. Reads the changed paths on stdin and prints GitHub
# Actions outputs:
#
#   roots=[{"name":"sdk","dir":"sdk/java"},...]  Maven roots to build, as a job matrix
#   drivers=all | kafka,kop | <empty>            modules of drivers/java to build
#   distribution=true | false                    package all drivers and compile the e2e tests
#   performance=true | false                     run the framework performance smoke test
#
# A path no rule knows builds everything, so a new directory is never skipped by accident. Keep the
# table in docs/development/building-the-project.md in sync. Tested by test-changed-areas.sh.
set -euo pipefail

cd "$(dirname "$0")/../.."

sdk=false framework=false distribution=false performance=false drivers=""

build_everything() {
    sdk=true framework=true distribution=true performance=true drivers=all
}

# Adds a driver and every driver whose pom.xml depends on it
add_driver() {
    local pom
    if [[ "$drivers" == all || ",$drivers," == *",$1,"* ]]; then
        return
    fi
    drivers="${drivers:+$drivers,}$1"
    for pom in drivers/java/*/pom.xml; do
        if grep -q "<artifactId>driver-$1</artifactId>" "$pom"; then
            add_driver "$(basename "$(dirname "$pom")")"
        fi
    done
}

while IFS= read -r path; do
    case "$path" in
        # Tests of the SDK and the framework read the protocol documents and schemas
        docs/reference/*) sdk=true framework=true ;;
        # YamlValidationTest reads the Quickstart driver configurations
        examples/quickstart/drivers/*) framework=true ;;
        # Checked by the root pom.xml, linted or built by another workflow
        *.md | docs/* | mkdocs.yml | overrides/* | examples/* | LICENSE) ;;
        deployment/* | docker/* | docker-bake.hcl | .dockerignore) ;;
        # The conformance ClauseTraceabilityTest scans the Rust and Go SDK tests for clause IDs
        sdk/rust/tests/*.rs | sdk/go/*_test.go) framework=true ;;
        # YamlValidationTest reads sample driver configurations under drivers/{rust,go}/*/configuration/*.yaml
        drivers/rust/*/configuration/*.yaml | drivers/go/*/configuration/*.yaml) framework=true ;;
        drivers/rust/* | drivers/go/* | sdk/rust/* | sdk/go/*) ;;
        .github/workflows/pr-build-and-test.yml | .github/scripts/*changed-areas.sh) build_everything ;;
        .github/*) ;;

        # Only test sources in the default reactors. Keep shared protocol fixtures,
        # opt-in modules and unknown paths on their normal build paths.
        sdk/java/sdk-java/src/test/java/*.java | sdk/java/worker-protocol/src/test/java/*.java \
            | sdk/java/metrics-otlp/src/test/java/*.java | sdk/java/architecture-rules/src/test/java/*.java)
            sdk=true ;;
        framework/benchmark-framework/src/test/java/*.java | framework/tool/src/test/java/*.java)
            framework=true ;;
        sdk/java/*) build_everything ;;
        framework/* | bin/*) framework=true distribution=true performance=true ;;
        # YamlValidationTest reads these
        workloads/* | payload/*) framework=true ;;
        drivers/java/pom.xml) distribution=true drivers=all ;;
        drivers/java/*/*)
            driver=${path#drivers/java/}
            driver=${driver%%/*}
            if [[ -f "drivers/java/$driver/pom.xml" ]]; then
                add_driver "$driver"
            else
                distribution=true drivers=all
            fi
            # YamlValidationTest reads the sample configurations too, and finds driver modules by
            # their pom.xml, so it must also run when a module is added or removed
            if [[ "$path" =~ ^drivers/java/[^/]+/((configuration/)?[^/]+\.yaml|pom\.xml)$ ]]; then
                framework=true
            fi
            ;;
        *) build_everything ;;
    esac
done

roots=()
if [[ "$sdk" == true ]]; then roots+=('{"name":"sdk","dir":"sdk/java"}'); fi
if [[ "$framework" == true ]]; then roots+=('{"name":"framework","dir":"framework"}'); fi
if [[ -n "$drivers" ]]; then roots+=('{"name":"drivers","dir":"drivers/java"}'); fi

printf 'roots=[%s]\n' "$(IFS=,; echo "${roots[*]-}")"
printf 'drivers=%s\n' "$drivers"
printf 'distribution=%s\n' "$distribution"
printf 'performance=%s\n' "$performance"
