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


# Builds the distribution tarball in package/target from the independent Maven roots.
#
#   package/build-dist.sh [drivers]           without tests and checks
#   package/build-dist.sh --verify [drivers]  with all tests and checks
#   package/build-dist.sh --sdk-only          stops after the Java SDK, which framework/ and
#                                             drivers/java need before they build alone
#
# [drivers] is "all" (default) or a comma-separated list of names from docker/drivers.txt. Every root
# is installed into the local Maven repository, because the next root resolves it from there. Pass
# Maven options through MAVEN_ARGS.
set -euo pipefail

cd "$(dirname "$0")/.."

# Error Prone stays on: a later build with checks would not recompile the classes this one leaves behind
skip="-Dmaven.test.skip=true -Dlicense.skip -Dspotless.check.skip -Dcheckstyle.skip -Dspotbugs.skip
    -Djacoco.skip"
sdk_only=false
case "${1:-}" in
    --verify) skip=""; shift ;;
    --sdk-only) sdk_only=true; shift ;;
esac
driver_args=$(docker/select-drivers.sh maven-args "${1:-all}")

# $skip and $driver_args hold several arguments each
# shellcheck disable=SC2086
build() {
    mvn -f "$1" "${@:2}" $skip install
}

build pom.xml
build sdk/java/pom.xml
if [[ "$sdk_only" == true ]]; then
    exit 0
fi
build framework/pom.xml
# The tarball takes every bundle it finds, so drop those of an earlier build with other drivers. Keep
# ext/, where users put their JMS provider jars
for bundle in drivers/java/*/target/omb-plugin; do
    if [[ -d "$bundle" ]]; then
        find "$bundle" -mindepth 1 -maxdepth 1 ! -name ext -exec rm -rf {} +
    fi
done
# shellcheck disable=SC2086
if [[ "$driver_args" != "--none" ]]; then
    build drivers/java/pom.xml $driver_args
fi
# Leave exactly one tarball, also after a version change
rm -f package/target/openmessaging-benchmark-*-bin.tar.gz
build package/pom.xml

# bin.xml lists the bundles by name and Maven leaves out a missing one without an error
# A native-only selection builds no Java bundle, where find would fail on the unmatched glob
bundles=0
for plugin in drivers/java/*/target/omb-plugin/plugin.yaml sdk/java/loopback/target/omb-plugin/plugin.yaml; do
    if [[ -f "$plugin" ]]; then
        bundles=$((bundles + 1))
    fi
done
# Listed once into a variable: piping tar into an early-exiting grep -q kills tar with SIGPIPE, which
# pipefail turns into a false failure
listing=$(tar -tvzf package/target/openmessaging-benchmark-*-bin.tar.gz)
packaged=$(grep -c '/drivers/driver-[^/]*/plugin\.yaml$' <<< "$listing" || true)
if [[ "$packaged" -ne "$bundles" ]]; then
    echo "Built $bundles driver bundles but packaged $packaged; add the missing one to package/src/assemble/bin.xml" >&2
    exit 1
fi
if ! grep -q '/drivers/driver-loopback/plugin\.yaml$' <<< "$listing"; then
    echo "Distribution tarball is missing drivers/driver-loopback/plugin.yaml" >&2
    exit 1
fi
if ! grep -Eq '^-..x.*/drivers/driver-loopback/bin/run\.sh$' <<< "$listing"; then
    echo "Distribution tarball is missing executable drivers/driver-loopback/bin/run.sh" >&2
    exit 1
fi
