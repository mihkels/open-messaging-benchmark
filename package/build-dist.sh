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

skip="-Dmaven.test.skip=true -Derrorprone.skip -Dlicense.skip -Dspotless.check.skip
    -Dcheckstyle.skip -Dspotbugs.skip -Djacoco.skip"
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
# The tarball takes every bundle it finds, so drop those of an earlier build with other drivers
rm -rf drivers/java/*/target/omb-plugin
# shellcheck disable=SC2086
build drivers/java/pom.xml $driver_args
build package/pom.xml

# bin.xml lists the bundles by name and Maven leaves out a missing one without an error
version=$(sed -n 's|.*<revision>\(.*\)</revision>.*|\1|p' pom.xml)
bundles=$(find drivers/java/*/target/omb-plugin -name plugin.yaml | wc -l)
packaged=$(tar -tzf "package/target/openmessaging-benchmark-$version-bin.tar.gz" \
    | grep -c '/drivers/driver-[^/]*/plugin\.yaml$' || true)
if [[ "$packaged" -ne "$bundles" ]]; then
    echo "Built $bundles driver bundles but packaged $packaged; add the missing one to package/src/assemble/bin.xml" >&2
    exit 1
fi
