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
#   package/build-dist.sh [--verify] [drivers]
#
# [drivers] is "all" (default) or a comma-separated list of names from docker/drivers.txt. Tests and
# checks are skipped unless --verify is given. Every root is installed into the local Maven repository,
# because the next root resolves it from there. Pass Maven options through MAVEN_ARGS.
set -euo pipefail

cd "$(dirname "$0")/.."

checks="-Dmaven.test.skip=true -Derrorprone.skip -Dlicense.skip -Dspotless.check.skip
    -Dcheckstyle.skip -Dspotbugs.skip -Djacoco.skip"
if [[ "${1:-}" == "--verify" ]]; then
    checks=""
    shift
fi
driver_args=$(docker/select-drivers.sh maven-args "${1:-all}")

# The tarball takes every bundle it finds, so drop those of an earlier build with other drivers
rm -rf drivers/java/*/target/omb-plugin

# $checks and $driver_args hold several arguments each
# shellcheck disable=SC2086
{
    mvn $checks install
    mvn -f sdk/java/pom.xml $checks install
    mvn -f framework/pom.xml $checks install
    mvn -f drivers/java/pom.xml $driver_args $checks install
    mvn -f package/pom.xml $checks install
}
