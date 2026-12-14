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

set -euo pipefail

java_home="${OMB_JAVA_HOME:-${JAVA_HOME:-}}"
if [ -n "$java_home" ]; then
    java_bin="${java_home%/}/bin/java"
else
    java_bin="java"
fi

log_opts=()
if [ -n "${OMB_LOG_DIR:-}" ]; then
    log_opts+=("-Domb.log.name=${OMB_LOG_DIR%/}/benchmark-driver")
else
    log_opts+=("-Domb.log.name=benchmark-driver")
fi
if [ -n "${OMB_LOG_FORMAT:-}" ]; then
    log_opts+=("-Domb.log.format=${OMB_LOG_FORMAT}")
fi

# Java expands a classpath wildcard in directory order, which differs between hosts. Sort the jars, so
# that the same one wins wherever two of them contain the same class.
build_classpath() {
    local LC_ALL=C jar
    classpath=.
    for jar in lib/*.jar ext/*.jar; do
        if [ -f "$jar" ]; then
            classpath+=":$jar"
        fi
    done
}
build_classpath

# shellcheck disable=SC2086
exec "$java_bin" \
    ${OMB_DRIVER_JVM_OPTS:--XX:+UseG1GC --enable-native-access=ALL-UNNAMED} \
    ${log_opts[@]+"${log_opts[@]}"} \
    -cp "$classpath" \
    io.github.mihkels.omb.worker.DriverProcessMain ${@+"$@"}
