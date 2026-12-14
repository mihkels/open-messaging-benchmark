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

# Launches a self-contained Java driver plugin bundle (descriptorVersion: 2).
# Leading JVM flags from plugin.yaml's command are placed before OMB_DRIVER_JVM_OPTS
# so operator overrides always take precedence.
set -euo pipefail

java_home="${OMB_JAVA_HOME:-${JAVA_HOME:-}}"
if [ -n "$java_home" ]; then
    java_bin="${java_home%/}/bin/java"
else
    java_bin="java"
fi

extra_jvm_opts=()
while [ "$#" -gt 0 ]; do
    case "$1" in
        --port-file|--token-file|--tag)
            break
            ;;
        --)
            shift
            break
            ;;
        --add-opens|--add-exports|--add-reads|--add-modules|--patch-module|--limit-modules)
            extra_jvm_opts+=("$1")
            shift
            if [ "$#" -gt 0 ]; then
                extra_jvm_opts+=("$1")
                shift
            fi
            ;;
        -D*|-X*|--add-*=*|--enable-*=*|-ea|-da|-esa|-dsa|-server|-client)
            extra_jvm_opts+=("$1")
            shift
            ;;
        *)
            break
            ;;
    esac
done

parse_jvm_opts() {
    local input=$1
    local len=${#input}
    local i=0
    local quote=""
    local current=""
    local started=0
    local c next

    jvm_opts=()
    while [ "$i" -lt "$len" ]; do
        c=${input:$i:1}
        if [ "$c" = "\\" ] && [ "$quote" != "'" ] && [ $((i + 1)) -lt "$len" ]; then
            next=${input:$((i + 1)):1}
            if [ "$quote" = '"' ]; then
                if [ "$next" = '"' ] || [ "$next" = "\\" ]; then
                    current+=$next
                    started=1
                    i=$((i + 2))
                    continue
                fi
            else
                case "$next" in
                    " "|$'\t'|$'\n'|$'\r'|'"'|"'")
                        current+=$next
                        started=1
                        i=$((i + 2))
                        continue
                        ;;
                esac
            fi
        fi

        if [ -n "$quote" ]; then
            if [ "$c" = "$quote" ]; then
                quote=""
            else
                current+=$c
            fi
        elif [ "$c" = '"' ] || [ "$c" = "'" ]; then
            quote=$c
            started=1
        elif [[ "$c" =~ [[:space:]] ]]; then
            if [ "$started" -eq 1 ]; then
                jvm_opts+=("$current")
                current=""
                started=0
            fi
        else
            current+=$c
            started=1
        fi
        i=$((i + 1))
    done

    if [ -n "$quote" ]; then
        echo "Unterminated quote in OMB_DRIVER_JVM_OPTS" >&2
        exit 2
    fi
    if [ "$started" -eq 1 ]; then
        jvm_opts+=("$current")
    fi
}

default_jvm_opts=(
    "-XX:+UseG1GC"
    "--enable-native-access=ALL-UNNAMED"
    "--add-opens=java.base/java.nio=ALL-UNNAMED"
    "--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED"
    "--add-opens=java.base/java.util.zip=ALL-UNNAMED"
    "-Dio.netty.tryReflectionSetAccessible=true"
    "-Dorg.apache.pulsar.shade.io.netty.tryReflectionSetAccessible=true"
    "-Dio.netty.leakDetection.level=disabled"
)

jvm_opts=()
if [ -n "${OMB_DRIVER_JVM_OPTS:-}" ]; then
    parse_jvm_opts "$OMB_DRIVER_JVM_OPTS"
fi
if [ "${#jvm_opts[@]}" -eq 0 ]; then
    jvm_opts=("${default_jvm_opts[@]}")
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

exec "$java_bin" \
    ${extra_jvm_opts[@]+"${extra_jvm_opts[@]}"} \
    ${jvm_opts[@]+"${jvm_opts[@]}"} \
    ${log_opts[@]+"${log_opts[@]}"} \
    -cp "$classpath" \
    io.github.mihkels.omb.worker.DriverProcessMain ${@+"$@"}
