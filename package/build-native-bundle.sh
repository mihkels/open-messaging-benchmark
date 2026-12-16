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

# Builds descriptorVersion: 2 plugin bundles and optional per-OS/architecture release tarballs for
# native (Rust and Go) broker drivers using native toolchains.
#
# Usage:
#   package/build-native-bundle.sh [options]
#
# Options:
#   --driver <kafka-rs|nats-go|all>  Native driver(s) to build (default: all)
#   --os <linux|darwin>              Target OS name (default: detected from uname -s)
#   --arch <amd64|arm64>             Target architecture (default: detected from uname -m)
#   --rust-target <triple>           Optional Cargo --target triple for kafka-rs
#   --version <version>              Version for release tarballs (default: version.txt)
#   --out-dir <dir>                  Directory where driver-<id>/ bundles are written
#                                    (default: package/target/native-bundles/<os>-<arch>)
#   --tarball                        Also write release tarballs into <out-dir>
#   --tarball-dir <dir>              Also write release tarballs into <dir>
#   -h, --help                       Show this help
set -euo pipefail

cd "$(dirname "$0")/.."

detect_os() {
    case "$(uname -s)" in
        Linux) echo "linux" ;;
        Darwin) echo "darwin" ;;
        *) echo "Unsupported host OS: $(uname -s)" >&2; exit 1 ;;
    esac
}

detect_arch() {
    case "$(uname -m)" in
        x86_64 | amd64) echo "amd64" ;;
        arm64 | aarch64) echo "arm64" ;;
        *) echo "Unsupported host architecture: $(uname -m)" >&2; exit 1 ;;
    esac
}

driver="all"
target_os=$(detect_os)
target_arch=$(detect_arch)
rust_target=""
version=$(tr -d '[:space:]' < version.txt)
out_dir=""
tarball_dir=""
write_tarball=false

while [[ $# -gt 0 ]]; do
    case "$1" in
        --driver)
            [[ $# -ge 2 ]] || { echo "Missing value for --driver" >&2; exit 2; }
            driver="$2"
            shift 2
            ;;
        --os)
            [[ $# -ge 2 ]] || { echo "Missing value for --os" >&2; exit 2; }
            target_os="$2"
            shift 2
            ;;
        --arch)
            [[ $# -ge 2 ]] || { echo "Missing value for --arch" >&2; exit 2; }
            target_arch="$2"
            shift 2
            ;;
        --rust-target)
            [[ $# -ge 2 ]] || { echo "Missing value for --rust-target" >&2; exit 2; }
            rust_target="$2"
            shift 2
            ;;
        --version)
            [[ $# -ge 2 ]] || { echo "Missing value for --version" >&2; exit 2; }
            version="$2"
            shift 2
            ;;
        --out-dir)
            [[ $# -ge 2 ]] || { echo "Missing value for --out-dir" >&2; exit 2; }
            out_dir="$2"
            shift 2
            ;;
        --tarball)
            write_tarball=true
            shift
            ;;
        --tarball-dir)
            [[ $# -ge 2 ]] || { echo "Missing value for --tarball-dir" >&2; exit 2; }
            tarball_dir="$2"
            write_tarball=true
            shift 2
            ;;
        -h | --help)
            sed -n '16,32p' "$0" | sed 's/^# \{0,1\}//'
            exit 0
            ;;
        *)
            echo "Unknown option: $1" >&2
            exit 2
            ;;
    esac
done

case "$target_os" in
    linux | darwin) ;;
    *) echo "Unsupported --os '$target_os' (expected linux or darwin)" >&2; exit 2 ;;
esac

case "$target_arch" in
    amd64 | arm64) ;;
    *) echo "Unsupported --arch '$target_arch' (expected amd64 or arm64)" >&2; exit 2 ;;
esac

if [[ -z "$out_dir" ]]; then
    out_dir="package/target/native-bundles/$target_os-$target_arch"
fi
if [[ "$write_tarball" == true && -z "$tarball_dir" ]]; then
    tarball_dir="$out_dir"
fi

mkdir -p "$out_dir"
if [[ "$write_tarball" == true ]]; then
    mkdir -p "$tarball_dir"
fi

copy_bundle_common() {
    local src_dir="$1" bundle_dir="$2"
    rm -rf "$bundle_dir"
    mkdir -p "$bundle_dir/bin"
    cp "$src_dir/plugin.yaml" "$bundle_dir/plugin.yaml"
    cp "$src_dir/bin/run.sh" "$bundle_dir/bin/run.sh"
    chmod 0755 "$bundle_dir/bin/run.sh"
    if compgen -G "$src_dir/configuration/*.yaml" > /dev/null; then
        mkdir -p "$bundle_dir/configuration"
        cp "$src_dir/configuration/"*.yaml "$bundle_dir/configuration/"
    fi
}

package_tarball() {
    local id="$1"
    if [[ "$write_tarball" != true ]]; then
        return 0
    fi
    local archive="$tarball_dir/openmessaging-benchmark-driver-$id-$version-$target_os-$target_arch.tar.gz"
    COPYFILE_DISABLE=1 tar -czf "$archive" -C "$out_dir" "driver-$id"
    echo "Packaged $archive"
}

build_kafka_rs() {
    local bundle_dir="$out_dir/driver-kafka-rs"
    local cargo_target_base="${CARGO_TARGET_DIR:-drivers/rust/kafka/target}"
    local cargo_args=(build --release --locked --manifest-path drivers/rust/kafka/Cargo.toml)
    local bin_path="$cargo_target_base/release/omb-driver-kafka"

    # The archive is named after --os/--arch, so the binary must be built for that platform
    local rust_arch=x86_64
    [[ "$target_arch" == arm64 ]] && rust_arch=aarch64
    if [[ -n "$rust_target" ]]; then
        if [[ "$rust_target" != "$rust_arch"-* || "$rust_target" != *-"$target_os"* ]]; then
            echo "--rust-target $rust_target does not match --os $target_os --arch $target_arch" >&2
            exit 2
        fi
    elif [[ "$target_os" != "$(detect_os)" || "$target_arch" != "$(detect_arch)" ]]; then
        echo "Building kafka-rs for $target_os-$target_arch on $(detect_os)-$(detect_arch) needs --rust-target" >&2
        exit 2
    fi
    if [[ -n "$rust_target" ]]; then
        cargo_args+=(--target "$rust_target")
        bin_path="$cargo_target_base/$rust_target/release/omb-driver-kafka"
    fi

    cargo "${cargo_args[@]}"
    copy_bundle_common "drivers/rust/kafka" "$bundle_dir"
    cp "$bin_path" "$bundle_dir/bin/omb-driver-kafka"
    chmod 0755 "$bundle_dir/bin/omb-driver-kafka"
    package_tarball "kafka-rs"
}

build_nats_go() {
    local bundle_dir="$out_dir/driver-nats-go"
    local abs_bundle_dir
    copy_bundle_common "drivers/go/nats" "$bundle_dir"
    abs_bundle_dir=$(cd "$bundle_dir" && pwd)
    (
        cd drivers/go/nats
        CGO_ENABLED=0 GOOS="$target_os" GOARCH="$target_arch" \
            go build -o "$abs_bundle_dir/bin/omb-driver-nats-go" ./cmd/omb-driver-nats-go
    )
    chmod 0755 "$bundle_dir/bin/omb-driver-nats-go"
    package_tarball "nats-go"
}

IFS=',' read -r -a requested <<< "$driver"
if [[ ${#requested[@]} -eq 0 ]]; then
    echo "Empty --driver value" >&2
    exit 2
fi

built_kafka_rs=false
built_nats_go=false
for item in "${requested[@]}"; do
    case "$item" in
        all)
            if [[ "$built_kafka_rs" == false ]]; then
                build_kafka_rs
                built_kafka_rs=true
            fi
            if [[ "$built_nats_go" == false ]]; then
                build_nats_go
                built_nats_go=true
            fi
            ;;
        kafka-rs)
            if [[ "$built_kafka_rs" == false ]]; then
                build_kafka_rs
                built_kafka_rs=true
            fi
            ;;
        nats-go)
            if [[ "$built_nats_go" == false ]]; then
                build_nats_go
                built_nats_go=true
            fi
            ;;
        *)
            echo "Unknown native driver '$item' (expected kafka-rs, nats-go, or all)" >&2
            exit 2
            ;;
    esac
done
