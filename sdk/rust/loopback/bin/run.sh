#!/usr/bin/env sh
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

set -eu

bundle_dir=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
if [ -x "$bundle_dir/bin/omb-driver-loopback" ]; then
  exec "$bundle_dir/bin/omb-driver-loopback" "$@"
fi

sdk_dir=$(CDPATH= cd -- "$bundle_dir/.." && pwd)
for profile in release debug; do
  if [ -x "$sdk_dir/target/$profile/omb-driver-loopback" ]; then
    exec "$sdk_dir/target/$profile/omb-driver-loopback" "$@"
  fi
done

exec cargo run --quiet --locked --manifest-path "$sdk_dir/Cargo.toml" --bin omb-driver-loopback -- "$@"
