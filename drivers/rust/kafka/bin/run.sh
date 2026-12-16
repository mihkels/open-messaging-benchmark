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
if [ -x "$bundle_dir/bin/omb-driver-kafka" ]; then
  exec "$bundle_dir/bin/omb-driver-kafka" "$@"
fi

# Release only: a debug build would be measured without any sign of it in the result
if [ -x "$bundle_dir/target/release/omb-driver-kafka" ]; then
  exec "$bundle_dir/target/release/omb-driver-kafka" "$@"
fi

exec cargo run --quiet --locked --release --manifest-path "$bundle_dir/Cargo.toml" --bin omb-driver-kafka -- "$@"
