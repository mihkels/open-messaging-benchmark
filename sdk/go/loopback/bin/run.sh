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

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
BUNDLE_DIR=$(dirname "$SCRIPT_DIR")
SDK_GO_DIR=$(dirname "$BUNDLE_DIR")

if [ -x "$BUNDLE_DIR/bin/loopback" ]; then
  exec "$BUNDLE_DIR/bin/loopback" "$@"
fi
if [ -x "$SDK_GO_DIR/bin/loopback" ]; then
  exec "$SDK_GO_DIR/bin/loopback" "$@"
fi

# The user's own cache, never a shared temp folder where another user could swap the binary
CACHE_DIR="${XDG_CACHE_HOME:-$HOME/.cache}/omb-go-loopback"
mkdir -p "$CACHE_DIR"
BIN="$CACHE_DIR/loopback"
TMP_BIN=$(mktemp "$CACHE_DIR/loopback.XXXXXX")
(cd "$SDK_GO_DIR" && go build -o "$TMP_BIN" ./cmd/loopback)
mv -f "$TMP_BIN" "$BIN"
exec "$BIN" "$@"
