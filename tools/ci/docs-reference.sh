#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

set -euo pipefail
cd "$(dirname "$0")/../.."
mode=${1:-check}
case "$mode" in
    check|write) ;;
    *) echo "Usage: $0 [check|write]" >&2; exit 2 ;;
esac

tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
# Build both programs in one graph. Separate package selections resolve
# different features and compile the shared crates twice.
cargo build --locked -p novarocks-server -p novarocks-server-application \
    --bin novarocks --example documentation
bin=${CARGO_TARGET_DIR:-target}/debug
"$bin/novarocks" --config-support > "$tmp/config-support.md"
"$bin/examples/documentation" session > "$tmp/session.md"
"$bin/examples/documentation" functions > "$tmp/index.md"
"$bin/examples/documentation" table > "$tmp/table-property-index.md"

node tools/ci/docs-links/references.js "$mode" "$tmp"
