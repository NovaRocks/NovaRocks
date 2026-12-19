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
cargo run --locked -p novarocks-server --bin novarocks -- --config-support > "$tmp/config-support.md"
cargo run --locked -p novarocks-server-application --example documentation -- session > "$tmp/session.md"
cargo run --locked -p novarocks-server-application --example documentation -- functions > "$tmp/index.md"

publish() {
    local path=$1
    local source="$tmp/${path##*/}"
    if [[ "$mode" == write ]]; then
        mkdir -p "$(dirname "$path")"
        cp "$source" "$path"
    else
        diff -u "$path" "$source"
    fi
}

publish docs/guides/zh/user-guide/configuration/config-support.md
publish docs/guides/zh/user-guide/configuration/session.md
publish docs/guides/zh/user-guide/functions/index.md
