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

usage() {
    printf '%s\n' 'Usage: tools/package-server.sh --binary FILE --output ARCHIVE'
}

binary=
output=
while [ "$#" -gt 0 ]; do
    case "$1" in
        --binary)
            [ "$#" -ge 2 ] && [ -z "$binary" ] || { usage >&2; exit 1; }
            binary="$2"
            shift 2
            ;;
        --output)
            [ "$#" -ge 2 ] && [ -z "$output" ] || { usage >&2; exit 1; }
            output="$2"
            shift 2
            ;;
        --help|-h)
            usage
            exit 0
            ;;
        *)
            usage >&2
            exit 1
            ;;
    esac
done
if [ -z "$binary" ] || [ ! -f "$binary" ] || [ ! -x "$binary" ] || [ -z "$output" ]; then
    usage >&2
    exit 1
fi

repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
destination="$(cd "$(dirname "$output")" && pwd -P)/$(basename "$output")"
staging="$(mktemp -d "$(dirname "$destination")/.novarocks-package.XXXXXXXX")"
trap 'rm -rf -- "$staging"' EXIT
mkdir -p "$staging/install/bin"
install -m 0755 "$binary" "$staging/install/bin/novarocks"
ln -s novarocks "$staging/install/bin/launcher"
cp "$repo/LICENSE.txt" "$staging/install/"
files=(bin LICENSE.txt)
if [ -f "$repo/NOTICE" ]; then
    cp "$repo/NOTICE" "$staging/install/"
    files+=(NOTICE)
fi
COPYFILE_DISABLE=1 tar -czf "$staging/archive.tar.gz" -C "$staging/install" "${files[@]}"
mv -f "$staging/archive.tar.gz" "$destination"
