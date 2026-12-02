#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied. See the License for the
# specific language governing permissions and limitations

set -euo pipefail
phase=${1:?fixture phase}
namespace=${2:?namespace}
table=${3:?table}
case "$phase" in normal|history|rejected|expire|ranges) ;; *) exit 2 ;; esac
for identifier in "$namespace" "$table"; do
    [[ "$identifier" =~ ^[a-z0-9_]+$ ]] || exit 2
done
repository=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)
source_dir="$repository/tests/sql/fixtures"
scratch=$(mktemp -d "${TMPDIR:-/tmp}/novarocks-table-changes-XXXXXXXX")
scala="$scratch/input.scala"
trap 'rm -f "$scala"; rmdir "$scratch"' EXIT
cat "$source_dir/iru5-commit-interop/SparkCommitInterop.scala" \
    "$source_dir/iceberg-table-changes/generate.scala" > "$scala"
cat >> "$scala" <<SCALA
Iru5SparkCommitInterop.checked("TRC10_FIXTURE_READY") {
  TableChangesFixture.$phase(spark, "ice_rest.$namespace.$table")
}
SCALA
"$repository/docker/iceberg-rest/spark-shell.sh" "$scala"
