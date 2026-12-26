#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information regarding copyright ownership.
# The ASF licenses this file to you under the Apache License, Version 2.0.
# You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0.

set -euo pipefail

phase=${1:?phase}
namespace=${2:?namespace}
output_dir=${3:?output directory}
[[ "$namespace" =~ ^[a-z_][a-z0-9_]{0,62}$ ]] || {
  printf 'invalid hidden equality-key fixture namespace: %s\n' "$namespace" >&2
  exit 2
}
case "$phase" in
  seed|seed-late)
    marker=HIDDEN_EQUALITY_SOURCE_READY
    if [[ "$phase" == seed ]]; then
      call='HiddenEqualityKeyFixture.seed(true)'
    else
      call='HiddenEqualityKeyFixture.seed(false)'
    fi
    ;;
  seed-evolution)
    marker=EVOLUTION_SOURCES_READY
    call='HiddenEqualityKeyFixture.seedEvolution()'
    ;;
  drop-key)
    marker=HISTORICAL_KEY_ONLY
    call='HiddenEqualityKeyFixture.dropHistoricalKey()'
    ;;
  extend)
    marker=MAPPING_EXTENDED
    column=${4:?column name}
    [[ "$column" =~ ^extra_[abc]$ ]]
    call="HiddenEqualityKeyFixture.addUnrelated(\"$column\")"
    ;;
  remap)
    marker=HIDDEN_EQUALITY_MAPPING_CHANGED
    call='HiddenEqualityKeyFixture.remap()'
    ;;
  later-delete)
    marker=HIDDEN_EQUALITY_LATER_SNAPSHOT
    call='HiddenEqualityKeyFixture.laterDelete()'
    ;;
  storage)
    marker=HIDDEN_EQUALITY_STORAGE_OBSERVED
    table=${4:?storage table}
    entries=${5:?expected entries}
    [[ "$table" =~ ^__novarocks_mv_storage_[a-f0-9]{32}$ && "$entries" =~ ^[0-2]$ ]]
    call="HiddenEqualityKeyFixture.observeStorage(\"$table\", ${entries}L)"
    ;;
  *) echo 'unknown hidden equality-key fixture phase' >&2; exit 2 ;;
esac

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
workspace="$(cd "$script_dir/../../../.." && pwd)"
mkdir -p "$output_dir"
evidence="$(mktemp -d "$output_dir/$phase.XXXXXX")"
scala="$evidence/fixture.scala"
log="$evidence/spark.log"
cat "$script_dir/../iceberg-delete-applicability/generate.scala" "$script_dir/name-mapping.scala" > "$scala"
cat >> "$scala" <<SCALA
try {
  DeleteApplicabilityFixture.initialize(org.apache.spark.sql.SparkSession.active, "$namespace", "hidden_equality")
  $call
} catch { case failure: Throwable => failure.printStackTrace(); System.exit(1) }
SCALA
if ! "$workspace/docker/iceberg-rest/spark-shell.sh" "$scala" > "$log" 2>&1 ||
  ! grep -Fxq "$marker" < <(tr '\r' '\n' < "$log"); then
  tail -80 "$log" >&2
  exit 1
fi
tr '\r' '\n' < "$log" | grep '^UEA4G_RECEIPT ' > "$evidence/observations.jsonl"
printf '%s\n' "$marker"
