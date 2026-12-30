-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements. See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership. The ASF licenses this file
-- to you under the Apache License, Version 2.0 (the
-- "License"); you may not use this file except in compliance
-- with the License. You may obtain a copy of the License at
--
-- http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing,
-- software distributed under the License is distributed on an
-- "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
-- KIND, either express or implied. See the License for the
-- specific language governing permissions and limitations
-- under the License.

-- @order_sensitive=true
-- @sequential=true

-- query 1
-- @result_contains=UEA4G_FIXTURE_OK
shell: set -eu
repo="${NOVAROCKS_WORKSPACE_ROOT:-.}"
mkdir -p "$repo/logs/orc"
receipt_dir="$(mktemp -d "$repo/logs/orc/scalars-${uuid0}-XXXXXX")"
"$repo/tests/sql/fixtures/iceberg-delete-applicability/run.sh" --mode orc-scalars --namespace ${case_db} --prefix o_${uuid0} --output "$receipt_dir"

-- query 2
SELECT id, ts, instant, tm, to_hex(bytes) AS hex_bytes, u, d FROM ice_rest_add_files.${case_db}.o_${uuid0}_events ORDER BY id;

-- query 3
SELECT ts, count(*) AS n FROM ice_rest_add_files.${case_db}.o_${uuid0}_events WHERE ts IS NOT NULL GROUP BY ts ORDER BY ts;

-- query 4
SELECT id, ns, instant_ns FROM ice_rest_add_files.${case_db}.o_${uuid0}_nano ORDER BY id;

-- query 5
-- @skip_result_check=true
SET TIME ZONE 'America/New_York';

-- query 6
SELECT id, ns, instant_ns AT TIME ZONE 'America/New_York' AS instant_ns FROM ice_rest_add_files.${case_db}.o_${uuid0}_nano ORDER BY id;

-- query 7
-- @skip_result_check=true
SET TIME ZONE 'UTC';

-- query 8
SELECT id, ts FROM ice_rest_add_files.${case_db}.o_${uuid0}_buckets ORDER BY id;

-- query 9
-- @non_trino=Trino 484 drops id 11 using writer bucket 14. Both unfiltered rows above have the same timestamp.
SELECT id FROM ice_rest_add_files.${case_db}.o_${uuid0}_buckets WHERE ts = TIMESTAMP '1970-01-01 00:00:00.000001' ORDER BY id;

-- query 10
-- @non_trino=Compare the join against both unpruned bucket rows, independently of Trino writer pruning.
SELECT b.id FROM ice_rest_add_files.${case_db}.o_${uuid0}_buckets b JOIN ice_rest_add_files.${case_db}.o_${uuid0}_events e ON b.ts = e.ts WHERE e.id = 12 ORDER BY b.id;

-- query 11
-- @non_trino=NovaRocks suppresses pre-epoch writer bounds because they do not cover the read values.
SHOW STATS FOR ice_rest_add_files.${case_db}.o_${uuid0}_buckets;

-- query 12
SELECT id, d, to_hex(b) AS bytes_hex, to_hex(fixed_bytes) AS fixed_hex, u, tm FROM ice_rest_add_files.${case_db}.o_${uuid0}_mixed ORDER BY id;

-- query 13
-- @non_trino=The pinned ORC decoder cannot guarantee exact rescaling of physical decimals.
-- @expect_error_tier=drift
-- @expect_error=unsupported physical Iceberg ORC column price
SELECT price FROM ice_rest_add_files.${case_db}.o_${uuid0}_mixed;

-- query 14
-- @cleanup=true
-- @result_contains=ORC_CLEANUP_OK
shell: set -eu
cleanup="$(mktemp)"
trap 'rm -f "$cleanup"' EXIT
cat >"$cleanup" <<'EOSQL'
DROP TABLE IF EXISTS ice_rest.${case_db}.o_${uuid0}_events PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.o_${uuid0}_nano PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.o_${uuid0}_mixed PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.o_${uuid0}_buckets PURGE;
EOSQL
"${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-sql.sh" "$cleanup"
echo ORC_CLEANUP_OK
