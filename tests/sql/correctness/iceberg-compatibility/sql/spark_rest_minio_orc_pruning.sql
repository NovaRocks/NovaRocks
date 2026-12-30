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
receipt_dir="$(mktemp -d "$repo/logs/orc/pruning-${uuid0}-XXXXXX")"
"$repo/tests/sql/fixtures/iceberg-delete-applicability/run.sh" --mode orc-pruning --namespace ${case_db} --prefix g_${uuid0} --output "$receipt_dir"

-- query 2
-- @non_trino=NovaRocks exposes absolute file positions as _pos.
SELECT order_id, amount, _pos FROM ice_rest_add_files.${case_db}.g_${uuid0}_v2_partial FOR VERSION AS OF 'position_only' WHERE order_id >= 13 ORDER BY order_id;

-- query 3
-- @non_trino=NovaRocks exposes absolute file positions as _pos.
SELECT order_id, amount, _pos FROM ice_rest_add_files.${case_db}.g_${uuid0}_v2_partial WHERE order_id >= 13 ORDER BY order_id;

-- query 4
-- @non_trino=NovaRocks exposes absolute file positions as _pos.
SELECT order_id, amount, _pos FROM ice_rest_add_files.${case_db}.g_${uuid0}_v2_absent FOR VERSION AS OF 'position_only' WHERE order_id >= 13 ORDER BY order_id;

-- query 5
-- @non_trino=NovaRocks exposes absolute file positions as _pos.
SELECT order_id, amount, _pos FROM ice_rest_add_files.${case_db}.g_${uuid0}_v2_absent WHERE order_id >= 13 ORDER BY order_id;

-- query 6
-- @non_trino=NovaRocks exposes absolute file positions as _pos.
SELECT order_id, amount, _pos, _row_id, _last_updated_sequence_number FROM ice_rest_add_files.${case_db}.g_${uuid0}_v3_absent FOR VERSION AS OF 'position_only' WHERE order_id >= 13 ORDER BY order_id;

-- query 7
-- @non_trino=NovaRocks exposes absolute file positions as _pos.
SELECT order_id, amount, _pos, _row_id, _last_updated_sequence_number FROM ice_rest_add_files.${case_db}.g_${uuid0}_v3_absent WHERE order_id >= 13 ORDER BY order_id;

-- query 8
-- @non_trino=NovaRocks exposes absolute file positions as _pos.
SELECT order_id, amount, _pos, _row_id, _last_updated_sequence_number FROM ice_rest_add_files.${case_db}.g_${uuid0}_v3_stored FOR VERSION AS OF 'position_only' WHERE order_id >= 13 ORDER BY order_id;

-- query 9
-- @non_trino=NovaRocks exposes absolute file positions as _pos.
SELECT order_id, amount, _pos, _row_id, _last_updated_sequence_number FROM ice_rest_add_files.${case_db}.g_${uuid0}_v3_stored WHERE order_id >= 13 ORDER BY order_id;

-- query 10
SELECT order_id FROM ice_rest_add_files.${case_db}.g_${uuid0}_v2_partial FOR VERSION AS OF 'position_only' WHERE order_id > 12 OR region = 'CN' ORDER BY order_id;

-- query 11
SELECT order_id, buyer.code AS code FROM ice_rest_add_files.${case_db}.g_${uuid0}_v2_absent WHERE order_id >= 13 AND customer_id = 101 ORDER BY order_id;

-- query 12
SELECT amount, ts FROM ice_rest_add_files.${case_db}.g_${uuid0}_bounded FOR VERSION AS OF 'original' WHERE amount = 11;

-- query 13
SELECT amount FROM ice_rest_add_files.${case_db}.g_${uuid0}_bounded WHERE amount = 11;

-- query 14
-- @non_trino=NovaRocks reports physical stripe counts in the scan summary.
-- @result_contains=ConnectorFileOrcStripesConsidered=2
-- @result_contains=ConnectorFileOrcStripesPruned=1
-- @result_contains=ConnectorFileOrcStripesOpened=1
EXPLAIN ANALYZE SELECT amount FROM ice_rest_add_files.${case_db}.g_${uuid0}_v2_absent WHERE order_id >= 13;

-- query 15
-- @cleanup=true
-- @result_contains=ORC_CLEANUP_OK
shell: set -eu
cleanup="$(mktemp)"
trap 'rm -f "$cleanup"' EXIT
cat >"$cleanup" <<'EOSQL'
DROP TABLE IF EXISTS ice_rest.${case_db}.g_${uuid0}_v2_partial PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.g_${uuid0}_v2_absent PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.g_${uuid0}_v3_absent PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.g_${uuid0}_v3_stored PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.g_${uuid0}_bounded PURGE;
EOSQL
"${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-sql.sh" "$cleanup"
echo ORC_CLEANUP_OK
