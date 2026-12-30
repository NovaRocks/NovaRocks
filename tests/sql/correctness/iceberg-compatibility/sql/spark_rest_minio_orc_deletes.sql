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
receipt_dir="$(mktemp -d "$repo/logs/orc/deletes-${uuid0}-XXXXXX")"
"$repo/tests/sql/fixtures/iceberg-delete-applicability/run.sh" --mode orc-deletes --namespace ${case_db} --prefix d_${uuid0} --output "$receipt_dir"

-- query 2
SELECT order_id, region, customer_id, rating, p, amount, buyer FROM ice_rest_add_files.${case_db}.d_${uuid0}_v2_full FOR VERSION AS OF 'original' ORDER BY order_id;

-- query 3
SELECT amount FROM ice_rest_add_files.${case_db}.d_${uuid0}_v2_full FOR VERSION AS OF 'original' ORDER BY amount;

-- query 4
SELECT p FROM ice_rest_add_files.${case_db}.d_${uuid0}_v2_full FOR VERSION AS OF 'original' ORDER BY p;

-- query 5
SELECT amount, amount FROM ice_rest_add_files.${case_db}.d_${uuid0}_v2_full FOR VERSION AS OF 'original' ORDER BY 1;

-- query 6
-- @non_trino=NovaRocks exposes absolute file positions as _pos.
SELECT order_id, amount, _pos FROM ice_rest_add_files.${case_db}.d_${uuid0}_v2_full FOR VERSION AS OF 'original' ORDER BY order_id;

-- query 7
SELECT count(*) AS n FROM ice_rest_add_files.${case_db}.d_${uuid0}_v2_full FOR VERSION AS OF 'original';

-- query 8
SELECT order_id, region, customer_id, rating, p, amount, buyer FROM ice_rest_add_files.${case_db}.d_${uuid0}_v2_full FOR VERSION AS OF 'position_only' ORDER BY order_id;

-- query 9
SELECT amount FROM ice_rest_add_files.${case_db}.d_${uuid0}_v2_full FOR VERSION AS OF 'position_only' ORDER BY amount;

-- query 10
SELECT p FROM ice_rest_add_files.${case_db}.d_${uuid0}_v2_full FOR VERSION AS OF 'position_only' ORDER BY p;

-- query 11
SELECT amount, amount FROM ice_rest_add_files.${case_db}.d_${uuid0}_v2_full FOR VERSION AS OF 'position_only' ORDER BY 1;

-- query 12
SELECT order_id FROM ice_rest_add_files.${case_db}.d_${uuid0}_v2_full FOR VERSION AS OF 'position_only' WHERE region = 'CN' ORDER BY order_id;

-- query 13
-- @non_trino=NovaRocks exposes absolute file positions as _pos.
SELECT order_id, amount, _pos FROM ice_rest_add_files.${case_db}.d_${uuid0}_v2_full FOR VERSION AS OF 'position_only' ORDER BY order_id;

-- query 14
SELECT count(*) AS n FROM ice_rest_add_files.${case_db}.d_${uuid0}_v2_full FOR VERSION AS OF 'position_only';

-- query 15
SELECT order_id, region, customer_id, rating, p, amount, buyer FROM ice_rest_add_files.${case_db}.d_${uuid0}_v2_full ORDER BY order_id;

-- query 16
SELECT amount FROM ice_rest_add_files.${case_db}.d_${uuid0}_v2_full ORDER BY amount;

-- query 17
SELECT p FROM ice_rest_add_files.${case_db}.d_${uuid0}_v2_full ORDER BY p;

-- query 18
SELECT amount, amount FROM ice_rest_add_files.${case_db}.d_${uuid0}_v2_full ORDER BY 1;

-- query 19
-- @non_trino=NovaRocks exposes absolute file positions as _pos.
SELECT order_id, amount, _pos FROM ice_rest_add_files.${case_db}.d_${uuid0}_v2_full ORDER BY order_id;

-- query 20
SELECT count(*) AS n FROM ice_rest_add_files.${case_db}.d_${uuid0}_v2_full;

-- query 21
-- @non_trino=The independent ORC directory includes both stripes despite the missing first offset. NovaRocks exposes absolute file positions as _pos.
SELECT order_id, amount, _pos FROM ice_rest_add_files.${case_db}.d_${uuid0}_v2_partial FOR VERSION AS OF 'position_only' ORDER BY order_id;

-- query 22
-- @non_trino=The independent ORC directory includes both stripes despite the missing first offset.
SELECT count(*) AS n FROM ice_rest_add_files.${case_db}.d_${uuid0}_v2_partial FOR VERSION AS OF 'position_only';

-- query 23
-- @non_trino=The independent ORC directory includes both stripes despite the missing first offset. NovaRocks exposes absolute file positions as _pos.
SELECT order_id, amount, _pos FROM ice_rest_add_files.${case_db}.d_${uuid0}_v2_partial ORDER BY order_id;

-- query 24
-- @non_trino=The independent ORC directory includes both stripes despite the missing first offset.
SELECT count(*) AS n FROM ice_rest_add_files.${case_db}.d_${uuid0}_v2_partial;

-- query 25
-- @non_trino=NovaRocks exposes absolute file positions as _pos.
SELECT order_id, amount, _pos FROM ice_rest_add_files.${case_db}.d_${uuid0}_v2_absent FOR VERSION AS OF 'position_only' ORDER BY order_id;

-- query 26
SELECT count(*) AS n FROM ice_rest_add_files.${case_db}.d_${uuid0}_v2_absent FOR VERSION AS OF 'position_only';

-- query 27
-- @non_trino=NovaRocks exposes absolute file positions as _pos.
SELECT order_id, amount, _pos FROM ice_rest_add_files.${case_db}.d_${uuid0}_v2_absent ORDER BY order_id;

-- query 28
SELECT count(*) AS n FROM ice_rest_add_files.${case_db}.d_${uuid0}_v2_absent;

-- query 29
-- @non_trino=NovaRocks exposes absolute file positions as _pos.
SELECT order_id, amount, _pos, _row_id, _last_updated_sequence_number FROM ice_rest_add_files.${case_db}.d_${uuid0}_v3_full FOR VERSION AS OF 'original' ORDER BY order_id;

-- query 30
SELECT count(*) AS n FROM ice_rest_add_files.${case_db}.d_${uuid0}_v3_full FOR VERSION AS OF 'original';

-- query 31
SELECT order_id FROM ice_rest_add_files.${case_db}.d_${uuid0}_v3_full FOR VERSION AS OF 'position_only' WHERE region = 'CN' ORDER BY order_id;

-- query 32
-- @non_trino=NovaRocks exposes absolute file positions as _pos.
SELECT order_id, amount, _pos, _row_id, _last_updated_sequence_number FROM ice_rest_add_files.${case_db}.d_${uuid0}_v3_full FOR VERSION AS OF 'position_only' ORDER BY order_id;

-- query 33
SELECT count(*) AS n FROM ice_rest_add_files.${case_db}.d_${uuid0}_v3_full FOR VERSION AS OF 'position_only';

-- query 34
-- @non_trino=NovaRocks exposes absolute file positions as _pos.
SELECT order_id, amount, _pos, _row_id, _last_updated_sequence_number FROM ice_rest_add_files.${case_db}.d_${uuid0}_v3_full ORDER BY order_id;

-- query 35
SELECT count(*) AS n FROM ice_rest_add_files.${case_db}.d_${uuid0}_v3_full;

-- query 36
-- @non_trino=The independent ORC directory includes both stripes despite the missing first offset. NovaRocks exposes absolute file positions as _pos.
SELECT order_id, amount, _pos, _row_id, _last_updated_sequence_number FROM ice_rest_add_files.${case_db}.d_${uuid0}_v3_partial FOR VERSION AS OF 'position_only' ORDER BY order_id;

-- query 37
-- @non_trino=The independent ORC directory includes both stripes despite the missing first offset.
SELECT count(*) AS n FROM ice_rest_add_files.${case_db}.d_${uuid0}_v3_partial FOR VERSION AS OF 'position_only';

-- query 38
-- @non_trino=The independent ORC directory includes both stripes despite the missing first offset. NovaRocks exposes absolute file positions as _pos.
SELECT order_id, amount, _pos, _row_id, _last_updated_sequence_number FROM ice_rest_add_files.${case_db}.d_${uuid0}_v3_partial ORDER BY order_id;

-- query 39
-- @non_trino=The independent ORC directory includes both stripes despite the missing first offset.
SELECT count(*) AS n FROM ice_rest_add_files.${case_db}.d_${uuid0}_v3_partial;

-- query 40
-- @non_trino=NovaRocks exposes absolute file positions as _pos.
SELECT order_id, amount, _pos, _row_id, _last_updated_sequence_number FROM ice_rest_add_files.${case_db}.d_${uuid0}_v3_absent FOR VERSION AS OF 'position_only' ORDER BY order_id;

-- query 41
SELECT count(*) AS n FROM ice_rest_add_files.${case_db}.d_${uuid0}_v3_absent FOR VERSION AS OF 'position_only';

-- query 42
-- @non_trino=NovaRocks exposes absolute file positions as _pos.
SELECT order_id, amount, _pos, _row_id, _last_updated_sequence_number FROM ice_rest_add_files.${case_db}.d_${uuid0}_v3_absent ORDER BY order_id;

-- query 43
SELECT count(*) AS n FROM ice_rest_add_files.${case_db}.d_${uuid0}_v3_absent;

-- query 44
-- @non_trino=NovaRocks exposes absolute file positions as _pos.
SELECT order_id, amount, _pos, _row_id, _last_updated_sequence_number FROM ice_rest_add_files.${case_db}.d_${uuid0}_v3_stored FOR VERSION AS OF 'position_only' ORDER BY order_id;

-- query 45
SELECT count(*) AS n FROM ice_rest_add_files.${case_db}.d_${uuid0}_v3_stored FOR VERSION AS OF 'position_only';

-- query 46
-- @non_trino=NovaRocks exposes absolute file positions as _pos.
SELECT order_id, amount, _pos, _row_id, _last_updated_sequence_number FROM ice_rest_add_files.${case_db}.d_${uuid0}_v3_stored ORDER BY order_id;

-- query 47
SELECT count(*) AS n FROM ice_rest_add_files.${case_db}.d_${uuid0}_v3_stored;

-- query 48
SELECT order_id FROM ice_rest_add_files.${case_db}.d_${uuid0}_same_position ORDER BY order_id;

-- query 49
SELECT order_id FROM ice_rest_add_files.${case_db}.d_${uuid0}_same_equality ORDER BY order_id;

-- query 50
SELECT order_id FROM ice_rest_add_files.${case_db}.d_${uuid0}_composite FOR VERSION AS OF 'original' ORDER BY order_id;

-- query 51
SELECT order_id FROM ice_rest_add_files.${case_db}.d_${uuid0}_composite ORDER BY order_id;

-- query 52
SELECT amount, amount FROM ice_rest_add_files.${case_db}.d_${uuid0}_composite WHERE region = 'CN' ORDER BY 1;

-- query 53
SELECT id, to_hex(b) AS raw_key FROM ice_rest_add_files.${case_db}.d_${uuid0}_key_b FOR VERSION AS OF 'original' ORDER BY id;

-- query 54
SELECT id FROM ice_rest_add_files.${case_db}.d_${uuid0}_key_b FOR VERSION AS OF 'original' ORDER BY id;

-- query 55
SELECT count(*) AS n FROM ice_rest_add_files.${case_db}.d_${uuid0}_key_b FOR VERSION AS OF 'original';

-- query 56
SELECT id, to_hex(b) AS raw_key FROM ice_rest_add_files.${case_db}.d_${uuid0}_key_b ORDER BY id;

-- query 57
SELECT id FROM ice_rest_add_files.${case_db}.d_${uuid0}_key_b ORDER BY id;

-- query 58
SELECT count(*) AS n FROM ice_rest_add_files.${case_db}.d_${uuid0}_key_b;

-- query 59
SELECT id, to_hex(f) AS raw_key FROM ice_rest_add_files.${case_db}.d_${uuid0}_key_f FOR VERSION AS OF 'original' ORDER BY id;

-- query 60
SELECT id FROM ice_rest_add_files.${case_db}.d_${uuid0}_key_f FOR VERSION AS OF 'original' ORDER BY id;

-- query 61
SELECT count(*) AS n FROM ice_rest_add_files.${case_db}.d_${uuid0}_key_f FOR VERSION AS OF 'original';

-- query 62
SELECT id, to_hex(f) AS raw_key FROM ice_rest_add_files.${case_db}.d_${uuid0}_key_f ORDER BY id;

-- query 63
SELECT id FROM ice_rest_add_files.${case_db}.d_${uuid0}_key_f ORDER BY id;

-- query 64
SELECT count(*) AS n FROM ice_rest_add_files.${case_db}.d_${uuid0}_key_f;

-- query 65
SELECT id, u FROM ice_rest_add_files.${case_db}.d_${uuid0}_key_u FOR VERSION AS OF 'original' ORDER BY id;

-- query 66
SELECT id FROM ice_rest_add_files.${case_db}.d_${uuid0}_key_u FOR VERSION AS OF 'original' ORDER BY id;

-- query 67
SELECT count(*) AS n FROM ice_rest_add_files.${case_db}.d_${uuid0}_key_u FOR VERSION AS OF 'original';

-- query 68
SELECT id, u FROM ice_rest_add_files.${case_db}.d_${uuid0}_key_u ORDER BY id;

-- query 69
SELECT id FROM ice_rest_add_files.${case_db}.d_${uuid0}_key_u ORDER BY id;

-- query 70
SELECT count(*) AS n FROM ice_rest_add_files.${case_db}.d_${uuid0}_key_u;

-- query 71
SELECT amount, ts FROM ice_rest_add_files.${case_db}.d_${uuid0}_bounded FOR VERSION AS OF 'original';

-- query 72
-- @non_trino=Trino may prune equality deletes using disjoint pre-encoding bounds
SELECT amount, ts FROM ice_rest_add_files.${case_db}.d_${uuid0}_bounded;

-- query 73
-- @non_trino=Trino may prune equality deletes using disjoint pre-encoding bounds
SELECT amount FROM ice_rest_add_files.${case_db}.d_${uuid0}_bounded;

-- query 74
-- @non_trino=Trino may prune equality deletes using disjoint pre-encoding bounds
SELECT count(*) AS n FROM ice_rest_add_files.${case_db}.d_${uuid0}_bounded;

-- query 75
SELECT amount, ts FROM ice_rest_add_files.${case_db}.d_${uuid0}_unbounded FOR VERSION AS OF 'original';

-- query 76
SELECT amount, ts FROM ice_rest_add_files.${case_db}.d_${uuid0}_unbounded;

-- query 77
SELECT amount FROM ice_rest_add_files.${case_db}.d_${uuid0}_unbounded;

-- query 78
SELECT count(*) AS n FROM ice_rest_add_files.${case_db}.d_${uuid0}_unbounded;

-- query 79
SELECT order_id, rating FROM ice_rest_add_files.${case_db}.d_${uuid0}_bad_key FOR VERSION AS OF 'original' ORDER BY order_id;

-- query 80
-- @non_trino=Iceberg prohibits DOUBLE equality keys even when the Java writer accepts them.
-- @expect_error_tier=drift
-- @expect_error=Iceberg equality delete field ID 4 has invalid key type double
SELECT order_id FROM ice_rest_add_files.${case_db}.d_${uuid0}_bad_key;

-- query 81
-- @cleanup=true
-- @result_contains=ORC_CLEANUP_OK
shell: set -eu
cleanup="$(mktemp)"
trap 'rm -f "$cleanup"' EXIT
cat >"$cleanup" <<'EOSQL'
DROP TABLE IF EXISTS ice_rest.${case_db}.d_${uuid0}_v2_full PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.d_${uuid0}_v2_partial PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.d_${uuid0}_v2_absent PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.d_${uuid0}_v3_full PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.d_${uuid0}_v3_partial PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.d_${uuid0}_v3_absent PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.d_${uuid0}_v3_stored PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.d_${uuid0}_same_position PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.d_${uuid0}_same_equality PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.d_${uuid0}_composite PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.d_${uuid0}_key_b PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.d_${uuid0}_key_f PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.d_${uuid0}_key_u PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.d_${uuid0}_bounded PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.d_${uuid0}_unbounded PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.d_${uuid0}_bad_key PURGE;
EOSQL
"${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-sql.sh" "$cleanup"
echo ORC_CLEANUP_OK
