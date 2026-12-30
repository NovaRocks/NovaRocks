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
receipt_dir="$(mktemp -d "$repo/logs/orc/scan-${uuid0}-XXXXXX")"
"$repo/tests/sql/fixtures/iceberg-delete-applicability/run.sh" --mode orc-scan --namespace ${case_db} --prefix o_${uuid0} --output "$receipt_dir"

-- query 2
-- @non_trino=NovaRocks exposes absolute file positions as _pos.
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum>=2
-- @statement_detail=scope=all,node=scan,metric=readerCloses,sum>=2
-- @be_log_count_at_least=NOVAROCKS_CONNECTOR_UNIT_READER_OPEN,2
-- @be_log_count_at_least=NOVAROCKS_CONNECTOR_UNIT_READER_CLOSE,2
SELECT order_id, amount, _pos FROM ice_rest_add_files.${case_db}.o_${uuid0}_full ORDER BY order_id;

-- query 3
SELECT count(*) AS n FROM ice_rest_add_files.${case_db}.o_${uuid0}_full;

-- query 4
-- @non_trino=The physical directory includes both stripes despite the incomplete hints. NovaRocks exposes _pos.
SELECT order_id, amount, _pos FROM ice_rest_add_files.${case_db}.o_${uuid0}_partial ORDER BY order_id;

-- query 5
-- @non_trino=Only the second stripe is listed. Both stripes are present in the physical directory.
SELECT count(*) AS n FROM ice_rest_add_files.${case_db}.o_${uuid0}_partial;

-- query 6
-- @non_trino=NovaRocks exposes absolute file positions as _pos.
SELECT order_id, amount, _pos FROM ice_rest_add_files.${case_db}.o_${uuid0}_absent ORDER BY order_id;

-- query 7
SELECT count(*) AS n FROM ice_rest_add_files.${case_db}.o_${uuid0}_absent;

-- query 8
SELECT order_id, region, amount FROM ice_rest_add_files.${case_db}.o_${uuid0}_mixed ORDER BY order_id;

-- query 9
SELECT order_id, amount FROM ice_rest_add_files.${case_db}.o_${uuid0}_mixed WHERE region = 'CN' ORDER BY order_id;

-- query 10
EXECUTE IMMEDIATE 'SELECT order_id, amount FROM ice_rest_add_files.${case_db}.o_${uuid0}_mixed WHERE region = ? ORDER BY order_id' USING 'CN';

-- query 11
SELECT amount, amount FROM ice_rest_add_files.${case_db}.o_${uuid0}_mixed WHERE region = 'CN' ORDER BY order_id;

-- query 12
SELECT count(*) AS n FROM ice_rest_add_files.${case_db}.o_${uuid0}_mixed;

-- query 13
SELECT count(order_id) AS n FROM ice_rest_add_files.${case_db}.o_${uuid0}_empty;

-- query 14
SELECT order_id, count(*) AS copies FROM ice_rest_add_files.${case_db}.o_${uuid0}_twice GROUP BY order_id ORDER BY order_id;

-- query 15
SELECT order_id FROM ice_rest_add_files.${case_db}.o_${uuid0}_twice FOR VERSION AS OF 'original' ORDER BY order_id;

-- query 16
SELECT order_id FROM ice_rest_add_files.${case_db}.o_${uuid0}_p_delete ORDER BY order_id;

-- query 17
-- @non_trino=The Iceberg Rust catalog codec cannot serialize a negative zoned fraction.
-- @expect_error_tier=drift
-- @expect_error=pre-epoch fractional TIMESTAMP WITH TIME ZONE
SELECT id FROM ice_rest_add_files.${case_db}.o_${uuid0}_us_initial;

-- query 18
-- @non_trino=The Iceberg Rust catalog codec cannot serialize a negative zoned fraction.
-- @expect_error_tier=drift
-- @expect_error=pre-epoch fractional TIMESTAMP WITH TIME ZONE
SELECT id FROM ice_rest_add_files.${case_db}.o_${uuid0}_us_write;

-- query 19
-- @non_trino=The Iceberg Rust catalog codec cannot serialize a negative zoned fraction.
-- @expect_error_tier=drift
-- @expect_error=pre-epoch fractional TIMESTAMP WITH TIME ZONE
SELECT id FROM ice_rest_add_files.${case_db}.o_${uuid0}_ns_initial;

-- query 20
-- @non_trino=The Iceberg Rust catalog codec cannot serialize a negative zoned fraction.
-- @expect_error_tier=drift
-- @expect_error=pre-epoch fractional TIMESTAMP WITH TIME ZONE
SELECT id FROM ice_rest_add_files.${case_db}.o_${uuid0}_ns_write;

-- query 21
SELECT count(id) AS n FROM ice_rest_add_files.${case_db}.o_${uuid0}_us_whole;

-- query 22
SELECT count(id) AS n FROM ice_rest_add_files.${case_db}.o_${uuid0}_us_positive;

-- query 23
SELECT id, ts FROM ice_rest_add_files.${case_db}.o_${uuid0}_days ORDER BY id;

-- query 24
-- @non_trino=Writer-day pruning can skip the +1 microsecond read value in the pre-epoch file. Filter the unpruned rows above.
SELECT id FROM ice_rest_add_files.${case_db}.o_${uuid0}_days WHERE ts = TIMESTAMP '1970-01-01 00:00:00.000001';

-- query 25
-- @skip_result_check=true
-- @result_contains=TableDelete
EXPLAIN DELETE FROM ice_rest_add_files.${case_db}.o_${uuid0}_days WHERE ts < TIMESTAMP '1970-01-01 00:00:00.000000';

-- query 26
-- @skip_trino=NovaRocks cannot prove a whole-file match from pre-epoch ORC writer bounds.
-- @expect_trino_error=ICEBERG_COMMIT_ERROR,EXTERNAL
-- @expect_error=Cannot delete file where some, but not all, rows match filter
-- @statement_stats=nodes=0
DELETE FROM ice_rest_add_files.${case_db}.o_${uuid0}_days WHERE ts < TIMESTAMP '1970-01-01 00:00:00.000000';

-- query 27
SELECT id, ts FROM ice_rest_add_files.${case_db}.o_${uuid0}_days ORDER BY id;

-- query 28
SELECT count(DISTINCT f.file_path) AS unchanged_files
FROM ice_rest_add_files.${case_db}."o_${uuid0}_days$refs" AS head
JOIN ice_rest_add_files.${case_db}."o_${uuid0}_days$refs" AS saved ON head.snapshot_id = saved.snapshot_id
CROSS JOIN ice_rest_add_files.${case_db}."o_${uuid0}_days$files" AS f
WHERE head.name = 'main' AND saved.name = 'before_delete' AND f.content = 0;

-- query 29
-- @skip_result_check=true
-- @result_contains=TableDelete
EXPLAIN DELETE FROM ice_rest_add_files.${case_db}.o_${uuid0}_days WHERE ts >= TIMESTAMP '1970-01-01 00:00:00.000000';

-- query 30
-- @skip_trino=NovaRocks cannot prove a whole-file match from pre-epoch ORC writer bounds.
-- @expect_trino_error=ICEBERG_COMMIT_ERROR,EXTERNAL
-- @expect_error=Cannot delete file where some, but not all, rows match filter
-- @statement_stats=nodes=0
DELETE FROM ice_rest_add_files.${case_db}.o_${uuid0}_days WHERE ts >= TIMESTAMP '1970-01-01 00:00:00.000000';

-- query 31
SELECT id, ts FROM ice_rest_add_files.${case_db}.o_${uuid0}_days ORDER BY id;

-- query 32
SELECT count(DISTINCT f.file_path) AS unchanged_files
FROM ice_rest_add_files.${case_db}."o_${uuid0}_days$refs" AS head
JOIN ice_rest_add_files.${case_db}."o_${uuid0}_days$refs" AS saved ON head.snapshot_id = saved.snapshot_id
CROSS JOIN ice_rest_add_files.${case_db}."o_${uuid0}_days$files" AS f
WHERE head.name = 'main' AND saved.name = 'before_delete' AND f.content = 0;

-- query 33
-- @cleanup=true
-- @result_contains=ORC_CLEANUP_OK
shell: set -eu
cleanup="$(mktemp)"
trap 'rm -f "$cleanup"' EXIT
cat >"$cleanup" <<'EOSQL'
DROP TABLE IF EXISTS ice_rest.${case_db}.o_${uuid0}_full PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.o_${uuid0}_partial PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.o_${uuid0}_absent PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.o_${uuid0}_mixed PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.o_${uuid0}_twice PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.o_${uuid0}_empty PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.o_${uuid0}_p_delete PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.o_${uuid0}_days PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.o_${uuid0}_us_initial PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.o_${uuid0}_us_write PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.o_${uuid0}_ns_initial PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.o_${uuid0}_ns_write PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.o_${uuid0}_us_whole PURGE;
DROP TABLE IF EXISTS ice_rest.${case_db}.o_${uuid0}_us_positive PURGE;
EOSQL
"${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-sql.sh" "$cleanup"
echo ORC_CLEANUP_OK
