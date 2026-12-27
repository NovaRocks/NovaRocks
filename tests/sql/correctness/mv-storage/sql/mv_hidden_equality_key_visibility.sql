-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements. See the NOTICE file
-- distributed with this work for additional information regarding copyright ownership.
-- The ASF licenses this file to you under the Apache License, Version 2.0.
-- You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0.

-- @sequential=true
-- @order_sensitive=true
-- Spark reads the same source snapshot before and after the mapping change.
-- The SQL measure has no column occurrence but the equality delete does.

-- query 1
-- @result_contains=HIDDEN_EQUALITY_SOURCE_READY
shell: workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
bash "$workspace/tests/sql/fixtures/mv-visible-content-encodings/run-name-mapping.sh" seed '${case_db}' "$workspace/logs/sql-mv-mapping-visibility/${uuid0}"

-- query 2
-- @skip_result_check=true
SET SESSION novarocks_enable_materialized_view_rewrite = true;
CREATE MATERIALIZED VIEW ice_rest.${case_db}.mapping_count AS
SELECT count(*) AS entries FROM ice_rest.${case_db}.mapping_source;

-- query 3
-- @skip_result_check=true
-- @mv_rest_document_graph=${case_db}.mapping_count,publications=1,view=true,full-refreshes=1,logical-rows=1,total-records=1,source=mapping_source
REFRESH MATERIALIZED VIEW ice_rest.${case_db}.mapping_count;

-- query 4
-- @skip_result_check=true
-- @result_contains=SCAN ${case_db}.__novarocks_mv_storage_
-- @result_not_contains=SCAN ${case_db}.mapping_source
EXPLAIN ANALYZE SELECT entries FROM ice_rest.${case_db}.mapping_count;

-- query 5
SELECT entries FROM ice_rest.${case_db}.mapping_count;

-- query 6
-- @skip_result_check=true
-- @result_contains=SCAN ${case_db}.__novarocks_mv_storage_
-- @result_contains=rewritten with mv: mapping_count
-- @result_not_contains=SCAN ${case_db}.mapping_source
EXPLAIN ANALYZE SELECT count(*) AS entries FROM ice_rest.${case_db}.mapping_source;

-- query 7
SELECT count(*) AS entries FROM ice_rest.${case_db}.mapping_source;

-- query 8
-- @skip_result_check=true
CREATE MATERIALIZED VIEW ice_rest.${case_db}.mapping_rows GRACE PERIOD INTERVAL '0' SECOND WHEN STALE FAIL AS
SELECT id FROM ice_rest.${case_db}.mapping_source;
REFRESH MATERIALIZED VIEW ice_rest.${case_db}.mapping_rows;

-- query 9
-- @skip_result_check=true
-- @result_rows_where=entries=1
-- @result_rows_expect=kept=1
-- @result_rows_count=1
SELECT count(*) AS entries, max(id) AS kept FROM ice_rest.${case_db}.mapping_rows;

-- query 10
-- @skip_result_check=true
-- @result_rows_where=matched=2
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = '${case_db}'
  AND name IN ('mapping_count', 'mapping_rows') AND freshness = 'FRESH';

-- query 11
-- @result_contains=HIDDEN_EQUALITY_MAPPING_CHANGED
shell: workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
bash "$workspace/tests/sql/fixtures/mv-visible-content-encodings/run-name-mapping.sh" remap '${case_db}' "$workspace/logs/sql-mv-mapping-visibility/${uuid0}"

-- query 12
-- @skip_result_check=true
-- @result_rows_where=matched=2
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = '${case_db}'
  AND name IN ('mapping_count', 'mapping_rows') AND freshness = 'STALE';

-- query 13
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
SELECT id FROM ice_rest.${case_db}.mapping_rows;

-- query 14
-- @skip_result_check=true
-- @result_contains=SCAN ${case_db}.mapping_source
-- @result_not_contains=__novarocks_mv_storage_
EXPLAIN ANALYZE SELECT entries FROM ice_rest.${case_db}.mapping_count;

-- query 15
SELECT entries FROM ice_rest.${case_db}.mapping_count;

-- query 16
-- @skip_result_check=true
-- @result_contains=SCAN ${case_db}.mapping_source
-- @result_not_contains=__novarocks_mv_storage_
EXPLAIN ANALYZE SELECT count(*) AS entries FROM ice_rest.${case_db}.mapping_source;

-- query 17
SELECT count(*) AS entries FROM ice_rest.${case_db}.mapping_source;

-- query 18
-- @skip_result_check=true
-- @result_contains=MV refresh: FullReplace
-- @mv_rest_document_graph=${case_db}.mapping_count,publications=1,view=true,full-refreshes=1,logical-rows=1,total-records=1,source=mapping_source
EXPLAIN REFRESH MATERIALIZED VIEW ice_rest.${case_db}.mapping_count;

-- query 19
-- @skip_result_check=true
-- @mv_rest_document_graph=${case_db}.mapping_count,publications=2,view=true,full-refreshes=2,full-refresh-last=true,logical-rows=1,total-records=1,binding-changes=1,source=mapping_source
REFRESH MATERIALIZED VIEW ice_rest.${case_db}.mapping_count;

-- query 20
-- @result_contains=HIDDEN_EQUALITY_STORAGE_OBSERVED
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
storage="$(python3 "$workspace/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_uri}' '${case_db}' mapping_count --name)"
bash "$workspace/tests/sql/fixtures/mv-visible-content-encodings/run-name-mapping.sh" storage '${case_db}' "$workspace/logs/sql-mv-mapping-visibility/${uuid0}" "$storage" 0

-- query 21
-- @skip_result_check=true
-- @expect_update_count=0
-- @mv_rest_document_graph=${case_db}.mapping_count,publications=2,view=true,full-refreshes=2,logical-rows=1,total-records=1,binding-changes=1,source=mapping_source
REFRESH MATERIALIZED VIEW ice_rest.${case_db}.mapping_count;

-- query 22
-- @skip_result_check=true
-- @mv_rest_document_graph=${case_db}.mapping_rows,publications=2,view=true,full-refreshes=2,binding-changes=1,full-refresh-last=true,logical-rows=0,source=mapping_source
REFRESH MATERIALIZED VIEW ice_rest.${case_db}.mapping_rows;

-- query 23
-- @skip_result_check=true
-- @result_rows_where=entries=0
-- @result_rows_count=1
SELECT count(*) AS entries FROM ice_rest.${case_db}.mapping_rows;

-- query 24
-- @skip_result_check=true
-- @expect_update_count=0
-- @mv_rest_document_graph=${case_db}.mapping_rows,publications=2,view=true,full-refreshes=2,binding-changes=1
REFRESH MATERIALIZED VIEW ice_rest.${case_db}.mapping_rows;

-- query 25
-- @skip_result_check=true
-- @result_rows_where=matched=2
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = '${case_db}'
  AND name IN ('mapping_count', 'mapping_rows') AND freshness = 'FRESH';

-- query 26
-- @result_contains=HIDDEN_EQUALITY_SOURCE_READY
shell: workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
bash "$workspace/tests/sql/fixtures/mv-visible-content-encodings/run-name-mapping.sh" seed-late '${case_db_2}' "$workspace/logs/sql-mv-mapping-visibility/${uuid0}"

-- query 27
-- @skip_result_check=true
CREATE MATERIALIZED VIEW ice_rest.${case_db_2}.mapping_count AS
SELECT count(*) AS entries FROM ice_rest.${case_db_2}.mapping_source;

-- query 28
-- @skip_result_check=true
-- @mv_rest_document_graph=${case_db_2}.mapping_count,publications=1,view=true,full-refreshes=1,logical-rows=1,total-records=1,source=mapping_source
REFRESH MATERIALIZED VIEW ice_rest.${case_db_2}.mapping_count;

-- query 29
SELECT entries FROM ice_rest.${case_db_2}.mapping_count;

-- query 30
-- @result_contains=HIDDEN_EQUALITY_LATER_SNAPSHOT
shell: workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
bash "$workspace/tests/sql/fixtures/mv-visible-content-encodings/run-name-mapping.sh" later-delete '${case_db_2}' "$workspace/logs/sql-mv-mapping-visibility/${uuid0}"

-- query 31
-- @skip_result_check=true
-- @result_contains=SCAN ${case_db_2}.mapping_source
-- @result_not_contains=__novarocks_mv_storage_
EXPLAIN ANALYZE SELECT entries FROM ice_rest.${case_db_2}.mapping_count;

-- query 32
-- @mv_rest_document_graph=${case_db_2}.mapping_count,publications=1,view=true,full-refreshes=1,logical-rows=1,total-records=1
SELECT entries FROM ice_rest.${case_db_2}.mapping_count;

-- query 33
-- @result_contains=EVOLUTION_SOURCES_READY
shell: workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
bash "$workspace/tests/sql/fixtures/mv-visible-content-encodings/run-name-mapping.sh" seed-evolution '${case_db}' "$workspace/logs/sql-mv-mapping-visibility/${uuid0}"

-- query 34
-- @skip_result_check=true
USE ice_rest.${case_db};
CREATE MATERIALIZED VIEW historical_count GRACE PERIOD INTERVAL '0' SECOND WHEN STALE FAIL AS SELECT count(*) AS entries FROM history_only;
CREATE MATERIALIZED VIEW evolving_rows GRACE PERIOD INTERVAL '0' SECOND WHEN STALE FAIL AS SELECT id FROM evolving;
CREATE MATERIALIZED VIEW evolving_count GRACE PERIOD INTERVAL '0' SECOND WHEN STALE FAIL AS SELECT count(*) AS entries FROM evolving;

-- query 35
-- @skip_result_check=true
-- @mv_rest_document_graph=${case_db}.historical_count,publications=1,view=true,full-refreshes=1
REFRESH MATERIALIZED VIEW historical_count;

-- query 36
-- @skip_result_check=true
-- @result_rows_where=entries=1
-- @result_rows_count=1
SELECT entries FROM historical_count;

-- query 37
-- @result_contains=HISTORICAL_KEY_ONLY
shell: workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
bash "$workspace/tests/sql/fixtures/mv-visible-content-encodings/run-name-mapping.sh" drop-key '${case_db}' "$workspace/logs/sql-mv-mapping-visibility/${uuid0}"

-- query 38
-- @skip_result_check=true
-- @result_contains=MV refresh: FullReplace
-- @mv_rest_document_graph=${case_db}.historical_count,publications=1,view=true,full-refreshes=1
EXPLAIN REFRESH MATERIALIZED VIEW historical_count;

-- query 39
-- @skip_result_check=true
-- @mv_rest_document_graph=${case_db}.historical_count,publications=2,view=true,full-refreshes=2
REFRESH MATERIALIZED VIEW historical_count;

-- query 40
-- @skip_result_check=true
-- @result_rows_where=entries=3
-- @result_rows_count=1
SELECT entries FROM historical_count;

-- query 41
-- @skip_result_check=true
-- @mv_rest_document_graph=${case_db}.historical_count,publications=2,view=true,full-refreshes=2
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW historical_count;

-- query 42
-- @skip_result_check=true
-- @mv_rest_document_graph=${case_db}.evolving_rows,publications=1,view=true,full-refreshes=1
REFRESH MATERIALIZED VIEW evolving_rows;

-- query 43
-- @skip_result_check=true
-- @mv_rest_document_graph=${case_db}.evolving_count,publications=1,view=true,full-refreshes=1
REFRESH MATERIALIZED VIEW evolving_count;

-- query 44
-- @result_contains=MAPPING_EXTENDED
shell: workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
bash "$workspace/tests/sql/fixtures/mv-visible-content-encodings/run-name-mapping.sh" extend '${case_db}' "$workspace/logs/sql-mv-mapping-visibility/${uuid0}" extra_a

-- query 45
-- @skip_result_check=true
-- @result_rows_where=matched=2
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = '${case_db}'
  AND name IN ('evolving_rows', 'evolving_count') AND freshness = 'FRESH';

-- query 46
-- @skip_result_check=true
-- @result_contains=rewritten with mv: evolving_rows
EXPLAIN SELECT id FROM evolving;

-- query 47
-- @skip_result_check=true
-- @mv_rest_document_graph=${case_db}.evolving_rows,publications=1,view=true,full-refreshes=1
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW evolving_rows;

-- query 48
-- @skip_result_check=true
-- @result_contains=rewritten with mv: evolving_count
EXPLAIN SELECT count(*) AS entries FROM evolving;

-- query 49
-- @skip_result_check=true
-- @mv_rest_document_graph=${case_db}.evolving_count,publications=1,view=true,full-refreshes=1
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW evolving_count;

-- query 50
-- @skip_result_check=true
INSERT INTO evolving (id, region) VALUES (8193, 'south');

-- query 51
-- @skip_result_check=true
-- @mv_rest_document_graph=${case_db}.evolving_rows,publications=2,view=true,full-refreshes=1,binding-changes=1
REFRESH MATERIALIZED VIEW evolving_rows;

-- query 52
-- @skip_result_check=true
-- @mv_rest_document_graph=${case_db}.evolving_rows,publications=2,view=true,full-refreshes=1,binding-changes=1
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW evolving_rows;

-- query 53
-- @skip_result_check=true
-- @mv_rest_document_graph=${case_db}.evolving_count,publications=2,view=true,full-refreshes=1,binding-changes=1
REFRESH MATERIALIZED VIEW evolving_count;

-- query 54
-- @skip_result_check=true
-- @mv_rest_document_graph=${case_db}.evolving_count,publications=2,view=true,full-refreshes=1,binding-changes=1
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW evolving_count;

-- query 55
-- @skip_result_check=true
-- @result_rows_where=matched=2
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = '${case_db}'
  AND name IN ('evolving_rows', 'evolving_count') AND freshness = 'FRESH';

-- query 56
-- @skip_result_check=true
-- @result_rows_where=entries=8193
-- @result_rows_count=1
SELECT entries FROM evolving_count;

-- query 57
-- @skip_result_check=true
-- @result_rows_where=entries=8193
-- @result_rows_count=1
SELECT count(*) AS entries FROM evolving_rows;

-- query 58
-- @result_contains=MAPPING_EXTENDED
shell: workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
bash "$workspace/tests/sql/fixtures/mv-visible-content-encodings/run-name-mapping.sh" extend '${case_db}' "$workspace/logs/sql-mv-mapping-visibility/${uuid0}" extra_b

-- query 59
-- @skip_result_check=true
INSERT INTO evolving (id, region) VALUES (8194, 'north');
SET SESSION "ice_rest".incremental_refresh_enabled = false;

-- query 60
-- @skip_result_check=true
-- @mv_rest_document_graph=${case_db}.evolving_rows,publications=3,view=true,full-refreshes=2,binding-changes=2
REFRESH MATERIALIZED VIEW evolving_rows;

-- query 61
-- @skip_result_check=true
RESET SESSION "ice_rest".incremental_refresh_enabled;

-- query 62
-- @skip_result_check=true
-- @mv_rest_document_graph=${case_db}.evolving_rows,publications=3,view=true,full-refreshes=2,binding-changes=2
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW evolving_rows;

-- query 63
-- @result_contains=MAPPING_EXTENDED
shell: workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
bash "$workspace/tests/sql/fixtures/mv-visible-content-encodings/run-name-mapping.sh" extend '${case_db}' "$workspace/logs/sql-mv-mapping-visibility/${uuid0}" extra_c

-- query 64
-- @skip_result_check=true
ALTER MATERIALIZED VIEW evolving_rows SET PROPERTIES partitioning = ARRAY['bucket(id, 4)'];

-- query 65
-- @result_contains=CURRENT_PARTITION_CONFIRMED
shell: set -eu
target="$(python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_uri}' '${case_db}' evolving_rows)"
python3 - "$target" <<'PYTHON'
import json, sys
from urllib.request import urlopen
with urlopen(sys.argv[1], timeout=15) as response:
    meta = json.load(response)["metadata"]
schema, = [s for s in meta["schemas"] if s["schema-id"] == meta["current-schema-id"]]
column, = [f for f in schema["fields"] if f["name"] == "id"]
spec, = [s for s in meta["partition-specs"] if s["spec-id"] == meta["default-spec-id"]]
field, = spec["fields"]
assert field["source-id"] == column["id"] and field["transform"] == "bucket[4]", field
print("CURRENT_PARTITION_CONFIRMED")
PYTHON

-- query 66
-- @skip_result_check=true
-- @mv_rest_document_graph=${case_db}.evolving_rows,publications=4,view=true,full-refreshes=3,binding-changes=3
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW evolving_rows;

-- query 67
-- @skip_result_check=true
-- @result_rows_where=entries=8194
-- @result_rows_count=1
SELECT count(*) AS entries FROM evolving_rows;

-- query 68
-- @skip_result_check=true
-- @result_rows_where=matched=1
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = '${case_db}'
  AND name = 'evolving_rows' AND freshness = 'FRESH';

-- query 69
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS ice_rest.${case_db}.historical_count;
DROP MATERIALIZED VIEW IF EXISTS ice_rest.${case_db}.evolving_count;
DROP MATERIALIZED VIEW IF EXISTS ice_rest.${case_db}.evolving_rows;
DROP TABLE IF EXISTS ice_rest.${case_db}.history_only;
DROP TABLE IF EXISTS ice_rest.${case_db}.evolving;
DROP MATERIALIZED VIEW IF EXISTS ice_rest.${case_db}.mapping_rows;
DROP MATERIALIZED VIEW IF EXISTS ice_rest.${case_db}.mapping_count;
DROP TABLE IF EXISTS ice_rest.${case_db}.mapping_source;

-- query 70
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS ice_rest.${case_db_2}.mapping_count;
DROP TABLE IF EXISTS ice_rest.${case_db_2}.mapping_source;
