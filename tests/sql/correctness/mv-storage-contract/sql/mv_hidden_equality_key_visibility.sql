-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements. See the NOTICE file
-- distributed with this work for additional information regarding copyright ownership.
-- The ASF licenses this file to you under the Apache License, Version 2.0.
-- You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0.

-- @sequential=true
-- @order_sensitive=true
-- @tags=mv,iceberg,rest,storage-contract,test-capability:mv-document-observation
-- Spark reads the same source snapshot before and after the mapping change.
-- The SQL measure has no column occurrence but the equality delete does.

-- query 1
-- @result_contains=HIDDEN_EQUALITY_SOURCE_READY
shell: workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
bash "$workspace/tests/sql/fixtures/mv-visible-content-encodings/run-name-mapping.sh" seed '${case_db}' "$workspace/logs/sql-mv-mapping-visibility/${uuid0}"

-- query 2
-- @skip_result_check=true
SET SESSION enable_materialized_view_rewrite = true;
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
-- @result_contains=HIDDEN_EQUALITY_MAPPING_CHANGED
shell: workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
bash "$workspace/tests/sql/fixtures/mv-visible-content-encodings/run-name-mapping.sh" remap '${case_db}' "$workspace/logs/sql-mv-mapping-visibility/${uuid0}"

-- query 9
-- @skip_result_check=true
-- @result_contains=SCAN ${case_db}.mapping_source
-- @result_not_contains=__novarocks_mv_storage_
EXPLAIN ANALYZE SELECT entries FROM ice_rest.${case_db}.mapping_count;

-- query 10
SELECT entries FROM ice_rest.${case_db}.mapping_count;

-- query 11
-- @skip_result_check=true
-- @result_contains=SCAN ${case_db}.mapping_source
-- @result_not_contains=__novarocks_mv_storage_
EXPLAIN ANALYZE SELECT count(*) AS entries FROM ice_rest.${case_db}.mapping_source;

-- query 12
SELECT count(*) AS entries FROM ice_rest.${case_db}.mapping_source;

-- query 13
-- @skip_result_check=true
-- @result_contains=MV refresh: FullReplace
-- @mv_rest_document_graph=${case_db}.mapping_count,publications=1,view=true,full-refreshes=1,logical-rows=1,total-records=1,source=mapping_source
EXPLAIN REFRESH MATERIALIZED VIEW ice_rest.${case_db}.mapping_count;

-- query 14
-- @skip_result_check=true
-- @mv_rest_document_graph=${case_db}.mapping_count,publications=2,view=true,full-refreshes=2,full-refresh-last=true,logical-rows=1,total-records=1,binding-changes=1,source=mapping_source
REFRESH MATERIALIZED VIEW ice_rest.${case_db}.mapping_count;

-- query 15
-- @result_contains=HIDDEN_EQUALITY_STORAGE_OBSERVED
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
storage="$(python3 "$workspace/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_uri}' '${case_db}' mapping_count --name)"
bash "$workspace/tests/sql/fixtures/mv-visible-content-encodings/run-name-mapping.sh" storage '${case_db}' "$workspace/logs/sql-mv-mapping-visibility/${uuid0}" "$storage" 0

-- query 16
-- @skip_result_check=true
-- @expect_update_count=0
-- @mv_rest_document_graph=${case_db}.mapping_count,publications=2,view=true,full-refreshes=2,logical-rows=1,total-records=1,binding-changes=1,source=mapping_source
REFRESH MATERIALIZED VIEW ice_rest.${case_db}.mapping_count;

-- query 17
-- @result_contains=HIDDEN_EQUALITY_SOURCE_READY
shell: workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
bash "$workspace/tests/sql/fixtures/mv-visible-content-encodings/run-name-mapping.sh" seed-late 'ns_${uuid0}_late' "$workspace/logs/sql-mv-mapping-visibility/${uuid0}"

-- query 18
-- @skip_result_check=true
CREATE MATERIALIZED VIEW ice_rest.ns_${uuid0}_late.mapping_count AS
SELECT count(*) AS entries FROM ice_rest.ns_${uuid0}_late.mapping_source;

-- query 19
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}_late.mapping_count,publications=1,view=true,full-refreshes=1,logical-rows=1,total-records=1,source=mapping_source
REFRESH MATERIALIZED VIEW ice_rest.ns_${uuid0}_late.mapping_count;

-- query 20
SELECT entries FROM ice_rest.ns_${uuid0}_late.mapping_count;

-- query 21
-- @result_contains=HIDDEN_EQUALITY_LATER_SNAPSHOT
shell: workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
bash "$workspace/tests/sql/fixtures/mv-visible-content-encodings/run-name-mapping.sh" later-delete 'ns_${uuid0}_late' "$workspace/logs/sql-mv-mapping-visibility/${uuid0}"

-- query 22
-- @skip_result_check=true
-- @result_contains=SCAN ns_${uuid0}_late.mapping_source
-- @result_not_contains=__novarocks_mv_storage_
EXPLAIN ANALYZE SELECT entries FROM ice_rest.ns_${uuid0}_late.mapping_count;

-- query 23
-- @mv_rest_document_graph=ns_${uuid0}_late.mapping_count,publications=1,view=true,full-refreshes=1,logical-rows=1,total-records=1
SELECT entries FROM ice_rest.ns_${uuid0}_late.mapping_count;

-- query 24
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS ice_rest.ns_${uuid0}_late.mapping_count;
DROP TABLE IF EXISTS ice_rest.ns_${uuid0}_late.mapping_source;
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0}_late;
DROP MATERIALIZED VIEW IF EXISTS ice_rest.${case_db}.mapping_count;
DROP TABLE IF EXISTS ice_rest.${case_db}.mapping_source;
