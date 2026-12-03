-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements.  See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership.  The ASF licenses this file
-- to you under the Apache License, Version 2.0 (the
-- "License"); you may not use this file except in compliance
-- with the License.  You may obtain a copy of the License at
--
--   http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing,
-- software distributed under the License is distributed on an
-- "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
-- KIND, either express or implied.  See the License for the
-- specific language governing permissions and limitations
-- under the License.

-- @sequential=true
-- @order_sensitive=true
-- @tags=mv,iceberg,lake_native,lifecycle
-- Exercise public Iceberg view versions while the private result table stays in place.

-- query 1
-- @skip_result_check=true
CREATE TABLE lifecycle_source (id BIGINT NOT NULL) WITH (format_version = 3);
INSERT INTO lifecycle_source VALUES ROW(1), ROW(2);
CREATE MATERIALIZED VIEW lifecycle_mv COMMENT 'report' AS SELECT id FROM lifecycle_source;

-- query 2
-- @result_contains=INITIAL_PRIVATE_STORAGE_CAPTURED
shell: set -eu
target="$(python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_uri}' '${case_db}' lifecycle_mv)"
curl --silent --show-error --fail "$target" | jq -er '.metadata["table-uuid"]' > "${TMPDIR:-/tmp}/novarocks-lifecycle-storage-${uuid0}"
echo INITIAL_PRIVATE_STORAGE_CAPTURED

-- query 3
SELECT substr(storage_table, 1, 23) = '__novarocks_mv_storage_' AS private_storage,
       storage_schema = schema_name AS same_schema, comment
FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = '${case_db}' AND name = 'lifecycle_mv';

-- query 4
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW lifecycle_mv;
COMMENT ON COLUMN lifecycle_mv.id IS 'original';
COMMENT ON COLUMN lifecycle_mv.id IS 'temporary';
COMMENT ON COLUMN lifecycle_mv.id IS 'original';
COMMENT ON MATERIALIZED VIEW lifecycle_mv IS 'revised';

-- query 5
SELECT id FROM lifecycle_mv ORDER BY id;

-- query 6
-- @skip_result_check=true
CREATE OR REPLACE MATERIALIZED VIEW lifecycle_mv COMMENT 'alternate' AS
SELECT id + 100 AS id FROM lifecycle_source;

-- query 7
SELECT id FROM lifecycle_mv ORDER BY id;

-- query 8
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW lifecycle_mv;
CREATE OR REPLACE MATERIALIZED VIEW lifecycle_mv COMMENT 'original definition' AS
SELECT id FROM lifecycle_source;
REFRESH MATERIALIZED VIEW lifecycle_mv;
ALTER MATERIALIZED VIEW IF EXISTS missing_lifecycle_mv RENAME TO lifecycle_report;
ALTER MATERIALIZED VIEW IF EXISTS lifecycle_mv RENAME TO lifecycle_report;

-- query 9
SELECT id FROM lifecycle_report ORDER BY id;

-- query 10
SELECT name, comment
FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = '${case_db}' AND name = 'lifecycle_report';

-- query 11
-- @result_contains=ORIGINAL_STORAGE_RETAINED
shell: set -eu
receipt="${TMPDIR:-/tmp}/novarocks-lifecycle-storage-${uuid0}"
target="$(python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_uri}' '${case_db}' lifecycle_report)"
test "$(curl --silent --show-error --fail "$target" | jq -er '.metadata["table-uuid"]')" = "$(cat "$receipt")"
rm -- "$receipt"
echo ORIGINAL_STORAGE_RETAINED

-- query 12
SELECT count(*) AS hidden_backing_tables
FROM ice_rest.information_schema.tables
WHERE table_schema = '${case_db}' AND substr(table_name, 1, 15) = '__novarocks_mv_';

-- query 13
-- @skip_result_check=true
DROP MATERIALIZED VIEW lifecycle_report;

-- query 14
SELECT count(*) AS public_views
FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = '${case_db}'
  AND name IN ('lifecycle_mv', 'lifecycle_report');

-- query 15
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS lifecycle_report;
DROP MATERIALIZED VIEW IF EXISTS lifecycle_mv;
DROP TABLE IF EXISTS lifecycle_source;

-- query 16
-- @cleanup=true
-- @skip_result_check=true
shell: rm -f -- "${TMPDIR:-/tmp}/novarocks-lifecycle-storage-${uuid0}"
