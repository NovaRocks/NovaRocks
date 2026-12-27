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
CREATE OR REPLACE MATERIALIZED VIEW lifecycle_mv GRACE PERIOD INTERVAL '0' SECOND COMMENT 'original definition' AS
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
-- A transfer keeps the served result and leaves nothing to refresh.
-- @skip_result_check=true
-- @result_contains=MV refresh: NoChange
ALTER MATERIALIZED VIEW lifecycle_report SET AUTHORIZATION USER NewOwner;
EXPLAIN REFRESH MATERIALIZED VIEW lifecycle_report;

-- query 14
SELECT id FROM lifecycle_report ORDER BY id;

-- query 15
-- @expect_trino_error=TABLE_NOT_FOUND,USER_ERROR
ALTER MATERIALIZED VIEW missing_lifecycle_mv SET AUTHORIZATION NewOwner;

-- query 16
-- @expect_trino_error=TABLE_NOT_FOUND,USER_ERROR
ALTER MATERIALIZED VIEW lifecycle_source SET AUTHORIZATION NewOwner;

-- query 17
-- @expect_trino_error=TABLE_NOT_FOUND,USER_ERROR
ALTER MATERIALIZED VIEW system.metadata.materialized_views SET AUTHORIZATION NewOwner;

-- query 18
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER MATERIALIZED VIEW lifecycle_report SET AUTHORIZATION ROLE reader;

-- query 19
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
ALTER MATERIALIZED VIEW lifecycle_report SET AUTHORIZATION " ";

-- query 20
-- A view over current stored results.
-- @skip_result_check=true
CREATE VIEW lifecycle_stored_view AS SELECT id FROM lifecycle_report;

-- query 21
-- @expect_trino_error=TABLE_NOT_FOUND,USER_ERROR
ALTER MATERIALIZED VIEW lifecycle_stored_view SET AUTHORIZATION NewOwner;

-- query 22
SELECT id FROM lifecycle_stored_view ORDER BY id;

-- query 23
DESCRIBE OUTPUT (SELECT id + 1 AS next_id FROM lifecycle_report);

-- query 24
-- Zero grace makes both statements use the definition after the source changes.
-- @skip_result_check=true
INSERT INTO lifecycle_source VALUES ROW(3);
CREATE VIEW lifecycle_expanded_view AS SELECT id FROM lifecycle_report;

-- query 25
SELECT id FROM lifecycle_expanded_view ORDER BY id;

-- query 26
DESCRIBE OUTPUT (SELECT id + 1 AS next_id FROM lifecycle_report);

-- query 27
-- @skip_result_check=true
CREATE MATERIALIZED VIEW lifecycle_strict GRACE PERIOD INTERVAL '0' SECOND WHEN STALE FAIL AS SELECT id FROM lifecycle_source;
REFRESH MATERIALIZED VIEW lifecycle_strict;
CREATE VIEW lifecycle_strict_view AS SELECT id FROM lifecycle_strict;

-- query 28
DESCRIBE OUTPUT (SELECT id + 1 AS next_id FROM lifecycle_strict);

-- query 29
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR,2
INSERT INTO lifecycle_source VALUES ROW(4);
CREATE VIEW lifecycle_refused_view AS SELECT id FROM lifecycle_strict;

-- query 30
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
DESCRIBE OUTPUT (SELECT id + 1 AS next_id FROM lifecycle_strict);

-- query 31
SELECT table_name FROM ice_rest.information_schema.views
WHERE table_schema = '${case_db}' AND table_name LIKE 'lifecycle%'
ORDER BY table_name;

-- query 32
-- @skip_result_check=true
DROP VIEW lifecycle_stored_view;
DROP VIEW lifecycle_expanded_view;
DROP VIEW lifecycle_strict_view;
DROP MATERIALIZED VIEW lifecycle_strict;
DROP MATERIALIZED VIEW lifecycle_report;

-- query 33
SELECT count(*) AS public_views
FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = '${case_db}'
  AND name IN ('lifecycle_mv', 'lifecycle_report');

-- query 34
-- @cleanup=true
-- @skip_result_check=true
DROP VIEW IF EXISTS lifecycle_refused_view;
DROP VIEW IF EXISTS lifecycle_strict_view;
DROP VIEW IF EXISTS lifecycle_expanded_view;
DROP VIEW IF EXISTS lifecycle_stored_view;
DROP MATERIALIZED VIEW IF EXISTS lifecycle_strict;
DROP MATERIALIZED VIEW IF EXISTS lifecycle_report;
DROP MATERIALIZED VIEW IF EXISTS lifecycle_mv;
DROP TABLE IF EXISTS lifecycle_source;

-- query 35
-- @cleanup=true
-- @skip_result_check=true
shell: rm -f -- "${TMPDIR:-/tmp}/novarocks-lifecycle-storage-${uuid0}"
