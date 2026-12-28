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
-- Test Objective:
-- Validate that adding an unrelated column to the base table is transparent:
-- the A11 contract guard sees all referenced fields intact and refresh succeeds.
-- The new column does not appear in the MV (schema was frozen at CREATE time).
--
-- The MV selects `id` and `amount`. Another engine adds `category` (unrelated).

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.base_${uuid0} (
  id INT NOT NULL,
  amount BIGINT
) WITH (format_version = 3);
INSERT INTO ice_rest.ns_${uuid0}.base_${uuid0} VALUES
  ROW(1, 100),
  ROW(2, 50),
  ROW(3, 200);

-- query 2
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};
CREATE MATERIALIZED VIEW mv_${uuid0} AS SELECT id, amount FROM base_${uuid0};

-- query 3
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW mv_${uuid0};

-- query 4
-- Initial MV state: all rows.
SELECT id, amount FROM mv_${uuid0} ORDER BY id;

-- query 5
-- External engine: ADD COLUMN `category` (unrelated to MV).
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
table_tool="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py"
python3 "$table_tool" '${iceberg_rest_uri}' 'ns_${uuid0}' 'base_${uuid0}' add-column category string

-- query 6
-- @skip_result_check=true
-- @result_rows_where=matched=1
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' AND name IN ('mv_${uuid0}')
  AND freshness = 'FRESH';

-- query 7
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.mv_${uuid0},publications=1,view=true,full-refreshes=1
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW mv_${uuid0};

-- query 8
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.base_${uuid0} (id, amount) VALUES ROW(4, 400);

-- query 9
-- Add unrelated column: refresh must succeed.
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW mv_${uuid0};

-- query 10
-- All 4 rows, only id and amount columns (new `category` column not in MV).
SELECT id, amount FROM mv_${uuid0} ORDER BY id;

-- query 11
-- @skip_result_check=true
CREATE TABLE positional (id INT, a INT, b INT) WITH (format_version = 3);
INSERT INTO positional VALUES (1, 1, 3);
CREATE MATERIALIZED VIEW positional_mv GRACE PERIOD INTERVAL '0' SECOND WHEN STALE FAIL AS
SELECT z FROM positional AS q(z,x,y) WHERE x < y;
REFRESH MATERIALIZED VIEW positional_mv;

-- query 12
-- @skip_result_check=true
CREATE MATERIALIZED VIEW inline_aliases GRACE PERIOD INTERVAL '0' SECOND AS SELECT z FROM positional AS q(z,x,y) WHERE x < y;
REFRESH MATERIALIZED VIEW inline_aliases;
ALTER TABLE positional ADD COLUMN extra INT;

-- query 13
-- @skip_result_check=true
-- @result_rows_where=matched=2
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' AND name IN ('positional_mv', 'inline_aliases')
  AND freshness = 'STALE';

-- query 14
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
SELECT * FROM positional_mv;

-- query 15
-- @expect_trino_error=INVALID_VIEW,USER_ERROR
SELECT * FROM inline_aliases;

-- query 16
-- @skip_result_check=true
-- @result_contains=MV refresh: InvalidDefinition
-- @mv_rest_document_graph=ns_${uuid0}.positional_mv,publications=1,view=true,full-refreshes=1
EXPLAIN REFRESH MATERIALIZED VIEW positional_mv;

-- query 17
-- @expect_trino_error=MISMATCHED_COLUMN_ALIASES,USER_ERROR
-- @mv_rest_document_graph=ns_${uuid0}.positional_mv,publications=1,view=true,full-refreshes=1
REFRESH MATERIALIZED VIEW positional_mv;

-- query 18
-- @skip_result_check=true
ALTER TABLE positional DROP COLUMN extra;

-- query 19
-- @skip_result_check=true
-- @result_rows_where=matched=2
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' AND name IN ('positional_mv', 'inline_aliases')
  AND freshness = 'FRESH';

-- query 20
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.positional_mv,publications=1,view=true,full-refreshes=1
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW positional_mv;

-- query 21
-- @skip_result_check=true
CREATE MATERIALIZED VIEW wildcard AS SELECT *, id + 1 AS extra FROM positional;
REFRESH MATERIALIZED VIEW wildcard;
ALTER TABLE positional ADD COLUMN extra INT;

-- query 22
-- @skip_result_check=true
-- @result_rows_where=matched=1
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' AND name IN ('wildcard')
  AND freshness = 'STALE';

-- query 23
-- @skip_result_check=true
-- @result_contains=MV refresh: InvalidDefinition
-- @mv_rest_document_graph=ns_${uuid0}.wildcard,publications=1,view=true,full-refreshes=1
EXPLAIN REFRESH MATERIALIZED VIEW wildcard;

-- query 24
-- @expect_trino_error=DUPLICATE_COLUMN_NAME,USER_ERROR
-- @mv_rest_document_graph=ns_${uuid0}.wildcard,publications=1,view=true,full-refreshes=1
REFRESH MATERIALIZED VIEW wildcard;

-- query 25
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS positional_mv;
DROP MATERIALIZED VIEW IF EXISTS inline_aliases;
DROP MATERIALIZED VIEW IF EXISTS wildcard;
DROP TABLE IF EXISTS positional;
DROP MATERIALIZED VIEW mv_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.base_${uuid0} ;
DROP SCHEMA ice_rest.ns_${uuid0};
