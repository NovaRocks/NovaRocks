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
-- Validate that dropping a base column NOT referenced by the MV is transparent:
-- the A11 contract guard sees no referenced-field change and refresh succeeds.
--
-- The MV selects only `id` and `amount`. Another engine drops `region` (not in MV).

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.base_${uuid0} (
  id INT NOT NULL,
  region VARCHAR,
  amount BIGINT
) WITH (format_version = 3);
INSERT INTO ice_rest.ns_${uuid0}.base_${uuid0} VALUES
  ROW(1, 'US', 100),
  ROW(2, 'EU', 50),
  ROW(3, 'AP', 300);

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
-- External engine: DROP COLUMN `region` (NOT referenced by the MV).
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
table_tool="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py"
python3 "$table_tool" '${iceberg_rest_uri}' 'ns_${uuid0}' 'base_${uuid0}' drop-column region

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
-- After DROP COLUMN region, base table has only (id, amount).
-- Use explicit column list to avoid session schema cache issues.
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.base_${uuid0} (id, amount) VALUES ROW(4, 400);

-- query 9
-- Unreferenced drop: refresh must succeed.
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW mv_${uuid0};

-- query 10
-- All 4 rows should appear.
SELECT id, amount FROM mv_${uuid0} ORDER BY id;

-- query 11
-- @skip_result_check=true
CREATE TABLE grouped_source (unused INT, k VARCHAR) WITH (format_version = 3);
INSERT INTO grouped_source VALUES (1, 'east'), (2, 'east');
CREATE MATERIALIZED VIEW grouped_mv AS SELECT k, count(*) AS n FROM grouped_source GROUP BY k;
REFRESH MATERIALIZED VIEW grouped_mv;

-- query 12
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
table_tool="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py"
python3 "$table_tool" '${iceberg_rest_uri}' 'ns_${uuid0}' grouped_source drop-column unused

-- query 13
-- @skip_result_check=true
-- @result_rows_where=matched=1
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' AND name IN ('grouped_mv')
  AND freshness = 'FRESH';

-- query 14
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.grouped_mv,publications=1,view=true,full-refreshes=1
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW grouped_mv;

-- query 15
-- @skip_result_check=true
INSERT INTO grouped_source (k) VALUES ('east');

-- query 16
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.grouped_mv,publications=2,view=true,full-refreshes=2
REFRESH MATERIALIZED VIEW grouped_mv;

-- query 17
-- @skip_result_check=true
-- @result_rows_where=k=east
-- @result_rows_expect=n=3
-- @result_rows_count=1
SELECT k, n FROM grouped_mv;

-- query 18
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS grouped_mv;
DROP TABLE IF EXISTS grouped_source;
DROP MATERIALIZED VIEW mv_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.base_${uuid0} ;
DROP SCHEMA ice_rest.ns_${uuid0};
