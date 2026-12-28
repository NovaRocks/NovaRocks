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
-- Validate that reordering base columns is transparent: field ids remain unchanged,
-- so the A11 contract guard passes and incremental refresh succeeds.
-- Iceberg tracks columns by field id, not by position, so reordering is safe.
--
-- The MV selects `id`, `region`, `amount`. Another engine moves `amount` FIRST.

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
CREATE MATERIALIZED VIEW mv_${uuid0} AS SELECT id, region, amount FROM base_${uuid0};

-- query 3
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW mv_${uuid0};

-- query 4
-- Initial MV state.
SELECT id, region, amount FROM mv_${uuid0} ORDER BY id;

-- query 5
-- External engine: reorder columns by moving `amount` FIRST (field ids unchanged).
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
table_tool="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py"
python3 "$table_tool" '${iceberg_rest_uri}' 'ns_${uuid0}' 'base_${uuid0}' move-first amount

-- query 6
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.base_${uuid0} (id, region, amount)
VALUES ROW(4, 'US', 400);

-- query 7
-- Column reorder: field ids unchanged, refresh must succeed.
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW mv_${uuid0};

-- query 8
-- All 4 rows, MV output column order unchanged (id, region, amount).
SELECT id, region, amount FROM mv_${uuid0} ORDER BY id;

-- query 9
-- @skip_result_check=true
CREATE TABLE orders (id INT, region VARCHAR, amount BIGINT) WITH (format_version = 3);
INSERT INTO orders VALUES (1, 'east', 10), (2, 'east', 20);

-- query 10
-- @skip_result_check=true
CREATE MATERIALIZED VIEW daily GRACE PERIOD INTERVAL '0' SECOND WHEN STALE FAIL AS SELECT region, count(*) AS n FROM orders WHERE amount > 0 GROUP BY region;
REFRESH MATERIALIZED VIEW daily;

-- query 11
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
table_tool="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py"
python3 "$table_tool" '${iceberg_rest_uri}' 'ns_${uuid0}' orders move-first amount

-- query 12
-- @skip_result_check=true
-- @result_rows_where=matched=1
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' AND name IN ('daily')
  AND freshness = 'FRESH';

-- query 13
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.daily,publications=1,view=true,full-refreshes=1
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW daily;

-- query 14
-- @skip_result_check=true
INSERT INTO orders (id, region, amount) VALUES (3, 'east', 30);

-- query 15
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.daily,publications=2,view=true,full-refreshes=2
REFRESH MATERIALIZED VIEW daily;

-- query 16
-- @skip_result_check=true
-- @result_rows_where=region=east
-- @result_rows_expect=n=3
-- @result_rows_count=1
SELECT region, n FROM daily;

-- query 17
-- @skip_result_check=true
INSERT INTO orders (id, region, amount) VALUES (4, 'east', 40);
SET SESSION "ice_rest".incremental_refresh_enabled = false;

-- query 18
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.daily,publications=3,view=true,full-refreshes=3,full-refresh-last=true
REFRESH MATERIALIZED VIEW daily;

-- query 19
-- @skip_result_check=true
-- @result_rows_where=region=east
-- @result_rows_expect=n=4
-- @result_rows_count=1
SELECT region, n FROM daily;

-- query 20
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.daily,publications=4,view=true,full-refreshes=4,full-refresh-last=true
-- @expect_update_count=1
REFRESH MATERIALIZED VIEW daily;

-- query 21
-- @skip_result_check=true
RESET SESSION "ice_rest".incremental_refresh_enabled;

-- query 22
-- @skip_result_check=true
CREATE TABLE positional (id INT, a INT, b INT) WITH (format_version = 3);
INSERT INTO positional VALUES (1, 1, 3);
CREATE MATERIALIZED VIEW positional_mv GRACE PERIOD INTERVAL '0' SECOND WHEN STALE FAIL AS
SELECT z FROM positional AS q(z,x,y) WHERE x < y;
REFRESH MATERIALIZED VIEW positional_mv;

-- query 23
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
table_tool="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py"
python3 "$table_tool" '${iceberg_rest_uri}' 'ns_${uuid0}' positional move-first b
python3 "$table_tool" '${iceberg_rest_uri}' 'ns_${uuid0}' positional move-first id

-- query 24
-- @skip_result_check=true
-- @result_rows_where=matched=1
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' AND name IN ('positional_mv')
  AND freshness = 'STALE';

-- query 25
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
SELECT * FROM positional_mv;

-- query 26
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.positional_mv,publications=2,view=true,full-refreshes=2,binding-changes=1
REFRESH MATERIALIZED VIEW positional_mv;

-- query 27
-- @skip_result_check=true
-- @result_rows_where=n=0
-- @result_rows_count=1
SELECT count(*) AS n FROM positional_mv;

-- query 28
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS daily;
DROP MATERIALIZED VIEW IF EXISTS positional_mv;
DROP TABLE IF EXISTS positional;
DROP TABLE IF EXISTS orders;
DROP MATERIALIZED VIEW mv_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.base_${uuid0} ;
DROP SCHEMA ice_rest.ns_${uuid0};
