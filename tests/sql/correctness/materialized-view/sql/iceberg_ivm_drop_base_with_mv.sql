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

-- @order_sensitive=true
-- DDL uses the current catalog. Each MV continues to use its saved definition
-- and publication when the affected relation is read, rewritten, or refreshed.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.drop_missing_${uuid0};
USE ice_rest.drop_missing_${uuid0};
CREATE TABLE orders (id BIGINT NOT NULL, region VARCHAR, amount BIGINT) WITH (format_version = 3);
CREATE TABLE orders_without_mv (id BIGINT NOT NULL, region VARCHAR, amount BIGINT) WITH (format_version = 3);
INSERT INTO orders VALUES ROW(1, 'east', 10), ROW(2, 'west', 20);
INSERT INTO orders_without_mv VALUES ROW(1, 'east', 10), ROW(2, 'west', 20);
CREATE MATERIALIZED VIEW missing_inline GRACE PERIOD INTERVAL '0' SECOND WHEN STALE INLINE
AS SELECT id, region, amount FROM orders;
CREATE MATERIALIZED VIEW missing_fail GRACE PERIOD INTERVAL '0' SECOND WHEN STALE FAIL
AS SELECT id, region, amount FROM orders;
REFRESH MATERIALIZED VIEW missing_inline;
REFRESH MATERIALIZED VIEW missing_fail;

-- query 2
SELECT id, region, amount FROM missing_inline ORDER BY id;

-- query 3
-- @result_contains=MV_SOURCE_DDL_RECEIPT
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_source_ddl_receipts.py" missing before '${iceberg_rest_uri}' 'drop_missing_${uuid0}'

-- query 4
-- @skip_result_check=true
DROP TABLE orders;
DROP TABLE orders_without_mv;

-- query 5
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
SELECT id, region, amount FROM missing_fail;

-- query 6
-- @expect_trino_error=INVALID_VIEW,USER_ERROR
-- @expect_error=[sql.analyze.invalid_view] Failed analyzing stored view 'ice_rest.drop_missing_${uuid0}.missing_inline': catalog relation 'orders' is missing: unknown table: drop_missing_${uuid0}.orders
SELECT id, region, amount FROM missing_inline;

-- query 7
-- @expect_trino_error=TABLE_NOT_FOUND,USER_ERROR
-- @expect_error=[sql.analyze.unknown_table] Failed analyzing stored view 'ice_rest.drop_missing_${uuid0}.missing_fail': sql.analyze.unknown_table at 1:32: catalog relation 'orders' is missing: unknown table: drop_missing_${uuid0}.orders
REFRESH MATERIALIZED VIEW missing_fail;

-- query 8
-- @result_contains=MV_SOURCE_DDL_RECEIPT
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_source_ddl_receipts.py" missing after '${iceberg_rest_uri}' 'drop_missing_${uuid0}'

-- query 9
-- Use an exact decimal input for the rollup. Checked BIGINT partial sums cannot be reassociated.
-- @skip_result_check=true
CREATE SCHEMA ice_rest.drop_rewrite_${uuid0};
USE ice_rest.drop_rewrite_${uuid0};
CREATE TABLE orders (id BIGINT NOT NULL, region VARCHAR, day VARCHAR, amount DECIMAL(20,0))
WITH (format_version = 3);
INSERT INTO orders
SELECT number,
       CASE WHEN number % 3 = 0 THEN 'east' WHEN number % 3 = 1 THEN 'west' ELSE 'north' END,
       CASE WHEN number % 2 = 0 THEN 'd1' ELSE 'd2' END,
       CAST(number % 10 AS DECIMAL(20,0))
FROM TABLE(sequence(1, 1200)) t(number);
CREATE MATERIALIZED VIEW agg_mv AS
SELECT region, day, COUNT(*) AS c, SUM(amount) AS s FROM orders GROUP BY region, day;
REFRESH MATERIALIZED VIEW agg_mv;
SET SESSION novarocks_enable_materialized_view_rewrite = true;

-- query 10
-- @order_sensitive=false
-- @explain_contains=rewritten with mv: agg_mv
SELECT region, SUM(amount) AS s FROM orders GROUP BY region;

-- query 11
-- @result_contains=MV_SOURCE_DDL_RECEIPT
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_source_ddl_receipts.py" rewrite before '${iceberg_rest_uri}' 'drop_rewrite_${uuid0}'

-- query 12
-- @skip_result_check=true
DROP TABLE orders;
CREATE TABLE orders (id BIGINT NOT NULL, region VARCHAR, day VARCHAR, amount DECIMAL(20,0))
WITH (format_version = 3);
INSERT INTO orders
SELECT number,
       CASE WHEN number % 3 = 0 THEN 'east' WHEN number % 3 = 1 THEN 'west' ELSE 'north' END,
       CASE WHEN number % 2 = 0 THEN 'd1' ELSE 'd2' END,
       CAST(number % 10 + 100 AS DECIMAL(20,0))
FROM TABLE(sequence(1, 1200)) t(number);
SET SESSION novarocks_enable_materialized_view_rewrite = false;

-- query 13
-- @order_sensitive=false
SELECT region, SUM(amount) AS s FROM orders GROUP BY region;

-- query 14
-- @skip_result_check=true
SET SESSION novarocks_enable_materialized_view_rewrite = true;

-- query 15
-- @order_sensitive=false
-- @explain_not_contains=rewritten with mv: agg_mv
SELECT region, SUM(amount) AS s FROM orders GROUP BY region;

-- query 16
-- @result_contains=MV_SOURCE_DDL_RECEIPT
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_source_ddl_receipts.py" rewrite after '${iceberg_rest_uri}' 'drop_rewrite_${uuid0}'

-- query 17
-- @skip_result_check=true
CREATE SCHEMA ice_rest.drop_columns_${uuid0};
USE ice_rest.drop_columns_${uuid0};
CREATE TABLE orders (id BIGINT NOT NULL, region VARCHAR, amount BIGINT) WITH (format_version = 3);
CREATE TABLE orders_without_mv (id BIGINT NOT NULL, region VARCHAR, amount BIGINT) WITH (format_version = 3);
INSERT INTO orders VALUES ROW(1, 'east', 10), ROW(2, 'west', 20);
INSERT INTO orders_without_mv VALUES ROW(1, 'east', 10), ROW(2, 'west', 20);
CREATE MATERIALIZED VIEW columns_inline GRACE PERIOD INTERVAL '0' SECOND WHEN STALE INLINE
AS SELECT id, region, amount FROM orders;
CREATE MATERIALIZED VIEW columns_fail GRACE PERIOD INTERVAL '0' SECOND WHEN STALE FAIL
AS SELECT id, region, amount FROM orders;
REFRESH MATERIALIZED VIEW columns_inline;
REFRESH MATERIALIZED VIEW columns_fail;

-- query 18
SELECT id, region, amount FROM columns_inline ORDER BY id;

-- query 19
-- @result_contains=MV_SOURCE_DDL_RECEIPT
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_source_ddl_receipts.py" columns before '${iceberg_rest_uri}' 'drop_columns_${uuid0}'

-- query 20
-- @skip_result_check=true
ALTER TABLE orders DROP COLUMN region;
ALTER TABLE orders_without_mv DROP COLUMN region;

-- query 21
-- The retained result publication still names the old bound field. The current
-- schema cannot bind the original SELECT even if the data snapshot is unchanged.
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
SELECT id, region, amount FROM columns_fail;

-- query 22
-- @expect_trino_error=INVALID_VIEW,USER_ERROR
-- @expect_error=[sql.analyze.invalid_view] Failed analyzing stored view 'ice_rest.drop_columns_${uuid0}.columns_inline': Column 'region' cannot be resolved.
SELECT id, region, amount FROM columns_inline;

-- query 23
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
-- @expect_error=[sql.analyze.unknown_column] Failed analyzing stored view 'ice_rest.drop_columns_${uuid0}.columns_fail': sql.analyze.unknown_column at 1:12: Column 'region' cannot be resolved.
REFRESH MATERIALIZED VIEW columns_fail;

-- query 24
-- @result_contains=MV_SOURCE_DDL_RECEIPT
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_source_ddl_receipts.py" columns after '${iceberg_rest_uri}' 'drop_columns_${uuid0}'

-- query 25
SELECT id, amount FROM orders ORDER BY id;

-- query 26
-- @skip_result_check=true
CREATE SCHEMA ice_rest.drop_table_only_${uuid0};
CREATE TABLE ice_rest.drop_table_only_${uuid0}.member (id BIGINT) WITH (format_version = 3);
CREATE SCHEMA ice_rest.drop_view_only_${uuid0};
CREATE VIEW ice_rest.drop_view_only_${uuid0}.v AS SELECT CAST(1 AS BIGINT) AS id;
CREATE SCHEMA ice_rest.drop_empty_${uuid0};

-- query 27
-- @expect_trino_error=SCHEMA_NOT_EMPTY,USER_ERROR
-- @expect_error=Cannot drop non-empty schema 'drop_table_only_${uuid0}'
DROP SCHEMA ice_rest.drop_table_only_${uuid0};

-- query 28
-- @expect_trino_error=SCHEMA_NOT_EMPTY,USER_ERROR
-- @expect_error=Cannot drop non-empty schema 'drop_table_only_${uuid0}'
DROP SCHEMA ice_rest.drop_table_only_${uuid0} RESTRICT;

-- query 29
-- @expect_trino_error=SCHEMA_NOT_EMPTY,USER_ERROR
-- @expect_error=Cannot drop non-empty schema 'drop_view_only_${uuid0}'
DROP SCHEMA ice_rest.drop_view_only_${uuid0};

-- query 30
-- @expect_trino_error=SCHEMA_NOT_EMPTY,USER_ERROR
-- @expect_error=Cannot drop non-empty schema 'drop_view_only_${uuid0}'
DROP SCHEMA ice_rest.drop_view_only_${uuid0} RESTRICT;

-- query 31
-- @skip_result_check=true
DROP SCHEMA ice_rest.drop_empty_${uuid0};
CREATE SCHEMA ice_rest.drop_empty_${uuid0};
DROP SCHEMA ice_rest.drop_empty_${uuid0} RESTRICT;
DROP TABLE ice_rest.drop_table_only_${uuid0}.member;
DROP SCHEMA ice_rest.drop_table_only_${uuid0};
DROP VIEW ice_rest.drop_view_only_${uuid0}.v;
DROP SCHEMA ice_rest.drop_view_only_${uuid0} RESTRICT;

-- query 32
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS ice_rest.drop_missing_${uuid0}.missing_inline;
DROP MATERIALIZED VIEW IF EXISTS ice_rest.drop_missing_${uuid0}.missing_fail;
DROP TABLE IF EXISTS ice_rest.drop_missing_${uuid0}.orders;
DROP TABLE IF EXISTS ice_rest.drop_missing_${uuid0}.orders_without_mv;
DROP SCHEMA IF EXISTS ice_rest.drop_missing_${uuid0};
DROP MATERIALIZED VIEW IF EXISTS ice_rest.drop_rewrite_${uuid0}.agg_mv;
DROP TABLE IF EXISTS ice_rest.drop_rewrite_${uuid0}.orders;
DROP SCHEMA IF EXISTS ice_rest.drop_rewrite_${uuid0};
DROP MATERIALIZED VIEW IF EXISTS ice_rest.drop_columns_${uuid0}.columns_inline;
DROP MATERIALIZED VIEW IF EXISTS ice_rest.drop_columns_${uuid0}.columns_fail;
DROP TABLE IF EXISTS ice_rest.drop_columns_${uuid0}.orders;
DROP TABLE IF EXISTS ice_rest.drop_columns_${uuid0}.orders_without_mv;
DROP SCHEMA IF EXISTS ice_rest.drop_columns_${uuid0};
DROP SCHEMA IF EXISTS ice_rest.drop_table_only_${uuid0} CASCADE;
DROP SCHEMA IF EXISTS ice_rest.drop_view_only_${uuid0} CASCADE;
DROP SCHEMA IF EXISTS ice_rest.drop_empty_${uuid0};
