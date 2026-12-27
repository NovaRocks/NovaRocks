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

-- query 1
-- @skip_result_check=true
SET SESSION novarocks_enable_materialized_view_rewrite = false;
CREATE TABLE recent_orders (order_id BIGINT, customer_id BIGINT) WITH (format_version = 2);
CREATE TABLE customers (id BIGINT, customer_name VARCHAR) WITH (format_version = 3);
INSERT INTO recent_orders VALUES (1,1),(2,2),(3,1);
CREATE MATERIALIZED VIEW top_orders AS
WITH joined AS (
    SELECT o.order_id, c.customer_name FROM recent_orders o
    LEFT JOIN customers c ON c.id = o.customer_id
)
SELECT order_id, customer_name FROM joined ORDER BY order_id DESC FETCH FIRST 2 ROWS ONLY;
REFRESH MATERIALIZED VIEW top_orders;

-- query 2
SELECT order_id, customer_name FROM top_orders ORDER BY order_id DESC;

-- query 3
-- @skip_result_check=true
INSERT INTO customers VALUES (1,'Li');
REFRESH MATERIALIZED VIEW top_orders;

-- query 4
SELECT order_id, customer_name FROM top_orders ORDER BY order_id DESC;

-- query 5
-- @skip_result_check=true
INSERT INTO recent_orders VALUES (4,1);
REFRESH MATERIALIZED VIEW top_orders;

-- query 6
SELECT order_id, customer_name FROM top_orders ORDER BY order_id DESC;

-- query 7
-- @skip_result_check=true
CREATE MATERIALIZED VIEW one_value AS SELECT 1 AS k;
REFRESH MATERIALIZED VIEW one_value;

-- query 8
SELECT k FROM one_value ORDER BY k;

-- query 9
-- @skip_result_check=true
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW one_value;

-- query 10
-- @skip_result_check=true
CREATE MATERIALIZED VIEW constant_rows AS SELECT k FROM (VALUES 2, 2, 3) AS t(k);
REFRESH MATERIALIZED VIEW constant_rows;

-- query 11
SELECT k FROM constant_rows ORDER BY k;

-- query 12
-- @skip_result_check=true
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW constant_rows;

-- query 13
-- @skip_result_check=true
CREATE MATERIALIZED VIEW sequence_rows AS SELECT k FROM TABLE(sequence(0, 10 - 7)) AS t(k);
REFRESH MATERIALIZED VIEW sequence_rows;

-- query 14
SELECT k FROM sequence_rows ORDER BY k;

-- query 15
-- @skip_result_check=true
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW sequence_rows;

-- query 16
-- @skip_result_check=true
CREATE MATERIALIZED VIEW ranked_rows AS SELECT row_number() OVER (ORDER BY order_id) AS k FROM recent_orders ORDER BY order_id OFFSET 1 ROW FETCH FIRST 2 ROWS ONLY;
REFRESH MATERIALIZED VIEW ranked_rows;

-- query 17
SELECT k FROM ranked_rows ORDER BY k;

-- query 18
-- @skip_result_check=true
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW ranked_rows;

-- query 19
-- @skip_result_check=true
CREATE MATERIALIZED VIEW no_rows AS SELECT order_id AS k FROM recent_orders LIMIT 0;
REFRESH MATERIALIZED VIEW no_rows;

-- query 20
SELECT k FROM no_rows ORDER BY k;

-- query 21
-- @skip_result_check=true
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW no_rows;

-- query 22
-- @skip_result_check=true
CREATE MATERIALIZED VIEW complete_deps AS
WITH unused AS (SELECT id FROM customers)
SELECT order_id FROM recent_orders;
REFRESH MATERIALIZED VIEW complete_deps;
INSERT INTO customers VALUES (2,'Lu');

-- query 23
SELECT freshness FROM system.metadata.materialized_views WHERE catalog_name = 'ice_rest' AND schema_name = '${case_db}' AND name = 'complete_deps';

-- query 24
-- @skip_result_check=true
-- @expect_update_count=4
REFRESH MATERIALIZED VIEW complete_deps;

-- query 25
SELECT order_id FROM complete_deps ORDER BY order_id;

-- query 26
-- @skip_result_check=true
CREATE TABLE samples (v BIGINT) WITH (format_version = 2);
CREATE MATERIALIZED VIEW empty_agg AS SELECT count(*) AS n, sum(v) AS total FROM samples;
REFRESH MATERIALIZED VIEW empty_agg;

-- query 27
SELECT n, total FROM empty_agg;

-- query 28
-- @skip_result_check=true
INSERT INTO samples VALUES 5;
REFRESH MATERIALIZED VIEW empty_agg;

-- query 29
SELECT n, total FROM empty_agg;

-- query 30
-- @skip_result_check=true
ALTER MATERIALIZED VIEW top_orders SET PROPERTIES partitioning = ARRAY['bucket(order_id, 4)'];

-- query 31
SELECT order_id, customer_name FROM top_orders ORDER BY order_id DESC;

-- query 32
-- @skip_result_check=true
CREATE MATERIALIZED VIEW all_samples AS TABLE samples;
REFRESH MATERIALIZED VIEW all_samples;

-- query 33
SELECT v FROM all_samples;

-- query 34
-- @skip_result_check=true
INSERT INTO samples VALUES 6;
REFRESH MATERIALIZED VIEW all_samples;

-- query 35
SELECT v FROM all_samples ORDER BY v;

-- query 36
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS top_orders;
DROP MATERIALIZED VIEW IF EXISTS all_samples;
DROP MATERIALIZED VIEW IF EXISTS empty_agg;
DROP MATERIALIZED VIEW IF EXISTS complete_deps;
DROP MATERIALIZED VIEW IF EXISTS one_value;
DROP MATERIALIZED VIEW IF EXISTS constant_rows;
DROP MATERIALIZED VIEW IF EXISTS sequence_rows;
DROP MATERIALIZED VIEW IF EXISTS ranked_rows;
DROP MATERIALIZED VIEW IF EXISTS no_rows;
DROP TABLE IF EXISTS recent_orders;
DROP TABLE IF EXISTS customers;
DROP TABLE IF EXISTS samples;
RESET SESSION novarocks_enable_materialized_view_rewrite;
