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
-- Test Objective:
-- 1. Group-by subset rollup: SUM/COUNT(*) re-aggregated from the MV.
-- 2. Predicate compensation on a group key: tighter query range still hits
--    with a Filter over the MV scan.
-- 3. Scalar COUNT rollup over an empty compensation result returns 0, not NULL.
--
-- Data scale note: the base table is populated to a few thousand rows via
-- generate_series so the pre-aggregated MV (a handful of group rows) is a
-- genuine, robust cost win for the CBO. With only a few base rows the cost
-- model legitimately prefers the base scan (predicate pushdown makes it
-- cheaper than scanning the un-filtered MV), and the cost-based MvRewrite
-- alternative would lose even though it is correctly injected. The rewrite is
-- cost-based (a Cascades transformation, like StarRocks), not forced.

-- Use an exact decimal input for reversible SUM and rollup. Checked BIGINT partial sums cannot be reassociated.
-- query 1
-- @skip_result_check=true

-- query 2
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};

-- query 3
-- @skip_result_check=true
CREATE TABLE ice_rest.ns_${uuid0}.orders (
  id BIGINT NOT NULL,
  region VARCHAR,
  day VARCHAR,
  amount DECIMAL(20,0)
) WITH (format_version = 3);

-- query 4
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.orders
SELECT
  number AS id,
  CASE WHEN number % 3 = 0 THEN 'east' WHEN number % 3 = 1 THEN 'west' ELSE 'north' END AS region,
  CASE WHEN number % 2 = 0 THEN 'd1' ELSE 'd2' END AS day,
  CAST(number % 10 AS BIGINT) AS amount
FROM TABLE(sequence(1, 1200)) t(number);

-- query 5
-- @skip_result_check=true

-- query 6
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};

-- query 7
-- @skip_result_check=true
CREATE MATERIALIZED VIEW agg_mv AS SELECT region, day, COUNT(*) AS c, SUM(amount) AS s, SUM(id) AS id_sum
FROM orders GROUP BY region, day;

-- query 8
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW agg_mv;

-- query 9
-- group-by subset rollup hits the MV
-- @skip_result_check=true
-- @explain_contains=rewritten with mv: agg_mv
SELECT region, SUM(amount), COUNT(*) FROM orders GROUP BY region;

-- query 10
SELECT region, SUM(amount) AS s, COUNT(*) AS c FROM orders GROUP BY region ORDER BY region;

-- query 11
-- group-by equal + compensation predicate on a group key
-- @skip_result_check=true
-- @explain_contains=rewritten with mv: agg_mv
SELECT region, day, SUM(amount) FROM orders WHERE region = 'east' GROUP BY region, day;

-- query 12
SELECT region, day, SUM(amount) AS s FROM orders WHERE region = 'east' GROUP BY region, day ORDER BY day;

-- query 13
-- scalar COUNT rollup with empty matching groups must return 0
-- @skip_result_check=true
-- @explain_contains=rewritten with mv: agg_mv
SELECT COUNT(*) FROM orders WHERE region = 'nosuch';

-- query 14
SELECT COUNT(*) AS c FROM orders WHERE region = 'nosuch';

-- query 15
-- @skip_result_check=true
CREATE TABLE empty_t (k BIGINT) WITH (format_version = 3);

-- query 16
-- @skip_result_check=true
CREATE MATERIALIZED VIEW empty_count AS SELECT count(*) AS n FROM empty_t;

-- query 17
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW empty_count;

-- query 18
-- @explain_contains=rewritten with mv: empty_count
SELECT count(*) AS n FROM empty_t;

-- query 19
-- @skip_result_check=true
SET SESSION novarocks_enable_materialized_view_rewrite = true;

-- query 20
-- @explain_not_contains=rewritten with mv: empty_count
SELECT count(*) AS n FROM empty_t WHERE k = 1;

-- query 21
-- @explain_not_contains=rewritten with mv: empty_count
SELECT count(*) AS n FROM empty_t WHERE FALSE;

-- query 22
-- @explain_not_contains=rewritten with mv: empty_count
SELECT count(*) AS n FROM empty_t WHERE 1 / 0 > 0;

-- query 23
-- @skip_result_check=true
SET SESSION novarocks_enable_materialized_view_rewrite = false;

-- query 24
-- @explain_not_contains=rewritten with mv: empty_count
SELECT count(*) AS n FROM empty_t WHERE k = 1;

-- query 25
-- @explain_not_contains=rewritten with mv: empty_count
SELECT count(*) AS n FROM empty_t WHERE FALSE;

-- query 26
-- @explain_not_contains=rewritten with mv: empty_count
SELECT count(*) AS n FROM empty_t WHERE 1 / 0 > 0;

-- query 27
-- @skip_result_check=true
SET SESSION novarocks_enable_materialized_view_rewrite = true;

-- query 28
-- The stored BIGINT result has the requested grouping keys.
-- @skip_result_check=true
-- @explain_contains=rewritten with mv: agg_mv
SELECT region, day, SUM(id) FROM orders GROUP BY region, day;

-- query 29
-- Combining BIGINT subtotals could change which input first overflows.
-- @skip_result_check=true
-- @explain_not_contains=rewritten with mv
SELECT region, SUM(id) FROM orders GROUP BY region;

-- query 30
-- @cleanup=true
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};
DROP MATERIALIZED VIEW IF EXISTS empty_count;
DROP TABLE IF EXISTS empty_t;
DROP MATERIALIZED VIEW IF EXISTS ns_${uuid0}.agg_mv;

-- query 31
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ice_rest.ns_${uuid0}.orders ;

-- query 32
-- @cleanup=true
-- @skip_result_check=true
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0};

-- query 33
-- @cleanup=true
-- @skip_result_check=true
