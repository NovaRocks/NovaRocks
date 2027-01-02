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
-- Check MV rejection cases and compare DISTINCT on covered and missing keys.
-- The day key survives grouping by region and day. The id key is lost.
-- 1. AVG rollup is not in the supported aggregate white-list.
-- 2. COUNT(DISTINCT id) needs the original ids.
-- 3. The query references a column (id) the MV does not expose.
-- 4. A compensation predicate lands on a non-group-by column (amount).
-- 5. A WHERE-scoped MV does not contain the (unfiltered) query range.
--
-- Data is scaled like the hit case so that, where a rewrite WOULD be valid, it
-- would also be cost-favourable; misses here are due to rule rejection, not
-- cost. (See mv_rewrite_hit_basic.sql for the scale rationale.)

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
  amount BIGINT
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
-- @skip_trino=Trino does not support materialized views in a REST catalog.
-- @skip_result_check=true
CREATE MATERIALIZED VIEW agg_mv AS SELECT region, day, COUNT(*) AS c, SUM(amount) AS s
FROM orders GROUP BY region, day;

-- query 8
-- @skip_trino=Trino does not support materialized views in a REST catalog.
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW agg_mv;

-- query 9
-- AVG rollup is not supported -> no rewrite
-- @skip_result_check=true
-- @explain_not_contains=rewritten with mv
SELECT region, AVG(amount) FROM orders GROUP BY region;

-- query 10
-- The lower grouping can read either the view or the base table.
SELECT region, COUNT(DISTINCT day) AS n FROM orders GROUP BY region ORDER BY region;

-- query 11
WITH SESSION novarocks_enable_materialized_view_rewrite = false
SELECT region, COUNT(DISTINCT day) AS n FROM orders GROUP BY region ORDER BY region;

-- query 12
-- The view cannot supply the distinct ids.
-- @explain_not_contains=rewritten with mv
SELECT region, COUNT(DISTINCT id) AS n FROM orders GROUP BY region ORDER BY region;

-- query 13
-- MV does not expose the id column -> no rewrite
-- @skip_result_check=true
-- @explain_not_contains=rewritten with mv
SELECT id FROM orders;

-- query 14
-- compensation predicate on a non-group-by column (amount) -> no rewrite
-- @skip_result_check=true
-- @explain_not_contains=rewritten with mv
SELECT region, SUM(amount) FROM orders WHERE amount > 5 GROUP BY region;

-- query 15
-- @skip_trino=Trino does not support materialized views in a REST catalog.
-- @skip_result_check=true
CREATE MATERIALIZED VIEW agg_mv_d1 AS SELECT region, day, COUNT(*) AS c, SUM(amount) AS s
FROM orders WHERE day = 'd1' GROUP BY region, day;

-- query 16
-- @skip_trino=Trino does not support materialized views in a REST catalog.
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW agg_mv_d1;

-- query 17
-- the WHERE-scoped MV (day='d1') does not contain the unfiltered query range;
-- the unrestricted agg_mv is still a valid hit, so assert only that the
-- restricted MV is NOT the chosen target.
-- @skip_result_check=true
-- @explain_not_contains=rewritten with mv: agg_mv_d1
SELECT region, day, SUM(amount) FROM orders GROUP BY region, day;

-- query 18
-- @skip_trino=Trino does not support materialized views in a REST catalog.
-- @cleanup=true
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};
DROP MATERIALIZED VIEW IF EXISTS ns_${uuid0}.agg_mv_d1;

-- query 19
-- @skip_trino=Trino does not support materialized views in a REST catalog.
-- @cleanup=true
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};
DROP MATERIALIZED VIEW IF EXISTS ns_${uuid0}.agg_mv;

-- query 20
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ice_rest.ns_${uuid0}.orders ;

-- query 21
-- @cleanup=true
-- @skip_result_check=true
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0};

-- query 22
-- @cleanup=true
-- @skip_result_check=true
