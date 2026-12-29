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
-- Test Objective: strict-freshness lifecycle of the rewrite.
-- 1. Fresh after REFRESH -> rewrite hits.
-- 2. Writing to the base advances its snapshot past the MV's pinned snapshot
--    -> the candidate is stale -> no rewrite (the base result is still
--    correct).
-- 3. Re-REFRESH re-pins the current snapshot -> rewrite hits again.
--
-- Data is scaled like the hit case so the pre-aggregated MV is a cost win when
-- it is fresh (see mv_rewrite_hit_basic.sql for the rationale).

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
CREATE MATERIALIZED VIEW agg_mv AS SELECT region, day, COUNT(*) AS c, SUM(amount) AS s
FROM orders GROUP BY region, day;

-- query 8
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW agg_mv;

-- query 9
-- fresh after refresh -> hit
-- @skip_result_check=true
-- @explain_contains=rewritten with mv: agg_mv
SELECT region, SUM(amount) FROM orders GROUP BY region;

-- query 10
-- write to the base table -> snapshot advances -> candidate is stale
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES ROW(100001, 'east', 'd3', 6);

-- query 11
-- stale candidate -> no rewrite
-- @skip_result_check=true
-- @explain_not_contains=rewritten with mv
SELECT region, SUM(amount) FROM orders GROUP BY region;

-- query 12
-- results are still correct directly from the base table
SELECT region, SUM(amount) AS s FROM orders GROUP BY region ORDER BY region;

-- query 13
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW agg_mv;

-- query 14
-- hit restored after re-refresh
-- @skip_result_check=true
-- @explain_contains=rewritten with mv: agg_mv
SELECT region, SUM(amount) FROM orders GROUP BY region;

-- query 15
-- rewritten result equals the post-insert base result (cross-check vs query 12)
SELECT region, SUM(amount) AS s FROM orders GROUP BY region ORDER BY region;

-- query 16
-- The same MV can explicitly grant a window for using a valid older publication.
-- @skip_result_check=true
CREATE OR REPLACE MATERIALIZED VIEW agg_mv GRACE PERIOD INTERVAL '1' DAY AS
SELECT region, day, COUNT(*) AS c, SUM(amount) AS s
FROM orders GROUP BY region, day;
REFRESH MATERIALIZED VIEW agg_mv;

-- query 17
-- @skip_result_check=true
INSERT INTO orders VALUES ROW(100002, 'east', 'd3', 6);

-- query 18
-- @skip_result_check=true
-- @result_rows_where=total=5406
-- @result_rows_count=1
SELECT SUM(s) AS total FROM agg_mv;

-- query 19
-- @skip_result_check=true
-- @explain_contains=rewritten with mv: agg_mv
SELECT region, SUM(amount) AS s FROM orders GROUP BY region;

-- query 20
-- @skip_result_check=true
-- @result_rows_where=region=east
-- @result_rows_count=1
-- @result_rows_expect=s=1806
SELECT region, SUM(amount) AS s FROM orders GROUP BY region;

-- query 21
-- @skip_result_check=true
-- @result_rows_where=kind=total
-- @result_rows_count=1
-- @result_rows_expect=value=1812
SELECT 'total' AS kind, SUM(amount) AS value FROM orders WHERE region = 'east'
UNION ALL
SELECT 'detail' AS kind, amount AS value FROM orders WHERE id = 100002;

-- query 22
-- @skip_result_check=true
-- @result_rows_where=kind=detail
-- @result_rows_count=1
-- @result_rows_expect=value=6
SELECT 'total' AS kind, SUM(amount) AS value FROM orders WHERE region = 'east'
UNION ALL
SELECT 'detail' AS kind, amount AS value FROM orders WHERE id = 100002;

-- query 23
-- @skip_result_check=true
SET SESSION ice_rest.incremental_refresh_enabled = false;

-- query 24
-- @skip_result_check=true
-- @result_contains=MV refresh: FullReplace
-- @result_contains=Aggregate state write: Complete
-- @result_contains=Aggregate result publication: Replace
EXPLAIN REFRESH MATERIALIZED VIEW agg_mv;

-- query 25
-- @skip_result_check=true
-- @expect_update_count=7
REFRESH MATERIALIZED VIEW agg_mv;

-- query 26
-- @skip_result_check=true
-- @result_rows_where=region=east
-- @result_rows_count=1
-- @result_rows_expect=s=1812
SELECT region, SUM(amount) AS s FROM orders GROUP BY region;

-- query 27
-- @skip_result_check=true
-- @result_contains=MV refresh: FullReplace
-- @result_contains=Reason: IncrementalRefreshDisabled
-- @result_contains=Aggregate state write: Complete
EXPLAIN REFRESH MATERIALIZED VIEW agg_mv;

-- query 28
-- @skip_result_check=true
-- @expect_update_count=7
REFRESH MATERIALIZED VIEW agg_mv;

-- query 29
-- @skip_result_check=true
RESET SESSION ice_rest.incremental_refresh_enabled;

-- query 30
-- @skip_result_check=true
-- @result_contains=MV refresh: NoChange
EXPLAIN REFRESH MATERIALIZED VIEW agg_mv;

-- query 31
-- @skip_result_check=true
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW agg_mv;

-- query 32
-- @cleanup=true
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};
DROP MATERIALIZED VIEW IF EXISTS ns_${uuid0}.agg_mv;

-- query 33
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ice_rest.ns_${uuid0}.orders ;

-- query 34
-- @cleanup=true
-- @skip_result_check=true
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0};

-- query 35
-- @cleanup=true
-- @skip_result_check=true
