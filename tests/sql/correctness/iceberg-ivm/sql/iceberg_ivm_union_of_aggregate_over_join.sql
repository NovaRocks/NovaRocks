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
-- Test Point: Iceberg UNION ALL of aggregate-over-join branches (composed
-- branch-union aggregate) creates and refreshes incrementally when every
-- branch shares the same base set + join structure (homogeneous-base case).
-- Method: Two base tables (fact/dim). The MV is a UNION ALL of two aggregate-
-- over-join branches that share the same fact JOIN dim and GROUP BY d.region,
-- differing only by the SUM input (SUM(f.amount) vs SUM(d.amount)) so the two
-- branches stay homogeneous (same bases, same inner equi-join, same group key,
-- same aggregate arity). Each branch is an aggregate OVER A JOIN, so the
-- per-branch delta runs through the join-aggregate delta rewrite under a
-- branch scope. Initial REFRESH populates the MV; cross-check via full
-- recompute. Mutate both bases (INSERT + DELETE); REFRESH again; cross-check
-- again (exercises the composed incremental delta path).
-- Scope: Independent private state groups per aggregate branch,
-- with a composed JOIN delta when the incremental strategy is selected.
-- Note: branches are differentiated by aggregate input, NOT by a WHERE filter:
-- the join-aggregate delta rule matches Aggregate(Join) directly, so a filter
-- between the aggregate and the join (Aggregate(Filter(Join))) is a separate,
-- pre-existing join-delta limitation independent of branch-union composition.

-- Use an exact decimal input for reversible SUM and rollup. Checked BIGINT partial sums cannot be reassociated.
-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.fact (
  id BIGINT NOT NULL,
  dim_id BIGINT,
  amount DECIMAL(20,0)
) WITH (format_version = 3);
CREATE TABLE ice_rest.ns_${uuid0}.dim (
  id BIGINT NOT NULL,
  region VARCHAR,
  amount DECIMAL(20,0)
) WITH (format_version = 3);
USE ice_rest.ns_${uuid0};

-- query 2
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.dim VALUES
  ROW(10, 'east', 7),
  ROW(20, 'west', 11),
  ROW(30, 'south', 13);
INSERT INTO ice_rest.ns_${uuid0}.fact VALUES
  ROW(1, 10, 100),
  ROW(2, 10, 200),
  ROW(3, 20, 50),
  ROW(4, 30, 70);
CREATE MATERIALIZED VIEW ujoin_mv_${uuid0} AS SELECT d.region, COUNT(*) AS c, SUM(f.amount) AS s
FROM ice_rest.ns_${uuid0}.fact AS f
JOIN ice_rest.ns_${uuid0}.dim AS d ON f.dim_id = d.id
GROUP BY d.region
UNION ALL
SELECT d.region, COUNT(*) AS c, SUM(d.amount) AS s
FROM ice_rest.ns_${uuid0}.fact AS f
JOIN ice_rest.ns_${uuid0}.dim AS d ON f.dim_id = d.id
GROUP BY d.region;
REFRESH MATERIALIZED VIEW ujoin_mv_${uuid0};

-- query 3
SELECT region, c, s
FROM ujoin_mv_${uuid0}
ORDER BY region, s;

-- query 4
SELECT d.region, COUNT(*) AS c, SUM(f.amount) AS s
FROM ice_rest.ns_${uuid0}.fact AS f
JOIN ice_rest.ns_${uuid0}.dim AS d ON f.dim_id = d.id
GROUP BY d.region
UNION ALL
SELECT d.region, COUNT(*) AS c, SUM(d.amount) AS s
FROM ice_rest.ns_${uuid0}.fact AS f
JOIN ice_rest.ns_${uuid0}.dim AS d ON f.dim_id = d.id
GROUP BY d.region
ORDER BY region, s;

-- query 5
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.dim VALUES
  ROW(40, 'north', 5);
INSERT INTO ice_rest.ns_${uuid0}.fact VALUES
  ROW(5, 20, 80),
  ROW(6, 40, 60),
  ROW(7, 10, 90);

-- query 6
-- @skip_result_check=true
-- @result_contains=Aggregate incremental scan bytes: Some(
-- @result_contains=Aggregate complete scan bytes: Some(
-- @result_contains_any=MV refresh: AggregateIncremental
-- @result_contains_any=MV refresh: FullReplace
EXPLAIN REFRESH MATERIALIZED VIEW ujoin_mv_${uuid0};

-- query 7
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW ujoin_mv_${uuid0};

-- query 8
SELECT region, c, s
FROM ujoin_mv_${uuid0}
ORDER BY region, s;

-- query 9
SELECT d.region, COUNT(*) AS c, SUM(f.amount) AS s
FROM ice_rest.ns_${uuid0}.fact AS f
JOIN ice_rest.ns_${uuid0}.dim AS d ON f.dim_id = d.id
GROUP BY d.region
UNION ALL
SELECT d.region, COUNT(*) AS c, SUM(d.amount) AS s
FROM ice_rest.ns_${uuid0}.fact AS f
JOIN ice_rest.ns_${uuid0}.dim AS d ON f.dim_id = d.id
GROUP BY d.region
ORDER BY region, s;

-- query 10
-- @skip_result_check=true
DELETE FROM ice_rest.ns_${uuid0}.fact WHERE id = 1;

-- query 11
-- @skip_result_check=true
-- @result_contains=Aggregate incremental scan bytes: Some(
-- @result_contains=Aggregate complete scan bytes: Some(
-- @result_contains_any=MV refresh: AggregateIncremental
-- @result_contains_any=MV refresh: FullReplace
EXPLAIN REFRESH MATERIALIZED VIEW ujoin_mv_${uuid0};

-- query 12
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW ujoin_mv_${uuid0};

-- query 13
SELECT region, c, s
FROM ujoin_mv_${uuid0}
ORDER BY region, s;

-- query 14
SELECT d.region, COUNT(*) AS c, SUM(f.amount) AS s
FROM ice_rest.ns_${uuid0}.fact AS f
JOIN ice_rest.ns_${uuid0}.dim AS d ON f.dim_id = d.id
GROUP BY d.region
UNION ALL
SELECT d.region, COUNT(*) AS c, SUM(d.amount) AS s
FROM ice_rest.ns_${uuid0}.fact AS f
JOIN ice_rest.ns_${uuid0}.dim AS d ON f.dim_id = d.id
GROUP BY d.region
ORDER BY region, s;

-- query 15
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW ujoin_mv_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.fact ;
DROP TABLE ice_rest.ns_${uuid0}.dim ;
DROP SCHEMA ice_rest.ns_${uuid0};
