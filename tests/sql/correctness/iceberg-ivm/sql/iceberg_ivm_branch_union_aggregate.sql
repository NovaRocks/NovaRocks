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
-- Test Point: Iceberg UNION ALL of aggregate branches keeps same group keys
-- independent across branches.
-- Method: Build a UNION ALL MV whose two aggregate branches both output
-- region='k1'. Delete/insert in one branch and verify the other branch's
-- aggregate row is not merged or retracted.
-- Scope: Independent original aggregate branches and a shared private state table.

-- Use an exact decimal input for reversible SUM and rollup. Checked BIGINT partial sums cannot be reassociated.
-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.t1 (
  id BIGINT NOT NULL,
  region VARCHAR,
  amount DECIMAL(20,0)
) WITH (format_version = 3);
CREATE TABLE ice_rest.ns_${uuid0}.t2 (
  id BIGINT NOT NULL,
  region VARCHAR,
  amount DECIMAL(20,0)
) WITH (format_version = 3);
USE ice_rest.ns_${uuid0};

-- query 2
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.t1 VALUES
  ROW(1, 'k1', 10),
  ROW(2, 'k2', 5);
INSERT INTO ice_rest.ns_${uuid0}.t2 VALUES
  ROW(3, 'k1', 100),
  ROW(4, 'k3', 7);
CREATE MATERIALIZED VIEW branch_union_mv_${uuid0} AS SELECT region, COUNT(*) AS c, SUM(amount) AS s
FROM ice_rest.ns_${uuid0}.t1
GROUP BY region
UNION ALL
SELECT region, COUNT(*) AS c, SUM(amount) AS s
FROM ice_rest.ns_${uuid0}.t2
GROUP BY region;
REFRESH MATERIALIZED VIEW branch_union_mv_${uuid0};

-- query 3
SELECT region, c, s
FROM branch_union_mv_${uuid0}
ORDER BY region, s;

-- query 4
-- @skip_result_check=true
DELETE FROM ice_rest.ns_${uuid0}.t2 WHERE region = 'k1';

-- query 5
-- @skip_result_check=true
-- @result_contains=Aggregate incremental scan bytes: Some(
-- @result_contains=Aggregate complete scan bytes: Some(
-- @result_contains_any=MV refresh: AggregateIncremental
-- @result_contains_any=MV refresh: FullReplace
EXPLAIN REFRESH MATERIALIZED VIEW branch_union_mv_${uuid0};

-- query 6
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW branch_union_mv_${uuid0};

-- query 7
SELECT region, c, s
FROM branch_union_mv_${uuid0}
ORDER BY region, s;

-- query 8
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.t1 VALUES
  ROW(5, 'k1', 50);

-- query 9
-- @skip_result_check=true
-- @result_contains=Aggregate incremental scan bytes: Some(
-- @result_contains=Aggregate complete scan bytes: Some(
-- @result_contains_any=MV refresh: AggregateIncremental
-- @result_contains_any=MV refresh: FullReplace
EXPLAIN REFRESH MATERIALIZED VIEW branch_union_mv_${uuid0};

-- query 10
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW branch_union_mv_${uuid0};

-- query 11
SELECT region, c, s
FROM branch_union_mv_${uuid0}
ORDER BY region, s;

-- query 12
-- @expect_error=Column '__agg_state_c' cannot be resolved
SELECT __agg_state_c FROM branch_union_mv_${uuid0};

-- query 13
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW branch_union_mv_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.t1 ;
DROP TABLE ice_rest.ns_${uuid0}.t2 ;
DROP SCHEMA ice_rest.ns_${uuid0};
