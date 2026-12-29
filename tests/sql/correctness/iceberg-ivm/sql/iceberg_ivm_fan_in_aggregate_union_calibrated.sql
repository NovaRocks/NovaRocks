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
-- Test Point: Iceberg aggregate-over-UNION-ALL IMV merges branch deltas into
-- one shared aggregate state by group key.
-- Method: Aggregate over a UNION ALL subquery, refresh after branch-local
-- insert/delete changes, and compare MV rows with the equivalent base query.
-- Scope: Exact signed fan-in maintenance after a small append. The other
-- branch owns a large unchanged file, while the cold rows share one T group.

-- Use an exact decimal input for reversible SUM and rollup. Checked BIGINT partial sums cannot be reassociated.
-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.fact_east (
  id BIGINT NOT NULL,
  region VARCHAR,
  amount DECIMAL(20,0),
  ballast VARBINARY
) WITH (format_version = 3);
CREATE TABLE ice_rest.ns_${uuid0}.fact_west (
  id BIGINT NOT NULL,
  region VARCHAR,
  amount DECIMAL(20,0)
) WITH (format_version = 3);
USE ice_rest.ns_${uuid0};

-- query 2
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.fact_east (id, region, amount) VALUES
  ROW(1, 'east', 10),
  ROW(2, 'west', 7);
INSERT INTO ice_rest.ns_${uuid0}.fact_east (id, region, amount, ballast)
SELECT n + 100, 'cold', CAST(NULL AS DECIMAL(20,0)), sha512(to_utf8(CAST(n AS VARCHAR)))
FROM TABLE(sequence(1, 196608)) AS cold(n);
INSERT INTO ice_rest.ns_${uuid0}.fact_west VALUES
  ROW(3, 'east', 5),
  ROW(4, 'north', 3);
CREATE MATERIALIZED VIEW fanin_calibrated_mv_${uuid0} AS SELECT region, COUNT(*) AS c, SUM(amount) AS s
FROM (
  SELECT region, amount
  FROM ice_rest.ns_${uuid0}.fact_east
  UNION ALL
  SELECT region, amount
  FROM ice_rest.ns_${uuid0}.fact_west
) u
GROUP BY region;
REFRESH MATERIALIZED VIEW fanin_calibrated_mv_${uuid0};

-- query 3
SELECT region, c, s
FROM fanin_calibrated_mv_${uuid0}
ORDER BY region;

-- query 4
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.fact_west VALUES
  ROW(5, 'east', 100);

-- query 5
-- @skip_result_check=true
-- @result_contains=Aggregate incremental scan bytes: Some(
-- @result_contains=Aggregate complete scan bytes: Some(
-- @result_contains=MV refresh: AggregateIncremental
EXPLAIN REFRESH MATERIALIZED VIEW fanin_calibrated_mv_${uuid0};

-- query 6
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW fanin_calibrated_mv_${uuid0};

-- query 7
SELECT region, c, s
FROM fanin_calibrated_mv_${uuid0}
ORDER BY region;

-- query 8
-- @skip_result_check=true
DELETE FROM ice_rest.ns_${uuid0}.fact_east WHERE id = 1;

-- query 9
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW fanin_calibrated_mv_${uuid0};

-- query 10
-- @imv_equivalence_check=fanin_calibrated_mv_${uuid0}
SELECT region, c, s
FROM fanin_calibrated_mv_${uuid0}
ORDER BY region;

-- query 11
SELECT region, COUNT(*) AS c, SUM(amount) AS s
FROM (
  SELECT region, amount
  FROM ice_rest.ns_${uuid0}.fact_east
  UNION ALL
  SELECT region, amount
  FROM ice_rest.ns_${uuid0}.fact_west
) u
GROUP BY region
ORDER BY region;

-- query 12
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW fanin_calibrated_mv_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.fact_east ;
DROP TABLE ice_rest.ns_${uuid0}.fact_west ;
DROP SCHEMA ice_rest.ns_${uuid0};
