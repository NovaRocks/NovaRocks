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
-- @tags=mv,iceberg,ivm,aggregate,partitioned,day_transform,target_state
-- Test Point: Iceberg-backed partitioned aggregate MV using day(ts) transform on a
-- DATE group key refreshes incrementally with partition-pruned target state lookup.
-- Method: Create v3 row-lineage base, create PARTITION BY day(ts) aggregate MV.
-- Insert rows spanning multiple days; update one day's amounts; verify MV matches
-- the equivalent base query after each refresh.
-- Scope: Iceberg target MV, single-base aggregate, day-transform partition, group
-- row-id apply.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.orders (
  ts DATE,
  amount BIGINT
) WITH (format_version = 3);
USE ice_rest.ns_${uuid0};

-- query 2
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES
  ROW(DATE '2026-01-10', 10),
  ROW(DATE '2026-01-10', 20),
  ROW(DATE '2026-01-11', 5),
  ROW(DATE '2026-01-12', 15);
CREATE MATERIALIZED VIEW pday_mv_${uuid0} WITH (partitioning = ARRAY['day(ts)']) AS SELECT ts, COUNT(*) AS c, SUM(amount) AS s
FROM ice_rest.ns_${uuid0}.orders
GROUP BY ts;
REFRESH MATERIALIZED VIEW pday_mv_${uuid0};

-- query 3
SELECT ts, c, s
FROM pday_mv_${uuid0}
ORDER BY ts;

-- query 4
-- @skip_result_check=true
UPDATE ice_rest.ns_${uuid0}.orders SET amount = 50 WHERE ts = DATE '2026-01-11';
REFRESH MATERIALIZED VIEW pday_mv_${uuid0};

-- query 5
SELECT ts, c, s
FROM pday_mv_${uuid0}
ORDER BY ts;

-- query 6
SELECT ts, c, s
FROM pday_mv_${uuid0}
ORDER BY ts;

SELECT ts, COUNT(*) AS c, SUM(amount) AS s
FROM ice_rest.ns_${uuid0}.orders
GROUP BY ts
ORDER BY ts;

-- query 7
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS pday_mv_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.orders;
DROP SCHEMA ice_rest.ns_${uuid0};
