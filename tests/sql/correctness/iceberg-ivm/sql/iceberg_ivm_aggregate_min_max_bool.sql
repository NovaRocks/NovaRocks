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
-- @tags=mv,iceberg,ivm,aggregate,min_max,detail_state,boolean
-- Test Point (IVM-BoolAgg 2026-05-23 — DDL gate lift): MIN/MAX over a
-- BOOLEAN base column round-trips through Map<Boolean, Int64> detail-state.
-- Prior to this work, the DDL gate explicitly rejected Boolean MIN/MAX with
-- a stale "AggScalarValue does not support Boolean" comment; this fixture
-- proves the gate is unlocked AND incremental refresh semantics match plain
-- GROUP BY (false < true).

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.events (
  id BIGINT,
  region VARCHAR,
  flag BOOLEAN
) WITH (format_version = 3);
USE ice_rest.ns_${uuid0};

-- query 2
-- @skip_result_check=true
-- Mix of true / false / NULL. NULL is skipped from MIN/MAX (standard SQL)
-- but counted in COUNT(*).
INSERT INTO ice_rest.ns_${uuid0}.events VALUES
  ROW(1, 'east', false),
  ROW(2, 'east', true),
  ROW(3, 'east', true),
  ROW(4, 'east', NULL),
  ROW(5, 'west', true),
  ROW(6, 'west', true);
CREATE MATERIALIZED VIEW mmbool_mv_${uuid0} AS SELECT region,
       MIN(flag) AS mn,
       MAX(flag) AS mx,
       COUNT(*) AS c
FROM ice_rest.ns_${uuid0}.events
GROUP BY region;
REFRESH MATERIALIZED VIEW mmbool_mv_${uuid0};

-- query 3
-- MV: east MIN=false, MAX=true, c=4; west MIN=true, MAX=true, c=2.
SELECT region, mn, mx, c
FROM mmbool_mv_${uuid0}
ORDER BY region;

-- query 4
-- Plain GROUP BY verification.
SELECT region,
       MIN(flag) AS mn,
       MAX(flag) AS mx,
       COUNT(*) AS c
FROM ice_rest.ns_${uuid0}.events
GROUP BY region
ORDER BY region;

-- query 5
-- @skip_result_check=true
-- DELETE id=1 (the only false row in 'east'). REFRESH. Boundary DELETE
-- forces MIN to be re-derived from the detail map: MIN flips to true
-- (no false entries left).
DELETE FROM ice_rest.ns_${uuid0}.events WHERE id = 1;
REFRESH MATERIALIZED VIEW mmbool_mv_${uuid0};

-- query 6
-- MV after boundary DELETE: east MIN=true, MAX=true, c=3; west unchanged.
SELECT region, mn, mx, c
FROM mmbool_mv_${uuid0}
ORDER BY region;

-- query 7
SELECT region,
       MIN(flag) AS mn,
       MAX(flag) AS mx,
       COUNT(*) AS c
FROM ice_rest.ns_${uuid0}.events
GROUP BY region
ORDER BY region;

-- query 8
-- @skip_result_check=true
-- Re-INSERT a false row into 'east'. MIN flips back to false.
INSERT INTO ice_rest.ns_${uuid0}.events VALUES
  ROW(7, 'east', false);
REFRESH MATERIALIZED VIEW mmbool_mv_${uuid0};

-- query 9
-- MV after re-INSERT: east MIN=false MAX=true c=4.
SELECT region, mn, mx, c
FROM mmbool_mv_${uuid0}
ORDER BY region;

-- query 10
-- @skip_result_check=true
-- DELETE all true rows from 'west'. With no rows left, the 'west' group
-- disappears from the MV entirely (P5 §3.7 empty-group elimination).
DELETE FROM ice_rest.ns_${uuid0}.events WHERE region = 'west';
REFRESH MATERIALIZED VIEW mmbool_mv_${uuid0};

-- query 11
-- MV after 'west' wiped: only 'east' remains.
SELECT region, mn, mx, c
FROM mmbool_mv_${uuid0}
ORDER BY region;

-- query 12
SELECT region,
       MIN(flag) AS mn,
       MAX(flag) AS mx,
       COUNT(*) AS c
FROM ice_rest.ns_${uuid0}.events
GROUP BY region
ORDER BY region;

-- query 13
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW mmbool_mv_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.events ;
DROP SCHEMA ice_rest.ns_${uuid0};
