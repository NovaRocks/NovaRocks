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
-- @tags=mv,iceberg,ivm,join,aggregate,cross_join,target_state
-- Test Point: aggregate over a direct CROSS JOIN refreshes incrementally.
-- Method: regions CROSS JOIN amounts, GROUP BY region. Initial REFRESH,
-- then INSERT into the right base and DELETE from the left base; cross-check MV == full recompute.
-- Scope: join-delta decomposition for zero-key cross joins under aggregate state merge.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.regions (
  id BIGINT NOT NULL,
  region VARCHAR
) WITH (format_version = 3);
CREATE TABLE ice_rest.ns_${uuid0}.amounts (
  id BIGINT NOT NULL,
  amount BIGINT
) WITH (format_version = 3);
USE ice_rest.ns_${uuid0};

-- query 2
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.regions VALUES
  ROW(1, 'east'),
  ROW(2, 'west');
INSERT INTO ice_rest.ns_${uuid0}.amounts VALUES
  ROW(10, 10),
  ROW(20, 20);
CREATE MATERIALIZED VIEW xjoin_mv_${uuid0} AS SELECT r.region, COUNT(*) AS c, SUM(a.amount) AS s
FROM ice_rest.ns_${uuid0}.regions AS r
CROSS JOIN ice_rest.ns_${uuid0}.amounts AS a
GROUP BY r.region;
REFRESH MATERIALIZED VIEW xjoin_mv_${uuid0};

-- query 3
SELECT region, c, s
FROM xjoin_mv_${uuid0}
ORDER BY region;

-- query 4
SELECT r.region, COUNT(*) AS c, SUM(a.amount) AS s
FROM ice_rest.ns_${uuid0}.regions AS r
CROSS JOIN ice_rest.ns_${uuid0}.amounts AS a
GROUP BY r.region
ORDER BY region;

-- query 5
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.amounts VALUES
  ROW(30, 5);

-- query 6
-- @skip_result_check=true
-- @explain_contains=LEFT OUTER JOIN
-- @explain_contains=UNION
-- @explain_contains=IcebergVersionTable
-- @explain_contains=sum_state_signed
-- @explain_contains=IcebergMvTargetState
REFRESH MATERIALIZED VIEW xjoin_mv_${uuid0};

-- query 7
SELECT region, c, s
FROM xjoin_mv_${uuid0}
ORDER BY region;

-- query 8
SELECT r.region, COUNT(*) AS c, SUM(a.amount) AS s
FROM ice_rest.ns_${uuid0}.regions AS r
CROSS JOIN ice_rest.ns_${uuid0}.amounts AS a
GROUP BY r.region
ORDER BY region;

-- query 9
-- @skip_result_check=true
DELETE FROM ice_rest.ns_${uuid0}.regions WHERE id = 2;

-- query 10
-- @skip_result_check=true
-- @explain_contains=LEFT OUTER JOIN
-- @explain_contains=UNION
-- @explain_contains=IcebergVersionTable
-- @explain_contains=sum_state_signed
-- @explain_contains=IcebergMvTargetState
REFRESH MATERIALIZED VIEW xjoin_mv_${uuid0};

-- query 11
SELECT region, c, s
FROM xjoin_mv_${uuid0}
ORDER BY region;

-- query 12
SELECT r.region, COUNT(*) AS c, SUM(a.amount) AS s
FROM ice_rest.ns_${uuid0}.regions AS r
CROSS JOIN ice_rest.ns_${uuid0}.amounts AS a
GROUP BY r.region
ORDER BY region;

-- query 13
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW xjoin_mv_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.regions ;
DROP TABLE ice_rest.ns_${uuid0}.amounts ;
DROP SCHEMA ice_rest.ns_${uuid0};
