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
-- @tags=optimizer,iceberg,imv,aggregate,join,nested,logical_cutover
-- Test Objective:
-- Validate optimizer-visible plan evidence for aggregate IMV incremental
-- refresh over a nested join after the refresh path has cut over to IMV
-- rewrite execution. The case mutates every base table after the initial
-- refresh so the nested join delta rewrite exposes multiple UNION and
-- IcebergVersionTable branches.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.fact (
  id BIGINT NOT NULL,
  dim_id BIGINT,
  amount BIGINT
) WITH (format_version = 3);
CREATE TABLE ice_rest.ns_${uuid0}.dim (
  id BIGINT NOT NULL,
  region_id BIGINT
) WITH (format_version = 3);
CREATE TABLE ice_rest.ns_${uuid0}.dim2 (
  id BIGINT NOT NULL,
  region VARCHAR
) WITH (format_version = 3);
INSERT INTO ice_rest.ns_${uuid0}.dim2 VALUES
  ROW(100, 'east'),
  ROW(200, 'west');
INSERT INTO ice_rest.ns_${uuid0}.dim VALUES
  ROW(10, 100),
  ROW(20, 200);
INSERT INTO ice_rest.ns_${uuid0}.fact VALUES
  ROW(1, 10, 100),
  ROW(2, 10, 200),
  ROW(3, 20, 50);
USE ice_rest.ns_${uuid0};
CREATE MATERIALIZED VIEW agg_nested_join_mv_${uuid0} AS SELECT d2.region, COUNT(*) AS c, SUM(f.amount) AS s
FROM fact AS f
JOIN dim AS d ON f.dim_id = d.id
JOIN dim2 AS d2 ON d.region_id = d2.id
GROUP BY d2.region;

-- query 2
-- Build the real previous snapshots required by incremental refresh planning.
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW agg_nested_join_mv_${uuid0};

-- query 3
-- Mutate each base table so nested join refresh planning expands both inner
-- and outer join-delta branches over pinned version scans.
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.dim2 VALUES
  ROW(300, 'north');
INSERT INTO ice_rest.ns_${uuid0}.dim VALUES
  ROW(30, 300);
INSERT INTO ice_rest.ns_${uuid0}.fact VALUES
  ROW(4, 20, 80),
  ROW(5, 30, 40);

-- query 4
-- @skip_result_check=true
-- @explain_contains=LEFT OUTER JOIN
-- @explain_contains=UNION
-- @explain_contains=IcebergVersionTable
-- @explain_contains=sum_state_signed
-- @explain_contains=IcebergMvTargetState
EXPLAIN REFRESH MATERIALIZED VIEW agg_nested_join_mv_${uuid0};

-- query 5
-- @cleanup=true
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};
DROP MATERIALIZED VIEW IF EXISTS ns_${uuid0}.agg_nested_join_mv_${uuid0};
DROP TABLE IF EXISTS ice_rest.ns_${uuid0}.fact ;
DROP TABLE IF EXISTS ice_rest.ns_${uuid0}.dim ;
DROP TABLE IF EXISTS ice_rest.ns_${uuid0}.dim2 ;
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0};
