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
-- @tags=optimizer,iceberg,imv,aggregate,join,filter,logical_cutover
-- Test Objective:
-- Validate optimizer-visible plan evidence for aggregate IMV incremental
-- refresh over a filtered join after the refresh path has cut over to IMV
-- rewrite execution. The case builds real previous snapshots before appending
-- filtered fact rows so refresh planning must keep the filter and join-delta
-- version scan shape.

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
  region VARCHAR
) WITH (format_version = 3);
INSERT INTO ice_rest.ns_${uuid0}.dim VALUES
  ROW(10, 'east'),
  ROW(20, 'west');
INSERT INTO ice_rest.ns_${uuid0}.fact VALUES
  ROW(1, 10, 100),
  ROW(2, 10, -7),
  ROW(3, 20, 50);
USE ice_rest.ns_${uuid0};
CREATE MATERIALIZED VIEW agg_filter_join_mv_${uuid0} AS SELECT d.region, COUNT(*) AS c, SUM(f.amount) AS s
FROM fact AS f
JOIN dim AS d ON f.dim_id = d.id
WHERE f.amount > 0
GROUP BY d.region;

-- query 2
-- Build the real previous snapshots required by incremental refresh planning.
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW agg_filter_join_mv_${uuid0};

-- query 3
-- Append both positive and negative fact rows so the refresh plan must keep
-- the filter path while using IMV join-delta version scans.
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.fact VALUES
  ROW(4, 20, 80),
  ROW(5, 10, -9);

-- query 4
-- @skip_result_check=true
-- @explain_contains=LEFT OUTER JOIN
-- @explain_contains=FILTER
-- @explain_contains=UNION
-- @explain_contains=sum_state_signed
-- @explain_contains=IcebergVersionTable
-- @explain_contains=IcebergMvTargetState
EXPLAIN REFRESH MATERIALIZED VIEW agg_filter_join_mv_${uuid0};

-- query 5
-- @cleanup=true
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};
DROP MATERIALIZED VIEW IF EXISTS ns_${uuid0}.agg_filter_join_mv_${uuid0};
DROP TABLE IF EXISTS ice_rest.ns_${uuid0}.fact ;
DROP TABLE IF EXISTS ice_rest.ns_${uuid0}.dim ;
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0};
