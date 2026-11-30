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
-- @tags=optimizer,iceberg,imv,aggregate,logical_cutover
-- Test Objective:
-- Validate optimizer-visible plan evidence for single-table aggregate IMV
-- incremental refresh after the refresh path has cut over to IMV rewrite
-- execution. The case intentionally builds a real previous snapshot by
-- refreshing once before mutating the Iceberg v3 row-lineage base table.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.orders (
  id BIGINT NOT NULL,
  region VARCHAR,
  amount BIGINT
) WITH (format_version = 3);
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES
  ROW(1, 'east', 10),
  ROW(2, 'east', 20),
  ROW(3, 'west', 30);
USE ice_rest.ns_${uuid0};
CREATE MATERIALIZED VIEW agg_mv_${uuid0} AS SELECT region, COUNT(*) AS c, SUM(amount) AS s
FROM orders
GROUP BY region;

-- query 2
-- Build the real previous snapshot required by incremental refresh planning.
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW agg_mv_${uuid0};

-- query 3
-- Mutate both an existing group and a new group before checking the
-- refresh-time IMV rewrite plan.
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES
  ROW(4, 'east', 5),
  ROW(5, 'north', 40);

-- query 4
-- @skip_result_check=true
-- @explain_contains=LEFT OUTER JOIN
-- @explain_contains=IcebergMvTargetState
-- @explain_contains=count_state_signed
-- @explain_contains=sum_state_signed
EXPLAIN REFRESH MATERIALIZED VIEW agg_mv_${uuid0};

-- query 5
-- @cleanup=true
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};
DROP MATERIALIZED VIEW IF EXISTS ns_${uuid0}.agg_mv_${uuid0};
DROP TABLE IF EXISTS ice_rest.ns_${uuid0}.orders ;
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0};
