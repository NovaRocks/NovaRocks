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
-- @tags=mv,iceberg,ivm,join,aggregate,target_state
-- Test Point: Iceberg-backed join aggregate IMV supports two-sided base retract changes.
-- Method: Create fact/dim v3 row-lineage tables, refresh join aggregate MV, mutate both bases, and compare MV with base query.
-- Scope: Iceberg target MV, two-table inner equi-join aggregate, telescoping delta, group row-id apply.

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
  region VARCHAR,
  amount BIGINT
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
CREATE MATERIALIZED VIEW join_agg_mv_${uuid0} AS SELECT d.region, COUNT(*) AS c, SUM(f.amount) AS s
FROM ice_rest.ns_${uuid0}.fact AS f
JOIN ice_rest.ns_${uuid0}.dim AS d ON f.dim_id = d.id
GROUP BY d.region;
CREATE MATERIALIZED VIEW join_agg_dim_amount_mv_${uuid0} AS SELECT d.region, COUNT(*) AS c, SUM(d.amount) AS s
FROM ice_rest.ns_${uuid0}.fact AS f
JOIN ice_rest.ns_${uuid0}.dim AS d ON f.dim_id = d.id
GROUP BY d.region;
REFRESH MATERIALIZED VIEW join_agg_mv_${uuid0};
REFRESH MATERIALIZED VIEW join_agg_dim_amount_mv_${uuid0};

-- query 3
SELECT region, c, s
FROM join_agg_mv_${uuid0}
ORDER BY region;

-- query 4
SELECT region, c, s
FROM join_agg_dim_amount_mv_${uuid0}
ORDER BY region;

-- query 5
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.fact VALUES ROW(5, 20, 80);
UPDATE ice_rest.ns_${uuid0}.fact SET amount = 150 WHERE id = 1;
UPDATE ice_rest.ns_${uuid0}.dim SET region = 'north' WHERE id = 10;
DELETE FROM ice_rest.ns_${uuid0}.fact WHERE id = 4;
DELETE FROM ice_rest.ns_${uuid0}.dim WHERE id = 30;

-- query 6
-- @skip_result_check=true
-- @explain_contains=LEFT OUTER JOIN
-- @explain_contains=IcebergVersionTable
-- @explain_contains=IcebergMvTargetState
REFRESH MATERIALIZED VIEW join_agg_mv_${uuid0};

-- query 7
-- @skip_result_check=true
-- @explain_contains=LEFT OUTER JOIN
-- @explain_contains=IcebergVersionTable
-- @explain_contains=IcebergMvTargetState
REFRESH MATERIALIZED VIEW join_agg_dim_amount_mv_${uuid0};

-- query 8
SELECT region, c, s
FROM join_agg_mv_${uuid0}
ORDER BY region;

-- query 9
SELECT d.region, COUNT(*) AS c, SUM(f.amount) AS s
FROM ice_rest.ns_${uuid0}.fact AS f
JOIN ice_rest.ns_${uuid0}.dim AS d ON f.dim_id = d.id
GROUP BY d.region
ORDER BY d.region;

-- query 10
SELECT region, c, s
FROM join_agg_dim_amount_mv_${uuid0}
ORDER BY region;

-- query 11
SELECT d.region, COUNT(*) AS c, SUM(d.amount) AS s
FROM ice_rest.ns_${uuid0}.fact AS f
JOIN ice_rest.ns_${uuid0}.dim AS d ON f.dim_id = d.id
GROUP BY d.region
ORDER BY d.region;

-- query 12
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.fact VALUES ROW(6, 20, 20);

-- query 13
-- @skip_result_check=true
-- @explain_contains=LEFT OUTER JOIN
-- @explain_contains=IcebergVersionTable
-- @explain_contains=IcebergMvTargetState
REFRESH MATERIALIZED VIEW join_agg_mv_${uuid0};

-- query 14
-- @skip_result_check=true
-- @explain_contains=LEFT OUTER JOIN
-- @explain_contains=IcebergVersionTable
-- @explain_contains=IcebergMvTargetState
REFRESH MATERIALIZED VIEW join_agg_dim_amount_mv_${uuid0};

-- query 15
SELECT region, c, s
FROM join_agg_mv_${uuid0}
ORDER BY region;

-- query 16
SELECT region, c, s
FROM join_agg_dim_amount_mv_${uuid0}
ORDER BY region;

-- query 17
-- @skip_result_check=true
UPDATE ice_rest.ns_${uuid0}.dim SET region = 'coast', amount = 17 WHERE id = 20;

-- query 18
-- @skip_result_check=true
-- @explain_contains=LEFT OUTER JOIN
-- @explain_contains=IcebergVersionTable
-- @explain_contains=IcebergMvTargetState
REFRESH MATERIALIZED VIEW join_agg_mv_${uuid0};

-- query 19
-- @skip_result_check=true
-- @explain_contains=LEFT OUTER JOIN
-- @explain_contains=IcebergVersionTable
-- @explain_contains=IcebergMvTargetState
REFRESH MATERIALIZED VIEW join_agg_dim_amount_mv_${uuid0};

-- query 20
SELECT region, c, s
FROM join_agg_mv_${uuid0}
ORDER BY region;

-- query 21
SELECT region, c, s
FROM join_agg_dim_amount_mv_${uuid0}
ORDER BY region;

-- query 22
SELECT d.region, COUNT(*) AS c, SUM(d.amount) AS s
FROM ice_rest.ns_${uuid0}.fact AS f
JOIN ice_rest.ns_${uuid0}.dim AS d ON f.dim_id = d.id
GROUP BY d.region
ORDER BY d.region;

-- query 23
-- @skip_result_check=true
SET SESSION "ice_rest".incremental_refresh_enabled = false;
REFRESH MATERIALIZED VIEW join_agg_mv_${uuid0};
RESET SESSION "ice_rest".incremental_refresh_enabled;
SET SESSION "ice_rest".incremental_refresh_enabled = false;
REFRESH MATERIALIZED VIEW join_agg_dim_amount_mv_${uuid0};
RESET SESSION "ice_rest".incremental_refresh_enabled;

-- query 24
SELECT region, c, s
FROM join_agg_mv_${uuid0}
ORDER BY region;

-- query 25
SELECT region, c, s
FROM join_agg_dim_amount_mv_${uuid0}
ORDER BY region;

-- query 26
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW join_agg_dim_amount_mv_${uuid0};
DROP MATERIALIZED VIEW join_agg_mv_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.fact ;
DROP TABLE ice_rest.ns_${uuid0}.dim ;
DROP SCHEMA ice_rest.ns_${uuid0};
