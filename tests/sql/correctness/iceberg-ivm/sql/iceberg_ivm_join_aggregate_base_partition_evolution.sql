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
-- Test Point: Iceberg join aggregate MV refresh treats one-side base partition evolution as transparent when schema contract remains compatible.
-- Method: Create unpartitioned fact/dim bases, refresh join aggregate MV, evolve fact partition spec through the REST catalog, write new fact rows, refresh, and compare with base query.
-- Scope: Iceberg target MV, join aggregate, base partition evolution.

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
USE ice_rest.ns_${uuid0};
INSERT INTO dim VALUES ROW(10, 'east'), ROW(20, 'west');
INSERT INTO fact VALUES ROW(1, 10, 100), ROW(2, 10, 200), ROW(3, 20, 50);
CREATE MATERIALIZED VIEW join_agg_mv_${uuid0} AS SELECT d.region, COUNT(*) AS c, SUM(f.amount) AS s
FROM fact AS f
JOIN dim AS d ON f.dim_id = d.id
GROUP BY d.region;

-- query 2
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW join_agg_mv_${uuid0};

-- query 3
SELECT region, c, s FROM join_agg_mv_${uuid0} ORDER BY region;

-- query 4
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
table_tool="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py"
python3 "$table_tool" '${iceberg_rest_uri}' 'ns_${uuid0}' 'fact' add-partition-field 'bucket[4](dim_id)'

-- query 5
-- @skip_result_check=true
INSERT INTO fact VALUES ROW(4, 20, 80);
REFRESH MATERIALIZED VIEW join_agg_mv_${uuid0};

-- query 6
SELECT region, c, s FROM join_agg_mv_${uuid0} ORDER BY region;

-- query 7
SELECT d.region, COUNT(*) AS c, SUM(f.amount) AS s
FROM fact AS f
JOIN dim AS d ON f.dim_id = d.id
GROUP BY d.region
ORDER BY d.region;

-- query 8
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW join_agg_mv_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.fact ;
DROP TABLE ice_rest.ns_${uuid0}.dim ;
DROP SCHEMA ice_rest.ns_${uuid0};
