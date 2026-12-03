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
-- @tags=write_path,mv,iceberg,ivm,storage_engine_iceberg
-- Test Objective:
-- 1. Validate CREATE / REFRESH / SELECT / DROP MATERIALIZED VIEW through the native SQL entrypoint.
-- 2. Verify that named reads expand before the first publication and when stale.
-- 3. Verify the Iceberg-backed materialized view lifecycle.
-- 4. FULL publications report the independently known logical result rows.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.orders (
  k1 INT,
  v2 BIGINT
) WITH (format_version = 3);
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES
  ROW(1, 10),
  ROW(2, 20),
  ROW(3, 50);
USE ice_rest.ns_${uuid0};
CREATE MATERIALIZED VIEW orders_mv AS SELECT k1, v2 FROM orders;

-- query 2
-- No P exists yet, so the named read evaluates the view definition.
SELECT k1, v2 FROM orders_mv ORDER BY k1;

-- query 3
-- @skip_result_check=true
SET SESSION "ice_rest".incremental_refresh_enabled = false;
REFRESH MATERIALIZED VIEW orders_mv;
RESET SESSION "ice_rest".incremental_refresh_enabled;

-- query 4
SELECT k1, v2 FROM orders_mv ORDER BY k1;

-- query 5
-- A full publication contains the three declared seed rows. Processed input
-- and physical write counts are not the oracle for LastRefreshRows.
-- @result_rows_where=name=orders_mv
-- @result_rows_count=1
-- @result_rows_expect=last_refresh_rows=3
SELECT * FROM system.runtime.materialized_view_states WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}';

-- query 6
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES ROW(4, 70);

-- query 7
-- The changed source makes the three-row publication stale.
SELECT k1, v2 FROM orders_mv ORDER BY k1;

-- query 8
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW orders_mv;

-- query 9
-- @imv_equivalence_check=orders_mv
SELECT k1, v2 FROM orders_mv ORDER BY k1;

-- query 10
-- Incremental publication rows need not equal the complete table's row count.
-- A second full publication supplies the independently known four-row oracle.
-- @skip_result_check=true
SET SESSION "ice_rest".incremental_refresh_enabled = false;
REFRESH MATERIALIZED VIEW orders_mv;
RESET SESSION "ice_rest".incremental_refresh_enabled;

-- query 11
SELECT k1, v2 FROM orders_mv ORDER BY k1;

-- query 12
-- @result_rows_where=name=orders_mv
-- @result_rows_count=1
-- @result_rows_expect=last_refresh_rows=4
SELECT * FROM system.runtime.materialized_view_states WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}';

-- query 13
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW orders_mv;
DROP TABLE ice_rest.ns_${uuid0}.orders ;
DROP SCHEMA ice_rest.ns_${uuid0};
