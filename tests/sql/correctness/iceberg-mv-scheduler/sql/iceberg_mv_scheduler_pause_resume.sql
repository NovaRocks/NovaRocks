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
-- @tags=mv,iceberg,scheduler,pause_resume
-- Test Objective:
-- Validate that PAUSE REFRESH blocks scheduler work and RESUME REFRESH allows
-- the scheduler to refresh an Iceberg target MV again.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.orders (
  k1 INT,
  v2 BIGINT
) WITH (format_version = 3);
USE ice_rest.ns_${uuid0};
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES
  ROW(1, 10);
CREATE MATERIALIZED VIEW orders_pause_mv_${uuid0} WITH (refresh_policy = 'INTERVAL', refresh_interval = '1s') AS SELECT k1, v2 FROM orders;

-- query 2
-- @retry_count=30
-- @retry_interval_ms=500
SELECT k1, v2 FROM orders_pause_mv_${uuid0} ORDER BY k1;

-- query 3
-- @skip_result_check=true
ALTER MATERIALIZED VIEW orders_pause_mv_${uuid0} SET PROPERTIES refresh_paused = true;
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES
  ROW(2, 20);

-- query 4
-- @skip_result_check=true
shell: sleep 2

-- query 5
SELECT k1, v2 FROM orders_pause_mv_${uuid0} ORDER BY k1;

-- query 6
-- @skip_result_check=true
ALTER MATERIALIZED VIEW orders_pause_mv_${uuid0} SET PROPERTIES refresh_paused = false;

-- query 7
-- @retry_count=30
-- @retry_interval_ms=500
SELECT k1, v2 FROM orders_pause_mv_${uuid0} ORDER BY k1;

-- query 8
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW orders_pause_mv_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.orders ;
DROP SCHEMA ice_rest.ns_${uuid0};
