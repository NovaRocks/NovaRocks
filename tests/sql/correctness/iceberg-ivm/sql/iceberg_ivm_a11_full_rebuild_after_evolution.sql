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
-- @tags=mv,iceberg,ivm,a11,refresh_full
-- Test Objective:
-- A published MV can replace its contents with the exact current source
-- through the staged full-overwrite publication. Repeating FULL at an
-- unchanged source must not append duplicate rows.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.base_${uuid0} (
  id INT NOT NULL,
  amount BIGINT
) WITH (format_version = 3);
INSERT INTO ice_rest.ns_${uuid0}.base_${uuid0} VALUES
  ROW(1, 100),
  ROW(2, 50);

-- query 2
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};
CREATE MATERIALIZED VIEW mv_${uuid0} AS SELECT id, amount FROM base_${uuid0};

-- query 3
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW mv_${uuid0};

-- query 4
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.base_${uuid0} VALUES ROW(3, 200);

-- query 5
-- @skip_result_check=true
SET SESSION "ice_rest".incremental_refresh_enabled = false;
REFRESH MATERIALIZED VIEW mv_${uuid0};
RESET SESSION "ice_rest".incremental_refresh_enabled;

-- query 6
SELECT id, amount FROM mv_${uuid0} ORDER BY id;

-- query 7
-- @skip_result_check=true
SET SESSION "ice_rest".incremental_refresh_enabled = false;
REFRESH MATERIALIZED VIEW mv_${uuid0};
RESET SESSION "ice_rest".incremental_refresh_enabled;

-- query 8
SELECT id, amount FROM mv_${uuid0} ORDER BY id;

-- query 9
-- @skip_result_check=true
SET SESSION "ice_rest".incremental_refresh_enabled = false;
EXPLAIN REFRESH MATERIALIZED VIEW mv_${uuid0};
RESET SESSION "ice_rest".incremental_refresh_enabled;

-- query 10
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW mv_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.base_${uuid0} ;
DROP SCHEMA ice_rest.ns_${uuid0};
