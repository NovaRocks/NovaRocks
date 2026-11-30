-- Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements.  See the NOTICE file
-- distributed with this work for additional information regarding copyright ownership.  The ASF licenses this file to you under
-- the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with the License.  You may
-- obtain a copy of the License at
--
--   http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an "AS IS"
-- BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.  See the License for the specific language
-- governing permissions and limitations under the License.

-- @sequential=true
-- @order_sensitive=true
-- @tags=mv,iceberg,rest,minio,lnp-3d,accelerator,retain,cold-restart
-- This is the retained-Accelerator counterpart to mv_wipe_restart.sql.  The
-- runner restarts FE without deleting the MV Accelerator family, then reads
-- the requested lake inventory and the fully-qualified target. An explicit
-- refresh in the replacement process advances the same target.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.orders (k1 INT NOT NULL, v1 BIGINT) WITH (format_version = 3);
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES ROW(1, 10), ROW(2, 20);
USE ice_rest.ns_${uuid0};
CREATE MATERIALIZED VIEW orders_mv WITH (primary_key = ARRAY['k1']) AS SELECT k1, v1 FROM orders;

-- query 2
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW orders_mv;

-- query 3
-- @retry_count=30
-- @retry_interval_ms=500
-- @skip_result_check=true
-- @result_contains=10
SELECT k1, v1 FROM orders_mv ORDER BY k1;

-- query 4
-- The runner-owned restart happens after the first publication is complete.
-- No wipe or rebuild directive is armed: the new FE must validate and retain
-- the persisted Accelerator projection against its exact lake source.
-- @restart_fe_after_step=true
-- @skip_result_check=true
SELECT 1;

-- query 5
-- The replacement FE requests the authorized lake inventory.
-- @skip_result_check=true
-- @result_rows_where=name=orders_mv
-- @result_rows_count=1
-- @result_rows_expect=manageability=MANAGEABLE
USE ice_rest.ns_${uuid0};
SELECT name, manageability FROM system.runtime.materialized_view_states
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}';

-- query 6
-- A fully-qualified target read avoids depending on the old session catalog
-- selection and proves the retained projection still resolves lake truth.
-- @retry_count=30
-- @retry_interval_ms=500
-- @skip_result_check=true
-- @result_contains=10
SELECT k1, v1 FROM ice_rest.ns_${uuid0}.orders_mv ORDER BY k1;

-- query 7
-- The retained projection does not carry an unsettled effect into the new FE.
-- @skip_result_check=true
-- @retry_count=40
-- @retry_interval_ms=250
-- @result_rows_where=name=orders_mv
-- @result_rows_count=1
-- @result_rows_expect=data_eligibility=SERVABLE
-- @result_rows_expect=unsettled_effects=NULL
SELECT name, data_eligibility, unsettled_effects FROM system.runtime.materialized_view_states
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' AND name = 'orders_mv';

-- query 8
-- @skip_result_check=true
-- @result_not_contains=ExplicitRebuildRequired
EXPLAIN REFRESH MATERIALIZED VIEW ice_rest.ns_${uuid0}.orders_mv;

-- query 9
-- The explicit statement advances the target in the replacement FE.
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES ROW(3, 30);
USE ice_rest.ns_${uuid0};
REFRESH MATERIALIZED VIEW orders_mv;

-- query 10
-- @retry_count=30
-- @retry_interval_ms=500
-- @skip_result_check=true
-- @result_contains=30
SELECT k1, v1 FROM ice_rest.ns_${uuid0}.orders_mv ORDER BY k1;

-- query 11
-- @cleanup=true
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};
DROP MATERIALIZED VIEW orders_mv;
DROP TABLE ice_rest.ns_${uuid0}.orders ;
DROP SCHEMA ice_rest.ns_${uuid0};
