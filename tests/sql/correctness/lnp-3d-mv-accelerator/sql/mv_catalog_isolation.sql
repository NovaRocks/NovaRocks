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
-- @tags=mv,iceberg,rest,minio,lnp-3d,accelerator,package-isolation
-- A corrupt document package quarantines only its exact target. The state table keeps
-- a diagnostic row with UNAVAILABLE; a fault-free sweep restores it.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.z_source (k1 INT NOT NULL, v1 BIGINT) WITH (format_version = 3);
INSERT INTO ice_rest.ns_${uuid0}.z_source VALUES ROW(1, 10);
USE ice_rest.ns_${uuid0};
CREATE MATERIALIZED VIEW a_mv WITH (primary_key = ARRAY['k1'], refresh_policy = 'INTERVAL', refresh_interval = '1h') AS SELECT k1, v1 FROM z_source;
REFRESH MATERIALIZED VIEW a_mv;

-- query 2
-- Bind the fault to this case's exact MV package; startup request order
-- does not determine which table reaches the proxy first.
-- @publication_catalog_fault=table-load,corrupt-package
-- @publication_catalog_fault_target=namespace=ns_${uuid0},table=a_mv
-- @publication_catalog_fault_timing=after-frontend-exit
-- @restart_fe_after_step=true
-- @skip_result_check=true
SELECT 1;

-- query 3
-- @skip_result_check=true
-- @result_contains=a_mv
-- @result_contains=UNAVAILABLE
USE ice_rest.ns_${uuid0};
SELECT name, manageability, manageability_reason FROM system.runtime.materialized_view_states WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}';

-- query 4
-- @restart_fe_after_step=true
-- @skip_result_check=true
SELECT 1;

-- query 5
-- @skip_result_check=true
-- @result_contains=a_mv
USE ice_rest.ns_${uuid0};
SELECT name, manageability, manageability_reason FROM system.runtime.materialized_view_states WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}';

-- query 6
-- @skip_result_check=true
-- @retry_count=40
-- @retry_interval_ms=250
-- @result_rows_where=Property=UnsettledEffects
-- @result_rows_count=1
-- @result_rows_expect=Value=0
-- @result_not_contains=AWAITING_EFFECT_SETTLEMENT
CALL novarocks_mv_management_status('ice_rest', 'ns_${uuid0}', 'a_mv');

-- query 7
-- @skip_result_check=true
-- @result_not_contains=ExplicitRebuildRequired
EXPLAIN REFRESH MATERIALIZED VIEW ice_rest.ns_${uuid0}.a_mv;

-- query 8
-- @cleanup=true
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};
DROP MATERIALIZED VIEW a_mv;
DROP TABLE ice_rest.ns_${uuid0}.z_source ;
DROP SCHEMA ice_rest.ns_${uuid0};
