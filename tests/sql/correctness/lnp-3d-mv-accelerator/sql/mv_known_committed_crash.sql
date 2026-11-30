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
-- @tags=mv,iceberg,rest,minio,lnp-3d,accelerator,known-committed,fe-crash
-- The runner kills FE only after the REST-backed lake publication is known
-- committed and observed, but before `MvReadinessPort::project_observed` can
-- CAS the Accelerator projection. Restart must rebuild from lake authority.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.orders (k1 INT NOT NULL, v1 BIGINT) WITH (format_version = 3);
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES ROW(1, 10), ROW(2, 20);
USE ice_rest.ns_${uuid0};
CREATE MATERIALIZED VIEW orders_mv WITH (primary_key = ARRAY['k1']) AS SELECT k1, v1 FROM orders;

-- query 2
-- @kill_fe_after_mv_known_committed_before_projector_cas=true
-- @expect_error=Trino transport failure
REFRESH MATERIALIZED VIEW ice_rest.ns_${uuid0}.orders_mv;

-- query 3
-- @retry_count=30
-- @retry_interval_ms=500
-- @skip_result_check=true
-- @result_contains=10
SELECT k1, v1 FROM ice_rest.ns_${uuid0}.orders_mv ORDER BY k1;

-- query 4
-- The lake publication survived the killed FE. The successor has no local
-- unsettled effect for this target.
-- @skip_result_check=true
-- @retry_count=40
-- @retry_interval_ms=250
-- @result_rows_where=name=orders_mv
-- @result_rows_count=1
-- @result_rows_expect=data_eligibility=SERVABLE
-- @result_rows_expect=unsettled_effects=NULL
SELECT name, data_eligibility, unsettled_effects FROM system.runtime.materialized_view_states
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' AND name = 'orders_mv';

-- query 5
-- @skip_result_check=true
-- @result_not_contains=ExplicitRebuildRequired
EXPLAIN REFRESH MATERIALIZED VIEW ice_rest.ns_${uuid0}.orders_mv;

-- query 6
-- @cleanup=true
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};
DROP MATERIALIZED VIEW orders_mv;
DROP TABLE ice_rest.ns_${uuid0}.orders ;
DROP SCHEMA ice_rest.ns_${uuid0};
