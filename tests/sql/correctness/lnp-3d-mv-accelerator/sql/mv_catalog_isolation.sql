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
-- A corrupt REST response fails an exact target observation. The other table
-- remains usable and a later exact observation sees the original publication.

-- query 1
-- @skip_result_check=true
CREATE CATALOG lnp3d_pkg_${uuid0} USING iceberg WITH ("iceberg.catalog.type" = 'rest', "uri" = '${iceberg_rest_uri}', "warehouse" = '${iceberg_rest_warehouse}', "credential.object-store-metadata.consumer-role" = 'frontend', "credential.object-store-metadata.mode" = '${iceberg_object_store_credential_mode}', "credential.object-store-metadata.name" = '${iceberg_object_store_metadata_credential_name}', "credential.object-store-metadata.generation" = '${iceberg_object_store_credential_generation}', "credential.object-store-data.consumer-role" = 'backend', "credential.object-store-data.mode" = '${iceberg_object_store_credential_mode}', "credential.object-store-data.name" = '${iceberg_object_store_data_credential_name}', "credential.object-store-data.generation" = '${iceberg_object_store_credential_generation}', "aws.s3.endpoint" = '${oss_endpoint}', "aws.s3.region" = '${oss_region}', "aws.s3.enable_path_style_access" = '${oss_path_style}');
CREATE SCHEMA lnp3d_pkg_${uuid0}.ns_${uuid0};
CREATE TABLE lnp3d_pkg_${uuid0}.ns_${uuid0}.z_source (k1 INT NOT NULL, v1 BIGINT) WITH (format_version = 3);
INSERT INTO lnp3d_pkg_${uuid0}.ns_${uuid0}.z_source VALUES ROW(1, 10);
USE lnp3d_pkg_${uuid0}.ns_${uuid0};
CREATE MATERIALIZED VIEW a_mv WITH (primary_key = ARRAY['k1']) AS SELECT k1, v1 FROM z_source;
REFRESH MATERIALIZED VIEW a_mv;

-- query 2
-- @restart_fe_after_step=true
-- @skip_result_check=true
SELECT 1;

-- query 3
-- @publication_catalog_fault=table-load,corrupt-package
-- @publication_catalog_fault_target=namespace=ns_${uuid0},table=a_mv
-- @expect_trino_error=REMOTE_TASK_ERROR,INTERNAL_ERROR
-- @expect_error=[query.execution.dependency] pure compilation failed in its source domain
SELECT name FROM system.runtime.materialized_view_states
WHERE catalog_name = 'lnp3d_pkg_${uuid0}' AND schema_name = 'ns_${uuid0}' AND name = 'a_mv';

-- query 4
-- @skip_result_check=true
-- @result_rows_where=k1=1
-- @result_rows_count=1
-- @result_rows_expect=v1=10
SELECT k1, v1 FROM lnp3d_pkg_${uuid0}.ns_${uuid0}.z_source;

-- query 5
-- @skip_result_check=true
-- @result_contains=a_mv
USE lnp3d_pkg_${uuid0}.ns_${uuid0};
SELECT name, manageability FROM system.runtime.materialized_view_states
WHERE catalog_name = 'lnp3d_pkg_${uuid0}' AND schema_name = 'ns_${uuid0}' AND name = 'a_mv';

-- query 6
-- @skip_result_check=true
-- @retry_count=40
-- @retry_interval_ms=250
-- @result_rows_where=name=a_mv
-- @result_rows_count=1
-- @result_rows_expect=data_eligibility=SERVABLE
SELECT name, data_eligibility, unsettled_effects FROM system.runtime.materialized_view_states
WHERE catalog_name = 'lnp3d_pkg_${uuid0}' AND schema_name = 'ns_${uuid0}' AND name = 'a_mv';

-- query 7
-- @skip_result_check=true
-- @result_not_contains=ExplicitRebuildRequired
EXPLAIN REFRESH MATERIALIZED VIEW lnp3d_pkg_${uuid0}.ns_${uuid0}.a_mv;

-- query 8
-- @cleanup=true
-- @skip_result_check=true
USE lnp3d_pkg_${uuid0}.ns_${uuid0};
DROP MATERIALIZED VIEW a_mv;
DROP TABLE lnp3d_pkg_${uuid0}.ns_${uuid0}.z_source ;
DROP SCHEMA lnp3d_pkg_${uuid0}.ns_${uuid0};
DROP CATALOG lnp3d_pkg_${uuid0};
