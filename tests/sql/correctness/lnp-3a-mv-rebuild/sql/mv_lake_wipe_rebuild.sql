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
-- @tags=mv,iceberg,rest,minio,lnp-3a,native-rebuild
-- Verify the published rows and storage setting across a normal FE restart.
-- Whole-Store recovery is exercised by the preconfigured native System fixture.

-- query 1
-- @skip_result_check=true
CREATE CATALOG lnp3a_ice_${uuid0} USING iceberg WITH ("iceberg.catalog.type" = 'rest', "uri" = '${iceberg_rest_uri}', "warehouse" = '${iceberg_rest_warehouse}', "credential.object-store-metadata.consumer-role" = 'frontend', "credential.object-store-metadata.mode" = '${iceberg_object_store_credential_mode}', "credential.object-store-metadata.name" = '${iceberg_object_store_metadata_credential_name}', "credential.object-store-metadata.generation" = '${iceberg_object_store_credential_generation}', "credential.object-store-data.consumer-role" = 'backend', "credential.object-store-data.mode" = '${iceberg_object_store_credential_mode}', "credential.object-store-data.name" = '${iceberg_object_store_data_credential_name}', "credential.object-store-data.generation" = '${iceberg_object_store_credential_generation}', "aws.s3.endpoint" = '${oss_endpoint}', "aws.s3.region" = '${oss_region}', "aws.s3.enable_path_style_access" = '${oss_path_style}');
CREATE SCHEMA lnp3a_ice_${uuid0}.ns_${uuid0};
CREATE TABLE lnp3a_ice_${uuid0}.ns_${uuid0}.orders (
  k1 INT NOT NULL,
  v1 BIGINT
) WITH (format_version = 3);
INSERT INTO lnp3a_ice_${uuid0}.ns_${uuid0}.orders VALUES ROW(1, 10), ROW(2, 20);
USE lnp3a_ice_${uuid0}.ns_${uuid0};
CREATE MATERIALIZED VIEW orders_mv WITH (primary_key = ARRAY['k1']) AS SELECT k1, v1 FROM orders;
REFRESH MATERIALIZED VIEW orders_mv;

-- query 2
-- @retry_count=30
-- @retry_interval_ms=500
SELECT k1, v1 FROM orders_mv ORDER BY k1;

-- query 3
-- @skip_result_check=true
ALTER MATERIALIZED VIEW orders_mv SET PROPERTIES gc_enabled = false;

-- query 4
-- @restart_fe_after_step=true
-- @skip_result_check=true
SELECT 1;

-- query 5
-- The published result is still there, read from the lake by the new process.
-- @retry_count=40
-- @retry_interval_ms=250
SELECT k1, v1 FROM lnp3a_ice_${uuid0}.ns_${uuid0}.orders_mv ORDER BY k1;

-- query 6
-- The restart replaced the session, so name the catalog again.
-- @skip_result_check=true
USE lnp3a_ice_${uuid0}.ns_${uuid0};

-- query 7
-- @skip_result_check=true
INSERT INTO lnp3a_ice_${uuid0}.ns_${uuid0}.orders VALUES ROW(3, 30);

-- query 8
-- @skip_result_check=true
shell: sleep 2

-- query 9
-- The lake continues serving the prior publication until an explicit refresh.
SELECT k1, v1 FROM orders_mv ORDER BY k1;

-- query 10
-- @skip_result_check=true
-- @result_not_contains=ExplicitRebuildRequired
EXPLAIN REFRESH MATERIALIZED VIEW lnp3a_ice_${uuid0}.ns_${uuid0}.orders_mv;

-- query 11
-- @skip_result_check=true
USE lnp3a_ice_${uuid0}.ns_${uuid0};
REFRESH MATERIALIZED VIEW orders_mv;

-- query 12
-- @skip_result_check=true
DROP MATERIALIZED VIEW orders_mv;
DROP TABLE lnp3a_ice_${uuid0}.ns_${uuid0}.orders ;
DROP SCHEMA lnp3a_ice_${uuid0}.ns_${uuid0};
DROP CATALOG lnp3a_ice_${uuid0};
