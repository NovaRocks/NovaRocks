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
-- @tags=mv,iceberg,rest,minio,storage-contract,configuration
-- Storage changes preserve the current publication and its document graph.

-- query 1
-- @skip_result_check=true
CREATE CATALOG mvcfg_${uuid0} USING iceberg WITH ("iceberg.catalog.type" = 'rest', "uri" = '${iceberg_rest_uri}', "warehouse" = '${iceberg_rest_warehouse}', "credential.object-store-metadata.consumer-role" = 'frontend', "credential.object-store-metadata.mode" = '${iceberg_object_store_credential_mode}', "credential.object-store-metadata.name" = '${iceberg_object_store_metadata_credential_name}', "credential.object-store-metadata.generation" = '${iceberg_object_store_credential_generation}', "credential.object-store-data.consumer-role" = 'backend', "credential.object-store-data.mode" = '${iceberg_object_store_credential_mode}', "credential.object-store-data.name" = '${iceberg_object_store_data_credential_name}', "credential.object-store-data.generation" = '${iceberg_object_store_credential_generation}', "aws.s3.endpoint" = '${oss_endpoint}', "aws.s3.region" = '${oss_region}', "aws.s3.enable_path_style_access" = '${oss_path_style}');

-- query 2
-- @skip_result_check=true
CREATE SCHEMA mvcfg_${uuid0}.ns_${uuid0};

-- query 3
-- @skip_result_check=true
CREATE TABLE mvcfg_${uuid0}.ns_${uuid0}.fact (k VARCHAR, v BIGINT) WITH (format_version = 3);

-- query 4
-- @skip_result_check=true
INSERT INTO mvcfg_${uuid0}.ns_${uuid0}.fact VALUES ROW('east', 10);

-- query 5
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.mv_config,publications=0,slot-changes=0
USE mvcfg_${uuid0}.ns_${uuid0};
CREATE MATERIALIZED VIEW mv_config AS SELECT k, v FROM fact;

-- query 6
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.mv_config,publications=1,slot-changes=0,full-refreshes=1
REFRESH MATERIALIZED VIEW mv_config;

-- query 7
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.mv_config,publications=1,slot-changes=0,full-refreshes=1,table-commits=3
ALTER MATERIALIZED VIEW mv_config SET PROPERTIES gc_enabled = false;

-- query 8
-- @result_contains=gc_enabled = FALSE
-- @result_not_contains=refresh_policy
SHOW CREATE MATERIALIZED VIEW mv_config;

-- query 9
-- @expect_update_count=0
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.mv_config,publications=1,slot-changes=0,full-refreshes=1,table-commits=3
REFRESH MATERIALIZED VIEW mv_config;

-- query 10
-- @result_contains=east
-- @result_contains=10
SELECT k, v FROM mv_config ORDER BY k, v;

-- query 11
-- @cleanup=true
-- @skip_result_check=true
USE mvcfg_${uuid0}.ns_${uuid0};
DROP MATERIALIZED VIEW mv_config;
DROP TABLE mvcfg_${uuid0}.ns_${uuid0}.fact ;
DROP SCHEMA mvcfg_${uuid0}.ns_${uuid0};
DROP CATALOG mvcfg_${uuid0};
