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

CREATE CATALOG IF NOT EXISTS "paimon_${suite_uuid0}" USING paimon WITH ("paimon.catalog.type" = 'filesystem', "warehouse" = '${paimon_warehouse}', "credential.object-store-metadata.consumer-role" = 'frontend', "credential.object-store-metadata.mode" = 'static', "credential.object-store-metadata.name" = '${paimon_object_store_credential_name}', "credential.object-store-metadata.generation" = '${paimon_object_store_credential_generation}', "credential.object-store-data.consumer-role" = 'backend', "credential.object-store-data.mode" = 'static', "credential.object-store-data.name" = '${paimon_object_store_credential_name}', "credential.object-store-data.generation" = '${paimon_object_store_credential_generation}', "aws.s3.endpoint" = '${oss_endpoint}', "aws.s3.region" = 'us-east-1', "aws.s3.enable_path_style_access" = 'true');

CREATE CATALOG IF NOT EXISTS "iceberg_paimon_${suite_uuid0}" USING iceberg
WITH (
    "iceberg.catalog.type" = 'rest',
    "iceberg.rest-catalog.uri" = '${iceberg_rest_uri}',
    "iceberg.rest-catalog.warehouse" = '${iceberg_rest_warehouse}',
    "credential.object-store-metadata.consumer-role" = 'frontend',
    "credential.object-store-metadata.mode" = '${iceberg_object_store_credential_mode}',
    "credential.object-store-metadata.name" = '${iceberg_object_store_metadata_credential_name}',
    "credential.object-store-metadata.generation" = '${iceberg_object_store_credential_generation}',
    "credential.object-store-data.consumer-role" = 'backend',
    "credential.object-store-data.mode" = '${iceberg_object_store_credential_mode}',
    "credential.object-store-data.name" = '${iceberg_object_store_data_credential_name}',
    "credential.object-store-data.generation" = '${iceberg_object_store_credential_generation}',
    "aws.s3.endpoint" = '${oss_endpoint}',
    "aws.s3.region" = '${oss_region}',
    "aws.s3.enable_path_style_access" = '${oss_path_style}'
);
