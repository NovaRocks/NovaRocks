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

-- @sequential=true
-- @order_sensitive=true
-- @tags=mv,iceberg,lake_native,lifecycle
-- Exercise public Iceberg view versions while the private result table stays in place.

-- query 1
-- @skip_result_check=true
CREATE TABLE lifecycle_source (id BIGINT NOT NULL) WITH (format_version = 3);
INSERT INTO lifecycle_source VALUES ROW(1), ROW(2);
CREATE MATERIALIZED VIEW lifecycle_mv COMMENT 'report' AS SELECT id FROM lifecycle_source;
CREATE TABLE lifecycle_storage_address (name VARCHAR) WITH (format_version = 3);
INSERT INTO lifecycle_storage_address
SELECT storage_table FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = '${case_db}' AND name = 'lifecycle_mv';

-- query 2
SELECT starts_with(storage_table, '__novarocks_mv_storage_') AS private_storage,
       storage_schema = schema_name AS same_schema, comment
FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = '${case_db}' AND name = 'lifecycle_mv';

-- query 3
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW lifecycle_mv;
COMMENT ON COLUMN lifecycle_mv.id IS 'original';
COMMENT ON COLUMN lifecycle_mv.id IS 'temporary';
COMMENT ON COLUMN lifecycle_mv.id IS 'original';
COMMENT ON MATERIALIZED VIEW lifecycle_mv IS 'revised';

-- query 4
SELECT id FROM lifecycle_mv ORDER BY id;

-- query 5
-- @skip_result_check=true
CREATE OR REPLACE MATERIALIZED VIEW lifecycle_mv COMMENT 'alternate' AS
SELECT id + 100 AS id FROM lifecycle_source;

-- query 6
SELECT id FROM lifecycle_mv ORDER BY id;

-- query 7
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW lifecycle_mv;
CREATE OR REPLACE MATERIALIZED VIEW lifecycle_mv COMMENT 'original definition' AS
SELECT id FROM lifecycle_source;
REFRESH MATERIALIZED VIEW lifecycle_mv;
ALTER MATERIALIZED VIEW lifecycle_mv RENAME TO lifecycle_report;

-- query 8
SELECT id FROM lifecycle_report ORDER BY id;

-- query 9
SELECT v.storage_table = address.name AS retained_storage, v.name, v.comment
FROM system.metadata.materialized_views v
CROSS JOIN lifecycle_storage_address address
WHERE v.catalog_name = 'ice_rest' AND v.schema_name = '${case_db}'
  AND v.name = 'lifecycle_report';

-- query 10
SELECT count(*) AS hidden_backing_tables
FROM ice_rest.information_schema.tables
WHERE table_schema = '${case_db}' AND starts_with(table_name, '__novarocks_mv_');

-- query 11
-- @skip_result_check=true
DROP MATERIALIZED VIEW lifecycle_report;

-- query 12
SELECT count(*) AS public_views
FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = '${case_db}'
  AND name IN ('lifecycle_mv', 'lifecycle_report');

-- query 13
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS lifecycle_report;
DROP MATERIALIZED VIEW IF EXISTS lifecycle_mv;
DROP TABLE IF EXISTS lifecycle_storage_address;
DROP TABLE IF EXISTS lifecycle_source;
