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

-- query 1
-- @skip_result_check=true
CREATE TABLE t (id BIGINT) WITH (format_version = 2);
INSERT INTO t VALUES 1,2;
CREATE VIEW ordinary_view AS SELECT id FROM t;
CREATE MATERIALIZED VIEW m AS SELECT id FROM t;
REFRESH MATERIALIZED VIEW m;

-- query 2
SELECT id FROM m ORDER BY id;

-- query 3
SELECT t.table_name, CASE WHEN v.name IS NOT NULL THEN 'MV'
                          WHEN t.table_type = 'VIEW' THEN 'VIEW'
                          ELSE 'TABLE' END AS relation_kind
FROM ice_rest.information_schema.tables t
LEFT JOIN system.metadata.materialized_views v
  ON v.catalog_name = t.table_catalog AND v.schema_name = t.table_schema AND v.name = t.table_name
WHERE t.table_catalog = 'ice_rest' AND t.table_schema = '${case_db}' ORDER BY t.table_name;

-- query 4
-- @skip_result_check=true
INSERT INTO t VALUES 3;
REFRESH MATERIALIZED VIEW m;

-- query 5
SELECT id FROM m ORDER BY id;

-- query 6
-- @skip_result_check=true
CREATE MATERIALIZED VIEW m_tmp GRACE PERIOD INTERVAL '1' DAY
WITH (format = 'PARQUET') AS SELECT id FROM t WHERE id > 1;

-- query 7
SELECT t.table_name, CASE WHEN v.name IS NOT NULL THEN 'MV'
                          WHEN t.table_type = 'VIEW' THEN 'VIEW'
                          ELSE 'TABLE' END AS relation_kind
FROM ice_rest.information_schema.tables t
LEFT JOIN system.metadata.materialized_views v
  ON v.catalog_name = t.table_catalog AND v.schema_name = t.table_schema AND v.name = t.table_name
WHERE t.table_catalog = 'ice_rest' AND t.table_schema = '${case_db}' ORDER BY t.table_name;

-- query 8
-- @skip_result_check=true
ALTER MATERIALIZED VIEW m RENAME TO m_backup;

-- query 9
SELECT t.table_name, CASE WHEN v.name IS NOT NULL THEN 'MV'
                          WHEN t.table_type = 'VIEW' THEN 'VIEW'
                          ELSE 'TABLE' END AS relation_kind
FROM ice_rest.information_schema.tables t
LEFT JOIN system.metadata.materialized_views v
  ON v.catalog_name = t.table_catalog AND v.schema_name = t.table_schema AND v.name = t.table_name
WHERE t.table_catalog = 'ice_rest' AND t.table_schema = '${case_db}' ORDER BY t.table_name;

-- query 10
-- @skip_result_check=true
ALTER MATERIALIZED VIEW m_tmp RENAME TO m;
REFRESH MATERIALIZED VIEW m;

-- query 11
SELECT t.table_name, CASE WHEN v.name IS NOT NULL THEN 'MV'
                          WHEN t.table_type = 'VIEW' THEN 'VIEW'
                          ELSE 'TABLE' END AS relation_kind
FROM ice_rest.information_schema.tables t
LEFT JOIN system.metadata.materialized_views v
  ON v.catalog_name = t.table_catalog AND v.schema_name = t.table_schema AND v.name = t.table_name
WHERE t.table_catalog = 'ice_rest' AND t.table_schema = '${case_db}' ORDER BY t.table_name;

-- query 12
SELECT id FROM m ORDER BY id;

-- query 13
SELECT id FROM m_backup ORDER BY id;

-- query 14
-- @result_not_contains=WHERE
-- @result_contains=SELECT id FROM t
SHOW CREATE MATERIALIZED VIEW m_backup;

-- query 15
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS m_backup;
DROP MATERIALIZED VIEW IF EXISTS m_backup;

-- query 16
SELECT t.table_name, CASE WHEN v.name IS NOT NULL THEN 'MV'
                          WHEN t.table_type = 'VIEW' THEN 'VIEW'
                          ELSE 'TABLE' END AS relation_kind
FROM ice_rest.information_schema.tables t
LEFT JOIN system.metadata.materialized_views v
  ON v.catalog_name = t.table_catalog AND v.schema_name = t.table_schema AND v.name = t.table_name
WHERE t.table_catalog = 'ice_rest' AND t.table_schema = '${case_db}' ORDER BY t.table_name;

-- query 17
-- @skip_result_check=true
CREATE OR REPLACE MATERIALIZED VIEW m GRACE PERIOD INTERVAL '0' SECOND
WITH (format = 'PARQUET') AS SELECT id FROM t WHERE id = 1;
REFRESH MATERIALIZED VIEW m;

-- query 18
-- @result_contains=GRACE PERIOD INTERVAL '0 0:00:00' DAY TO SECOND
-- @result_contains=format = 'PARQUET'
SHOW CREATE MATERIALIZED VIEW m;

-- query 19
SELECT id FROM m ORDER BY id;

-- query 20
-- @skip_result_check=true
CREATE OR REPLACE MATERIALIZED VIEW m AS SELECT id FROM t WHERE id = 3;
REFRESH MATERIALIZED VIEW m;

-- query 21
-- @result_not_contains=GRACE PERIOD
-- @result_contains=SELECT id FROM t WHERE id = 3
SHOW CREATE MATERIALIZED VIEW m;

-- query 22
SELECT id FROM m ORDER BY id;

-- query 23
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS m_backup;
DROP MATERIALIZED VIEW IF EXISTS m_tmp;
DROP MATERIALIZED VIEW IF EXISTS m;
DROP VIEW IF EXISTS ordinary_view;
DROP TABLE IF EXISTS t;
