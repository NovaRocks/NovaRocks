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
-- Correctness owner: materialized-view. Trino A06/D05/D07/D09/D11/D18
-- and E08/E12/E14 provide independent schemas, states and lookup rules.
-- Storage is the MV's own table and definition preserves the original SQL.
-- The suite owns a private REST fixture; this case owns and drops its MV
-- before its base table. No candidate output is used to construct the golden.

-- query 1
-- The schema bounds the listing to this case, so a damaged view elsewhere cannot fail it.
SELECT * FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = '${case_db}' AND false;

-- query 2
-- @skip_result_check=true
CREATE TABLE system_base (k1 INT NOT NULL, v2 BIGINT) WITH (format_version = 3);
INSERT INTO system_base VALUES ROW(1, 10);
CREATE MATERIALIZED VIEW system_mv AS SELECT k1, v2 FROM system_base;

-- query 3
SELECT name, freshness, last_fresh_time, comment,
       storage_catalog = catalog_name AND storage_schema = schema_name
           AND substr(storage_table, 1, 23) = '__novarocks_mv_storage_' AS private_storage
FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest'
  AND schema_name = '${case_db}' AND name = 'system_mv';

-- query 4
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW system_mv;

-- query 5
SELECT name, freshness, last_fresh_time
FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest'
  AND schema_name = '${case_db}' AND name = 'system_mv';

-- query 6
-- @skip_result_check=true
INSERT INTO system_base VALUES ROW(2, 20);

-- query 7
SELECT name, freshness, last_fresh_time IS NOT NULL AS change_recorded
FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest'
  AND schema_name = '${case_db}' AND name = 'system_mv';

-- query 8
SELECT definition = 'SELECT k1, v2 FROM system_base' AS saved_definition
FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest'
  AND schema_name = '${case_db}' AND name = 'system_mv';

-- query 9
SELECT table_name, table_type
FROM ice_rest.information_schema.tables
WHERE table_schema = '${case_db}'
ORDER BY table_name;

-- query 10
SELECT table_name, table_type
FROM system.information_schema.tables
WHERE table_schema = 'metadata' AND table_name = 'materialized_views';

-- query 11
-- @skip_result_check=true
USE system.metadata;

-- query 12
SELECT count() AS mv_count FROM materialized_views
WHERE schema_name = '${case_db}' AND name = 'system_mv';

-- query 13
SELECT name, freshness FROM system.metadata.materialized_views
WHERE catalog_name = 'trc_no_such_catalog';

-- query 14
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
DELETE FROM ice_rest.${case_db}.system_base
WHERE k1 IN (
  SELECT CAST(1 AS integer) FROM system.information_schema.tables
  WHERE table_schema = 'metadata' AND table_name = 'materialized_views'
);

-- query 15
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
UPDATE ice_rest.${case_db}.system_base SET v2 = 999
WHERE k1 IN (
  SELECT CAST(1 AS integer) FROM system.information_schema.tables
  WHERE table_schema = 'metadata' AND table_name = 'materialized_views'
);

-- query 16
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
MERGE INTO ice_rest.${case_db}.system_base AS t
USING (
  SELECT CAST(1 AS integer) AS k1, CAST(999 AS bigint) AS v2
  FROM system.information_schema.tables
  WHERE table_schema = 'metadata' AND table_name = 'materialized_views'
) AS s ON t.k1 = s.k1
WHEN MATCHED THEN UPDATE SET v2 = s.v2;

-- query 17
SELECT k1, v2 FROM ice_rest.${case_db}.system_base ORDER BY k1;

-- query 18
-- @skip_result_check=true
USE ice_rest.${case_db};
CREATE MATERIALIZED VIEW self_listing AS
SELECT name FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = '${case_db}' AND name = 'self_listing';
REFRESH MATERIALIZED VIEW self_listing;
CREATE MATERIALIZED VIEW table_listing AS
SELECT table_name FROM ice_rest.information_schema.tables
WHERE table_schema = '${case_db}' AND table_name = 'system_base';
REFRESH MATERIALIZED VIEW table_listing;
CREATE MATERIALIZED VIEW history_size AS
SELECT count(*) AS n FROM "system_base$snapshots";
REFRESH MATERIALIZED VIEW history_size;

-- query 19
SELECT name FROM self_listing;

-- query 20
SELECT table_name FROM table_listing;

-- query 21
SELECT n FROM history_size;

-- query 22
SELECT name, freshness, last_fresh_time IS NOT NULL AS has_start
FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = '${case_db}'
  AND name IN ('self_listing', 'history_size', 'table_listing') ORDER BY name;

-- query 23
-- @result_contains=Reason: DependencyFreshnessUnknown
EXPLAIN REFRESH MATERIALIZED VIEW history_size;

-- query 24
-- @skip_result_check=true
INSERT INTO system_base VALUES (3,30);
REFRESH MATERIALIZED VIEW history_size;

-- query 25
SELECT n FROM history_size;

-- query 26
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS history_size;
DROP MATERIALIZED VIEW IF EXISTS table_listing;
DROP MATERIALIZED VIEW IF EXISTS self_listing;
DROP MATERIALIZED VIEW IF EXISTS system_mv;
DROP TABLE IF EXISTS system_base ;
