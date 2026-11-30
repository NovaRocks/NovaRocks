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
CREATE TABLE state_base (k BIGINT NOT NULL, v BIGINT) WITH (format_version = 3);
INSERT INTO state_base VALUES ROW(1, 10), ROW(2, 20);
CREATE MATERIALIZED VIEW state_first AS SELECT k, v FROM state_base;
CREATE MATERIALIZED VIEW state_second AS SELECT k, v FROM state_base;

-- query 2
SELECT name, last_refresh_time, last_refresh_rows, manageability, manageability_reason,
       base_tables[1] = concat(catalog_name, '.', schema_name, '.state_base') AS base_identity_matches,
       upstream_materialized_views, length(target_uuid) = 36 AS valid_uuid, data_eligibility
FROM system.runtime.materialized_view_states
WHERE catalog_name = 'materialized_view_cat_${suite_uuid0}' AND schema_name = '${case_db}'
ORDER BY name;

-- query 3
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
SELECT refresh_policy FROM system.runtime.materialized_view_states;

-- query 4
SELECT name, length(target_uuid) = 36 AS valid_uuid, data_eligibility
FROM system.runtime.materialized_view_states
WHERE catalog_name = 'materialized_view_cat_${suite_uuid0}' AND schema_name = '${case_db}' AND name = 'state_second';

-- query 5
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW state_first;

-- query 6
SELECT name, last_refresh_time IS NOT NULL AS has_publication_prepared_time, last_refresh_rows, data_eligibility
FROM system.runtime.materialized_view_states
WHERE catalog_name = 'materialized_view_cat_${suite_uuid0}' AND schema_name = '${case_db}' AND name = 'state_first';

-- query 7
-- @expect_update_count=0
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW state_first;

-- query 8
SELECT table_name FROM system.information_schema.tables
WHERE table_schema = 'runtime' AND table_name = 'materialized_view_states';

-- query 9
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS state_first;
DROP MATERIALIZED VIEW IF EXISTS state_second;
DROP TABLE IF EXISTS state_base;
