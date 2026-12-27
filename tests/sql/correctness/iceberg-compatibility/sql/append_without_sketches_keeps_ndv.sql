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

-- @order_sensitive=true
-- An append writes no sketches, as another engine would. Queries keep the older distinct count,
-- and the next NovaRocks INSERT continues from it.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA IF NOT EXISTS ice_rest_add_files.${case_db};
CREATE TABLE ice_rest_add_files.${case_db}.append_ndv_${uuid0} (id BIGINT) WITH (statistics_collect_on_write = true);
INSERT INTO ice_rest_add_files.${case_db}.append_ndv_${uuid0} VALUES 1, 2, 3;

-- query 2
-- @skip_result_check=true
ALTER TABLE ice_rest_add_files.${case_db}.append_ndv_${uuid0} SET PROPERTIES statistics_collect_on_write = false;
INSERT INTO ice_rest_add_files.${case_db}.append_ndv_${uuid0} VALUES 4, 5;
ALTER TABLE ice_rest_add_files.${case_db}.append_ndv_${uuid0} SET PROPERTIES statistics_collect_on_write = true;

-- query 3
-- @result_contains=SKETCHES 1:id=3 2:-
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' '${case_db}' 'append_ndv_${uuid0}' sketches

-- query 4
SHOW STATS FOR ice_rest_add_files.${case_db}.append_ndv_${uuid0};

-- query 5
-- @skip_result_check=true
INSERT INTO ice_rest_add_files.${case_db}.append_ndv_${uuid0} VALUES 6;

-- query 6
-- 4 and 5 were never measured. The next ANALYZE counts them.
SHOW STATS FOR ice_rest_add_files.${case_db}.append_ndv_${uuid0};

-- query 7
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ice_rest_add_files.${case_db}.append_ndv_${uuid0};
