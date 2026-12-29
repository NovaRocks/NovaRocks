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
-- Validate REST updateRefs commit: CREATE BRANCH/TAG, branch-qualified write,
-- DROP BRANCH/TAG. v3 (row-lineage) is required for branch writes.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.iceberg_rest_ref_db_${uuid0};

-- query 2
-- @skip_result_check=true
CREATE TABLE ice_rest.iceberg_rest_ref_db_${uuid0}.t_ref_${uuid0} (id INT, v INT) WITH (format_version = 3);

-- query 3
-- @skip_result_check=true
INSERT INTO ice_rest.iceberg_rest_ref_db_${uuid0}.t_ref_${uuid0} VALUES ROW(1, 10), ROW(2, 20);

-- query 4
-- @skip_trino=Trino cannot create Iceberg branches.
-- @skip_result_check=true
CREATE BRANCH dev IN TABLE ice_rest.iceberg_rest_ref_db_${uuid0}.t_ref_${uuid0};

-- query 5
-- @skip_trino=Trino cannot create Iceberg tags.
-- @skip_result_check=true
ALTER TABLE ice_rest.iceberg_rest_ref_db_${uuid0}.t_ref_${uuid0} EXECUTE create_tag(name => 'release_v1', replace => false, if_not_exists => false);

-- query 6
-- @skip_trino=The branch or tag exists only in NovaRocks.
-- @skip_result_check=true
INSERT INTO ice_rest.iceberg_rest_ref_db_${uuid0}.t_ref_${uuid0} @dev VALUES (3, 30);

-- query 7
-- main is unchanged: 2 rows.
SELECT id, v
  FROM ice_rest.iceberg_rest_ref_db_${uuid0}.t_ref_${uuid0}
  FOR VERSION AS OF 'main' ORDER BY id;

-- query 8
-- @skip_trino=The branch or tag exists only in NovaRocks.
-- dev now has 3 rows.
SELECT id, v
  FROM ice_rest.iceberg_rest_ref_db_${uuid0}.t_ref_${uuid0}
  FOR VERSION AS OF 'dev' ORDER BY id;

-- query 9
-- @skip_trino=The branch or tag exists only in NovaRocks.
-- @expect_error_tier=target
-- @expect_sql_code=sql.analyze.invalid_argument
-- @expect_sql_phase=Analyze
-- @expect_error_at=1:1
-- @expect_error=release_v1 is a tag, not a branch
INSERT INTO ice_rest.iceberg_rest_ref_db_${uuid0}.t_ref_${uuid0} @release_v1 VALUES (4,40);

-- query 10
-- @skip_trino=The branch or tag exists only in NovaRocks.
-- @expect_error_tier=target
-- @expect_sql_code=query.execution.invalid_data
-- @expect_sql_phase=Execution
-- @expect_error=release_v1 is a tag, not a branch
UPDATE ice_rest.iceberg_rest_ref_db_${uuid0}.t_ref_${uuid0} @release_v1 SET v=99 WHERE id=1;

-- query 11
-- @skip_trino=The branch or tag exists only in NovaRocks.
-- @expect_error_tier=target
-- @expect_sql_code=query.execution.invalid_data
-- @expect_sql_phase=Execution
-- @expect_error=release_v1 is a tag, not a branch
DELETE FROM ice_rest.iceberg_rest_ref_db_${uuid0}.t_ref_${uuid0} @release_v1 WHERE id=1;

-- query 12
-- @skip_trino=The branch or tag exists only in NovaRocks.
-- @expect_error_tier=target
-- @expect_sql_code=query.execution.invalid_data
-- @expect_sql_phase=Execution
-- @expect_error=release_v1 is a tag, not a branch
MERGE INTO ice_rest.iceberg_rest_ref_db_${uuid0}.t_ref_${uuid0} @release_v1 t USING (SELECT 1 AS id) s ON t.id=s.id WHEN MATCHED THEN UPDATE SET v=99;

-- query 13
-- @skip_trino=The branch or tag exists only in NovaRocks.
SELECT id, v FROM ice_rest.iceberg_rest_ref_db_${uuid0}.t_ref_${uuid0} FOR VERSION AS OF 'release_v1' ORDER BY id;

-- query 14
-- @skip_trino=Trino cannot create Iceberg branches.
-- @skip_result_check=true
DROP BRANCH dev IN TABLE ice_rest.iceberg_rest_ref_db_${uuid0}.t_ref_${uuid0};

-- query 15
-- @skip_trino=Trino cannot create Iceberg tags.
-- @skip_result_check=true
ALTER TABLE ice_rest.iceberg_rest_ref_db_${uuid0}.t_ref_${uuid0} EXECUTE drop_tag(name => 'release_v1', if_exists => false);

-- query 16
-- @skip_trino=Trino cannot create Iceberg branches.
-- @skip_result_check=true
-- Idempotent IF EXISTS after DROP.
DROP BRANCH IF EXISTS dev IN TABLE ice_rest.iceberg_rest_ref_db_${uuid0}.t_ref_${uuid0};

-- query 17
-- @skip_result_check=true
DROP TABLE ice_rest.iceberg_rest_ref_db_${uuid0}.t_ref_${uuid0};

-- query 18
-- @skip_result_check=true
DROP SCHEMA ice_rest.iceberg_rest_ref_db_${uuid0};
