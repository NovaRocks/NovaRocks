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

-- Test Objective:
-- 1. Validate CREATE TABLE ... LIKE copies the source schema on an Iceberg table.
-- 2. Verify INSERT into the LIKE'd table works and the row count is correct.

-- query 1
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.src;
DROP TABLE IF EXISTS ${case_db}.dst;
CREATE TABLE ${case_db}.src (
  id INT,
  name VARCHAR,
  v BIGINT
) COMMENT 'source-table';
CREATE TABLE ${case_db}.dst (LIKE ${case_db}.src);

-- query 2
-- @result_contains=id integer
-- @result_contains=name varchar
-- @result_contains=v bigint
-- @result_contains=format = 'PARQUET'
-- @result_contains=format_version = 2
SHOW CREATE TABLE ${case_db}.dst;

-- query 3
-- @skip_result_check=true
INSERT INTO ${case_db}.dst VALUES ROW(1, 'alice', 100), ROW(2, 'bob', 200);

-- query 4
SELECT count(1) AS n FROM ${case_db}.dst;

-- query 5
-- @skip_result_check=true
ALTER TABLE IF EXISTS ${case_db}.absent ADD COLUMN extra BIGINT;
ALTER TABLE IF EXISTS ${case_db}.absent ALTER COLUMN id SET DATA TYPE BIGINT;
ALTER TABLE IF EXISTS ${case_db}.absent ALTER COLUMN id DROP NOT NULL;
ALTER TABLE IF EXISTS ${case_db}.dst ADD COLUMN IF NOT EXISTS note VARCHAR;
ALTER TABLE IF EXISTS ${case_db}.dst ADD COLUMN IF NOT EXISTS note BIGINT;
ALTER TABLE IF EXISTS ${case_db}.dst RENAME COLUMN IF EXISTS note TO remark;
ALTER TABLE IF EXISTS ${case_db}.dst RENAME COLUMN IF EXISTS note TO remark;

-- query 6
-- @result_contains=remark varchar
SHOW CREATE TABLE ${case_db}.dst;

-- query 7
-- @skip_result_check=true
ALTER TABLE IF EXISTS ${case_db}.dst DROP COLUMN IF EXISTS remark;
ALTER TABLE IF EXISTS ${case_db}.dst DROP COLUMN IF EXISTS remark;

-- query 8
SELECT id, name, v FROM ${case_db}.dst ORDER BY id;

-- query 9
-- @skip_result_check=true
CREATE TABLE ${case_db}.extra (n BIGINT DEFAULT 7 NOT NULL COMMENT 'copied') WITH (format_version = 3);
CREATE TABLE ${case_db}.combined (
  prefix_col INTEGER,
  LIKE ${case_db}.src,
  middle_col INTEGER,
  LIKE ${case_db}.extra EXCLUDING PROPERTIES,
  suffix_col VARCHAR
) WITH (format_version = 3);
INSERT INTO ${case_db}.combined (prefix_col, id, name, v, middle_col, suffix_col)
VALUES (1, 2, 'three', 4, 5, 'last');

-- query 10
SELECT * FROM ${case_db}.combined;

-- query 11
-- @result_contains=COMMENT 'copied'
SHOW CREATE TABLE ${case_db}.combined;

-- query 12
-- @expect_trino_error=DUPLICATE_COLUMN_NAME,USER_ERROR
CREATE TABLE ${case_db}.collision (LIKE ${case_db}.src, LIKE ${case_db}.dst);

-- query 13
-- @skip_result_check=true
CREATE TABLE ${case_db}.inherited (LIKE ${case_db}.extra INCLUDING PROPERTIES)
WITH (location = '${iceberg_rest_warehouse}/${case_db}/inherited');
INSERT INTO ${case_db}.inherited VALUES (42);

-- query 14
-- @result_contains=format_version = 3
SHOW CREATE TABLE ${case_db}.inherited;
