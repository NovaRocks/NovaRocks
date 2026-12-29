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
-- Test Objective: Preserve Decimal cast policy, persistence admission, and outer-join NULL behavior.

-- query 1
-- @skip_result_check=true
SET SESSION novarocks_sql_mode = '32';
CREATE TABLE ${case_db}.decimal_error_policy (k INT,a DECIMAL(38,0),b DECIMAL(2,1)) WITH (format_version = 3);
INSERT INTO ${case_db}.decimal_error_policy VALUES
ROW(1,1,1.0),ROW(2,CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0)),0.1),ROW(3,NULL,0.0),ROW(4,0,0.0);

-- query 2
SELECT TRY_CAST(1000000000 AS DECIMAL(9,0)) AS narrowed;

-- query 3
-- @skip_result_check=true
-- @expect_error_tier=target
-- @expect_sql_code=query.execution.numeric_out_of_range
-- @expect_sql_phase=Execution
-- @expect_error=[query.execution.numeric_out_of_range]
WITH SESSION novarocks_sql_mode = '34359738368' SELECT /*+ SET_VAR(sql_mode='34359738368') */ CAST(1000000000 AS DECIMAL(9,0)) AS narrowed;

-- query 4
SELECT TRY_CAST(CAST(999.995 AS DECIMAL(6,3)) AS DECIMAL(5,2)) AS carry;

-- query 5
-- @skip_result_check=true
-- @expect_error_tier=target
-- @expect_sql_code=query.execution.numeric_out_of_range
-- @expect_sql_phase=Execution
-- @expect_error=[query.execution.numeric_out_of_range]
WITH SESSION novarocks_sql_mode = 'ERROR_IF_OVERFLOW' SELECT /*+ SET_VAR(sql_mode='ERROR_IF_OVERFLOW') */ CAST(CAST(999.995 AS DECIMAL(6,3)) AS DECIMAL(5,2)) AS carry;

-- query 6
WITH SESSION novarocks_sql_mode = 'ERROR_IF_OVERFLOW' SELECT /*+ SET_VAR(sql_mode='ERROR_IF_OVERFLOW') */ CAST(NULL AS DECIMAL(5,2)) AS input_null;

-- query 7
WITH SESSION novarocks_sql_mode = 'ERROR_IF_OVERFLOW' SELECT /*+ SET_VAR(sql_mode='ERROR_IF_OVERFLOW') */ CAST(CAST(12.345 AS DECIMAL(5,3)) AS DECIMAL(4,2)) AS rounded;

-- query 8
-- The admitted query's policy applies to both UNION operands (ADR-0241).
WITH SESSION novarocks_sql_mode = 'ERROR_IF_OVERFLOW' SELECT 1 AS branch,CAST(NULL AS DECIMAL(38,0)) AS v UNION ALL SELECT 2 AS branch,CAST(CAST(2 AS INTEGER) AS DECIMAL(38,0)) AS v ORDER BY branch;

-- query 9
-- @skip_result_check=true
-- @expect_error_tier=target
-- @expect_sql_code=query.execution.numeric_out_of_range
-- @expect_sql_phase=Execution
-- @expect_error=[query.execution.numeric_out_of_range]
WITH SESSION novarocks_sql_mode = 'ERROR_IF_OVERFLOW' SELECT CAST(2 AS DECIMAL(9,0)) AS v UNION ALL SELECT CAST(a AS DECIMAL(9,0)) AS v FROM ${case_db}.decimal_error_policy WHERE k=2;

-- query 10
-- @skip_trino=default_catalog exists only in NovaRocks.
-- @skip_result_check=true
-- @expect_error=ERROR_IF_OVERFLOW is not captured
SET SESSION novarocks_sql_mode = 'ERROR_IF_OVERFLOW';
CREATE VIEW default_catalog.${case_db}.decimal_error_uncaptured_v AS SELECT /*+ SET_VAR(sql_mode='ERROR_IF_OVERFLOW') */ 1 AS v;

-- query 11
-- @skip_result_check=true
SET SESSION novarocks_sql_mode = '32';

-- query 12
-- @skip_result_check=true
-- @expect_error_tier=target
-- @expect_sql_code=query.execution.numeric_out_of_range
-- @expect_sql_phase=Execution
-- @expect_error=[query.execution.numeric_out_of_range]
WITH SESSION novarocks_sql_mode = 'ERROR_IF_OVERFLOW' SELECT /*+ SET_VAR(sql_mode='ERROR_IF_OVERFLOW') */ CAST(1.5241578766956256e27 AS DECIMAL(9,0)) AS narrowed;

-- query 13
-- @skip_result_check=true
-- @expect_error_tier=target
-- @expect_sql_code=query.execution.numeric_out_of_range
-- @expect_sql_phase=Execution
-- @expect_error=[query.execution.numeric_out_of_range]
WITH SESSION novarocks_sql_mode = 'ERROR_IF_OVERFLOW' SELECT /*+ SET_VAR(sql_mode='ERROR_IF_OVERFLOW') */ CAST(ARRAY[CAST(1000 AS DECIMAL(4,0))] AS ARRAY<DECIMAL(3,0)>) AS narrowed;

-- query 14
SELECT CAST(CAST(CAST(['1'] AS ARRAY<DECIMAL(4,0)>) AS ARRAY<DECIMAL(3,0)>)[1] AS VARCHAR) AS allowed_null_policy;

-- query 15
WITH SESSION novarocks_sql_mode = 'ERROR_IF_OVERFLOW' SELECT /*+ SET_VAR(sql_mode='ERROR_IF_OVERFLOW') */ CAST(CAST(CAST(['1'] AS ARRAY<DECIMAL(4,0)>) AS ARRAY<DECIMAL(4,0)>)[1] AS VARCHAR) AS same_physical_type;

-- query 16
-- @skip_result_check=true
-- @expect_error_tier=target
-- @expect_sql_code=query.execution.numeric_out_of_range
-- @expect_sql_phase=Execution
-- @expect_error=[query.execution.numeric_out_of_range]
WITH SESSION novarocks_sql_mode = 'ALLOW_THROW_EXCEPTION' SELECT /*+ SET_VAR(sql_mode='ALLOW_THROW_EXCEPTION') */ CAST(CAST(1000 AS DECIMAL(4,0)) AS DECIMAL(3,0)) AS legacy_cast;

-- query 17
-- @skip_trino=default_catalog exists only in NovaRocks.
-- @skip_result_check=true
CREATE VIEW default_catalog.${case_db}.decimal_error_allowed_v AS SELECT 1 AS n;

-- query 18
-- @skip_trino=default_catalog exists only in NovaRocks.
-- @skip_result_check=true
-- @expect_error=ERROR_IF_OVERFLOW is not captured
WITH SESSION novarocks_sql_mode = 'ERROR_IF_OVERFLOW' SELECT /*+ SET_VAR(sql_mode='ERROR_IF_OVERFLOW') */ n FROM default_catalog.${case_db}.decimal_error_allowed_v;

-- query 19
-- @skip_trino=default_catalog exists only in NovaRocks.
SELECT n FROM default_catalog.${case_db}.decimal_error_allowed_v;

-- query 20
-- @skip_result_check=true
SET SESSION novarocks_sql_mode = 'ERROR_IF_OVERFLOW';

-- query 21
-- @skip_trino=default_catalog exists only in NovaRocks.
-- @skip_result_check=true
-- @expect_error=ERROR_IF_OVERFLOW is not captured
CREATE VIEW default_catalog.${case_db}.decimal_error_inherited_v AS SELECT 1 AS n;

-- query 22
-- @skip_result_check=true
SET SESSION novarocks_sql_mode = '32';

-- query 23
-- @skip_trino=default_catalog exists only in NovaRocks.
-- @skip_result_check=true
SET SESSION novarocks_sql_mode = '32';
DROP VIEW default_catalog.${case_db}.decimal_error_allowed_v;

-- query 24
-- @skip_result_check=true
DROP TABLE ${case_db}.decimal_error_policy;

-- query 25
-- @skip_result_check=true
SET SESSION novarocks_sql_mode = '32';
CREATE TABLE ${case_db}.decimal_implicit_left (id INT,k DECIMAL(3,0),c BIGINT) WITH (format_version = 3);
CREATE TABLE ${case_db}.decimal_implicit_right (id INT,k BIGINT) WITH (format_version = 3);
INSERT INTO ${case_db}.decimal_implicit_left VALUES ROW(1,1,1),ROW(2,NULL,2);
INSERT INTO ${case_db}.decimal_implicit_right VALUES ROW(10,1),ROW(20,1000),ROW(30,NULL);

-- query 26
SELECT l.id AS left_id,r.id AS right_id,CAST(k AS VARCHAR) AS merged_key
FROM (SELECT id,k FROM ${case_db}.decimal_implicit_left WHERE id=1) l
FULL OUTER JOIN ${case_db}.decimal_implicit_right r USING(k)
ORDER BY r.id;

-- query 27
-- @skip_result_check=true
-- @expect_error_tier=target
-- @expect_sql_code=query.execution.numeric_out_of_range
-- @expect_sql_phase=Execution
-- @expect_error=[query.execution.numeric_out_of_range]
-- The merged key preserves both input ranges; only an explicit narrowing cast overflows.
WITH SESSION novarocks_sql_mode = 'ERROR_IF_OVERFLOW' SELECT /*+ SET_VAR(sql_mode='ERROR_IF_OVERFLOW') */ CAST(CAST(k AS DECIMAL(3,0)) AS VARCHAR) AS merged_key
FROM (SELECT id,k FROM ${case_db}.decimal_implicit_left WHERE id=1) l
FULL OUTER JOIN ${case_db}.decimal_implicit_right r USING(k);

-- query 28
WITH SESSION novarocks_sql_mode = 'ERROR_IF_OVERFLOW' SELECT /*+ SET_VAR(sql_mode='ERROR_IF_OVERFLOW') */ l.id AS left_id,r.id AS right_id,CAST(k AS VARCHAR) AS merged_key
FROM (SELECT id,k FROM ${case_db}.decimal_implicit_left WHERE id=2) l
FULL OUTER JOIN (SELECT id,k FROM ${case_db}.decimal_implicit_right WHERE id=30) r USING(k)
ORDER BY COALESCE(l.id,r.id);

-- query 29
-- @skip_result_check=true
SET SESSION novarocks_sql_mode = '32';
DROP TABLE ${case_db}.decimal_implicit_left;
DROP TABLE ${case_db}.decimal_implicit_right;
