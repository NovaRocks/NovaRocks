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
-- Exercise the signed narrow domain through row mutation and delete recipes.
-- query 1
-- @non_trino=Trino stores TINYINT and SMALLINT columns as INTEGER.
CREATE TABLE ${case_db}.scalar_integer_mutation(id INT,t TINYINT,age SMALLINT) WITH (format_version = 3);
INSERT INTO ${case_db}.scalar_integer_mutation VALUES ROW(1,127,32767),ROW(2,-128,-32768),ROW(3,NULL,7);
SELECT id,t,age FROM ${case_db}.scalar_integer_mutation ORDER BY id;

-- query 2
-- @skip_trino=The column is INTEGER in Trino, so the update succeeds there.
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
UPDATE ${case_db}.scalar_integer_mutation SET age=32768 WHERE id=1;

-- query 3
-- @non_trino=Trino stores TINYINT and SMALLINT columns as INTEGER.
SELECT id,t,age FROM ${case_db}.scalar_integer_mutation ORDER BY id;

-- query 4
-- @non_trino=Trino stores TINYINT and SMALLINT columns as INTEGER.
UPDATE ${case_db}.scalar_integer_mutation SET age=TRY_CAST(32768 AS SMALLINT) WHERE id=1;
SELECT id,t,age FROM ${case_db}.scalar_integer_mutation ORDER BY id;

-- query 5
-- @non_trino=Trino stores TINYINT and SMALLINT columns as INTEGER.
DELETE FROM ${case_db}.scalar_integer_mutation WHERE t=-128;
SELECT id,t,age FROM ${case_db}.scalar_integer_mutation ORDER BY id;

-- query 6
-- @non_trino=Trino stores TINYINT and SMALLINT columns as INTEGER.
CREATE TABLE ${case_db}.scalar_integer_partition(id INT,t TINYINT,age SMALLINT) WITH (partitioning = ARRAY['t'], format_version = 2);
INSERT INTO ${case_db}.scalar_integer_partition VALUES ROW(1,127,1),ROW(2,-128,2),ROW(3,NULL,3);
DELETE FROM ${case_db}.scalar_integer_partition WHERE t=-128;
SELECT id,t,age FROM ${case_db}.scalar_integer_partition ORDER BY id;

-- query 7
-- @skip_trino=add_equality_delete is a NovaRocks procedure.
-- @skip_result_check=true
ALTER TABLE ${case_db}.scalar_integer_mutation EXECUTE add_equality_delete(columns => ARRAY['t'], rows => ARRAY[ROW(127)]);

-- query 8
-- @only_trino=true
-- @skip_result_check=true
DELETE FROM ${case_db}.scalar_integer_mutation WHERE t=127;

-- query 9
-- @non_trino=Trino stores TINYINT and SMALLINT columns as INTEGER.
SELECT id,t,age FROM ${case_db}.scalar_integer_mutation ORDER BY id;

-- query 10
-- @skip_result_check=true
-- @expect_update_count=1
-- @statement_stats=nodes>=1
-- @statement_stats=physicalWrittenBytes>0
DELETE FROM ${case_db}.scalar_integer_partition WHERE age = 3;

-- query 11
-- @non_trino=Trino stores TINYINT and SMALLINT columns as INTEGER.
SELECT id,t,age FROM ${case_db}.scalar_integer_partition ORDER BY id;

-- query 12
-- @skip_result_check=true
DROP TABLE ${case_db}.scalar_integer_mutation ;
DROP TABLE ${case_db}.scalar_integer_partition ;
