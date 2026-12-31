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
-- Test Point: Iceberg v3 row-lineage metadata after schema evolution
-- Method: create a v3 row-lineage table, insert rows, rename and widen a column, insert another row, and query metadata columns
-- Scope: ordinary Iceberg SELECT over v3 row-lineage tables

-- query 1
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.read_sem_rl ;
CREATE TABLE ${case_db}.read_sem_rl (
  id BIGINT NOT NULL,
  amount REAL
) WITH (format_version = 3);
INSERT INTO ${case_db}.read_sem_rl VALUES
  ROW(1, 10.5),
  ROW(2, 20.5);
ALTER TABLE ${case_db}.read_sem_rl RENAME COLUMN amount TO total_amount;
ALTER TABLE ${case_db}.read_sem_rl ALTER COLUMN total_amount SET DATA TYPE DOUBLE;
INSERT INTO ${case_db}.read_sem_rl VALUES ROW(3, 30.5);

-- query 2
-- @skip_trino=The statement reads a NovaRocks metadata column.
SELECT id,
       total_amount,
       _row_id IS NOT NULL AS has_row_id,
       _last_updated_sequence_number IS NOT NULL AS has_seq
FROM ${case_db}.read_sem_rl
ORDER BY id;

-- query 3
-- @skip_result_check=true
DROP TABLE ${case_db}.read_sem_rl ;

-- query 4
-- @skip_result_check=true
CREATE TABLE ${case_db}.upgrade_rl (id BIGINT, v INT) WITH (format_version = 2);
INSERT INTO ${case_db}.upgrade_rl VALUES (1,10);
INSERT INTO ${case_db}.upgrade_rl VALUES (2,20);
ALTER TABLE ${case_db}.upgrade_rl SET PROPERTIES format_version=3;

-- query 5
SELECT id, "$row_id" IS NULL AS missing_id, "$last_updated_sequence_number" AS seq
FROM ${case_db}.upgrade_rl ORDER BY id;

-- query 6
-- @skip_result_check=true
-- @expect_update_count=1
UPDATE ${case_db}.upgrade_rl SET v=11 WHERE id=1;

-- query 7
SELECT id, v, "$row_id" IS NOT NULL AS has_id, "$last_updated_sequence_number" AS seq
FROM ${case_db}.upgrade_rl ORDER BY id;

-- query 8
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.upgrade_rl;
