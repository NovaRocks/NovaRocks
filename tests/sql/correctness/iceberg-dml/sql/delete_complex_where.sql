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
-- Test Objective:
-- DELETE with a function-call WHERE on an Iceberg v3 table.
DROP TABLE IF EXISTS ${case_db}.t_delete_complex_where;
CREATE TABLE ${case_db}.t_delete_complex_where (
  id INT,
  k INT,
  label VARCHAR
) WITH (format_version = 3);
INSERT INTO ${case_db}.t_delete_complex_where VALUES ROW(1, 10, 'X'), ROW(2, 20, 'Y'), ROW(3, 30, 'Z');
DELETE FROM ${case_db}.t_delete_complex_where WHERE LOWER(label) = 'y';
SELECT id, k, label FROM ${case_db}.t_delete_complex_where ORDER BY id;

DROP TABLE IF EXISTS ${case_db}.blocked;
CREATE TABLE ${case_db}.blocked (id INT) WITH (format_version = 2);
INSERT INTO ${case_db}.blocked VALUES (8), (NULL), (8);
INSERT INTO ${case_db}.t_delete_complex_where VALUES (7, 70, 'A_'), (8, 80, 'B'), (9, 90, 'AX');
-- @skip_result_check=true
-- @expect_update_count=0
DELETE FROM ${case_db}.t_delete_complex_where WHERE id NOT IN (SELECT id FROM ${case_db}.blocked);
-- @skip_result_check=true
-- @expect_update_count=1
DELETE FROM ${case_db}.t_delete_complex_where WHERE id IN (SELECT id FROM ${case_db}.blocked);
INSERT INTO ${case_db}.t_delete_complex_where VALUES (8, 80, 'B');
-- @skip_result_check=true
-- @expect_update_count=1
DELETE FROM ${case_db}.t_delete_complex_where
WHERE EXISTS (SELECT 1 FROM ${case_db}.blocked b WHERE b.id = t_delete_complex_where.id);
-- @skip_result_check=true
-- @expect_update_count=1
DELETE FROM ${case_db}.t_delete_complex_where
WHERE id >= 7 AND (label LIKE 'A!_' ESCAPE '!' OR label IS NULL);
SELECT id, k, label FROM ${case_db}.t_delete_complex_where ORDER BY id;
