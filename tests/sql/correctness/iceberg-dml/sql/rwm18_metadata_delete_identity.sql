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
-- @sequential=true
-- Identity predicates, empty delete commits, and independently empty filters.

-- query 1
-- @restart_fe_after_step=true
-- @skip_result_check=true
CREATE TABLE ${case_db}.rwm18_identity (id BIGINT, p INTEGER, q INTEGER)
WITH (partitioning = ARRAY['p', 'q'], format_version = 3);

-- query 2
-- @skip_result_check=true
-- @statement_stats=nodes>=1
-- @statement_stats=physicalWrittenBytes>0
-- @expect_update_count=5
INSERT INTO ${case_db}.rwm18_identity VALUES
  ROW(1, 10, 1),
  ROW(2, 10, 2),
  ROW(3, 20, 1),
  ROW(4, 30, 1),
  ROW(5, NULL, 1);

-- query 3
-- @non_trino=Trino also writes an empty snapshot when it creates the table.
SELECT count(*) AS snapshots FROM ${case_db}."rwm18_identity$snapshots";

-- query 4
-- @skip_result_check=true
-- @result_contains=TableDelete
-- @result_contains=rows:bigint
-- @result_contains=constraint on [
EXPLAIN DELETE FROM ${case_db}.rwm18_identity WHERE p = 20;

-- query 5
-- @skip_result_check=true
-- @expect_update_count=1
-- @statement_stats=nodes=0
DELETE FROM ${case_db}.rwm18_identity WHERE p = 20;

-- query 6
SELECT s.operation,
       CAST(element_at(s.summary, 'deleted-records') AS BIGINT) AS physical_rows,
       CAST(element_at(s.summary, 'deleted-data-files') AS BIGINT) > 0 AS removed_data_files,
       element_at(s.summary, 'added-delete-files') IS NULL AS no_new_delete_files
FROM ${case_db}."rwm18_identity$snapshots" AS s
JOIN ${case_db}."rwm18_identity$refs" AS r ON s.snapshot_id = r.snapshot_id
WHERE r.name = 'main';

-- query 7
-- @skip_result_check=true
-- @result_contains=TableDelete
-- @result_contains=rows:bigint
-- @result_contains=constraint on [
EXPLAIN DELETE FROM ${case_db}.rwm18_identity WHERE p = 10 AND q = 1;

-- query 8
-- @skip_result_check=true
-- @expect_update_count=1
-- @statement_stats=nodes=0
DELETE FROM ${case_db}.rwm18_identity WHERE p = 10 AND q = 1;

-- query 9
SELECT s.operation,
       CAST(element_at(s.summary, 'deleted-records') AS BIGINT) AS physical_rows,
       CAST(element_at(s.summary, 'deleted-data-files') AS BIGINT) > 0 AS removed_data_files,
       element_at(s.summary, 'added-delete-files') IS NULL AS no_new_delete_files
FROM ${case_db}."rwm18_identity$snapshots" AS s
JOIN ${case_db}."rwm18_identity$refs" AS r ON s.snapshot_id = r.snapshot_id
WHERE r.name = 'main';

-- query 10
SELECT id FROM ${case_db}.rwm18_identity ORDER BY id;

-- query 11
-- @non_trino=Trino also writes an empty snapshot when it creates the table.
SELECT count(*) AS snapshots FROM ${case_db}."rwm18_identity$snapshots";

-- query 12
-- @skip_result_check=true
-- @expect_update_count=NULL
-- @statement_stats=nodes=0
DELETE FROM ${case_db}.rwm18_identity WHERE p = 10 AND q = 1;

-- query 13
-- @skip_result_check=true
-- @expect_update_count=NULL
-- @statement_stats=nodes=0
DELETE FROM ${case_db}.rwm18_identity WHERE p = 99;

-- query 14
SELECT count(*) AS empty_delete_snapshots
FROM ${case_db}."rwm18_identity$snapshots"
WHERE operation = 'delete' AND element_at(summary, 'deleted-records') IS NULL;

-- query 15
-- @non_trino=Trino also writes an empty snapshot when it creates the table.
SELECT count(*) AS snapshots FROM ${case_db}."rwm18_identity$snapshots";

-- query 16
-- @skip_result_check=true
-- @expect_update_count=0
-- @statement_stats=nodes=0
DELETE FROM ${case_db}.rwm18_identity WHERE FALSE;

-- query 17
-- @skip_result_check=true
-- @expect_update_count=0
-- @statement_stats=nodes=0
DELETE FROM ${case_db}.rwm18_identity WHERE p < 10 AND p >= 10;

-- query 18
-- @non_trino=Trino also writes an empty snapshot when it creates the table.
SELECT count(*) AS snapshots FROM ${case_db}."rwm18_identity$snapshots";

-- query 19
SELECT id FROM ${case_db}.rwm18_identity ORDER BY id;

-- query 20
-- @skip_result_check=true
CREATE TABLE ${case_db}.rwm18_c9_empty (id BIGINT, p INTEGER)
WITH (partitioning = ARRAY['p'], format_version = 3);

-- query 21
-- @non_trino=Trino also writes an empty snapshot when it creates the table.
SELECT count(*) AS snapshots FROM ${case_db}."rwm18_c9_empty$snapshots";

-- query 22
-- @skip_result_check=true
-- @result_contains=Values (0 rows)
-- @result_not_contains=TableDelete
EXPLAIN DELETE FROM ${case_db}.rwm18_c9_empty WHERE p = 10;

-- query 23
-- @skip_trino=Trino reports no row count when a metadata-only delete matches nothing.
-- @skip_result_check=true
-- @expect_update_count=0
-- @statement_stats=nodes=0
DELETE FROM ${case_db}.rwm18_c9_empty WHERE p = 10;

-- query 24
-- @non_trino=Trino also writes an empty snapshot when it creates the table.
SELECT count(*) AS snapshots FROM ${case_db}."rwm18_c9_empty$snapshots";

-- query 25
SELECT id FROM ${case_db}.rwm18_c9_empty ORDER BY id;

-- query 26
-- @skip_result_check=true
CREATE TABLE ${case_db}.domain_parts (p INTEGER) WITH (partitioning = ARRAY['p'], format_version = 3);

-- query 27
-- @skip_result_check=true
INSERT INTO ${case_db}.domain_parts VALUES ROW(10), ROW(20), ROW(30), ROW(NULL);

-- query 28
-- @skip_result_check=true
-- @result_contains=TableDelete
EXPLAIN DELETE FROM ${case_db}.domain_parts WHERE p BETWEEN 10 AND 20;

-- query 29
-- @skip_result_check=true
-- @expect_update_count=2
-- @statement_stats=nodes=0
DELETE FROM ${case_db}.domain_parts WHERE p BETWEEN 10 AND 20;

-- query 30
SELECT p FROM ${case_db}.domain_parts ORDER BY p NULLS LAST;

-- query 31
-- @skip_result_check=true
DELETE FROM ${case_db}.domain_parts;

-- query 32
-- @skip_result_check=true
INSERT INTO ${case_db}.domain_parts VALUES ROW(10), ROW(20), ROW(30), ROW(NULL);

-- query 33
-- @skip_result_check=true
-- @result_contains=TableDelete
EXPLAIN DELETE FROM ${case_db}.domain_parts WHERE p = 10 OR p = 20;

-- query 34
-- @skip_result_check=true
-- @expect_update_count=2
-- @statement_stats=nodes=0
DELETE FROM ${case_db}.domain_parts WHERE p = 10 OR p = 20;

-- query 35
SELECT p FROM ${case_db}.domain_parts ORDER BY p NULLS LAST;

-- query 36
-- @skip_result_check=true
DELETE FROM ${case_db}.domain_parts;

-- query 37
-- @skip_result_check=true
INSERT INTO ${case_db}.domain_parts VALUES ROW(10), ROW(20), ROW(30), ROW(NULL);

-- query 38
-- @skip_result_check=true
-- @result_contains=TableDelete
EXPLAIN DELETE FROM ${case_db}.domain_parts WHERE NOT (p < 10 OR p > 20);

-- query 39
-- @skip_result_check=true
-- @expect_update_count=2
-- @statement_stats=nodes=0
DELETE FROM ${case_db}.domain_parts WHERE NOT (p < 10 OR p > 20);

-- query 40
SELECT p FROM ${case_db}.domain_parts ORDER BY p NULLS LAST;

-- query 41
-- @skip_result_check=true
DELETE FROM ${case_db}.domain_parts;

-- query 42
-- @skip_result_check=true
INSERT INTO ${case_db}.domain_parts VALUES ROW(10), ROW(20), ROW(30), ROW(NULL);

-- query 43
-- @skip_result_check=true
-- @result_contains=Values (0 rows)
EXPLAIN DELETE FROM ${case_db}.domain_parts WHERE p = 10 AND p = 20;

-- query 44
-- @skip_result_check=true
-- @expect_update_count=0
-- @statement_stats=nodes=0
DELETE FROM ${case_db}.domain_parts WHERE p = 10 AND p = 20;

-- query 45
SELECT p FROM ${case_db}.domain_parts ORDER BY p NULLS LAST;

-- query 46
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.rwm18_identity;
DROP TABLE IF EXISTS ${case_db}.rwm18_c9_empty;
DROP TABLE IF EXISTS ${case_db}.domain_parts;
