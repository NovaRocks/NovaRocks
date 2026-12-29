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
-- A no-WHERE DELETE commits on main, including the first snapshot of an empty table.

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.rwm18_delete_all (id BIGINT, p INTEGER) WITH (format_version = 3);

-- query 2
-- @skip_result_check=true
INSERT INTO ${case_db}.rwm18_delete_all VALUES
  ROW(1, 10),
  ROW(2, 20);

-- query 3
-- @skip_trino=Trino cannot create Iceberg branches.
-- @skip_result_check=true
CREATE BRANCH dev IN TABLE ice_rest.${case_db}.rwm18_delete_all;

-- query 4
-- @skip_trino=The branch or tag exists only in NovaRocks.
-- @skip_result_check=true
INSERT INTO ${case_db}.rwm18_delete_all @dev VALUES ROW(3, 30);

-- query 5
-- @skip_trino=The branch or tag exists only in NovaRocks.
SELECT id FROM ${case_db}.rwm18_delete_all FOR VERSION AS OF 'dev' ORDER BY id;

-- query 6
-- @skip_trino=The branch or tag exists only in NovaRocks.
-- @skip_result_check=true
DELETE FROM ${case_db}.rwm18_delete_all @dev;

-- query 7
-- @skip_trino=The branch or tag exists only in NovaRocks.
SELECT id FROM ${case_db}.rwm18_delete_all FOR VERSION AS OF 'dev' ORDER BY id;

-- query 8
SELECT id FROM ${case_db}.rwm18_delete_all FOR VERSION AS OF 'main' ORDER BY id;

-- query 9
-- @skip_trino=Trino cannot create Iceberg branches.
-- @skip_result_check=true
DROP BRANCH IF EXISTS dev IN TABLE ice_rest.${case_db}.rwm18_delete_all;

-- query 10
-- @skip_result_check=true
-- @result_contains=TableDelete
-- @result_contains=rows:bigint
-- @result_not_contains=constraint on [
EXPLAIN DELETE FROM ${case_db}.rwm18_delete_all;

-- query 11
-- @skip_result_check=true
-- @expect_update_count=2
-- @statement_stats=nodes=0
DELETE FROM ${case_db}.rwm18_delete_all;

-- query 12
SELECT s.operation,
       CAST(element_at(s.summary, 'deleted-records') AS BIGINT) AS physical_rows,
       CAST(element_at(s.summary, 'deleted-data-files') AS BIGINT) > 0 AS removed_data_files,
       element_at(s.summary, 'added-delete-files') IS NULL AS no_new_delete_files
FROM ${case_db}."rwm18_delete_all$snapshots" AS s
JOIN ${case_db}."rwm18_delete_all$refs" AS r ON s.snapshot_id = r.snapshot_id
WHERE r.name = 'main';

-- query 13
SELECT id FROM ${case_db}.rwm18_delete_all ORDER BY id;

-- query 14
-- @skip_result_check=true
CREATE TABLE ${case_db}.rwm18_delete_all_empty (id BIGINT) WITH (format_version = 3);

-- query 15
-- @non_trino=Trino also writes an empty snapshot when it creates the table.
SELECT count(*) AS snapshots FROM ${case_db}."rwm18_delete_all_empty$snapshots";

-- query 16
-- @skip_result_check=true
-- @expect_update_count=NULL
-- @statement_stats=nodes=0
DELETE FROM ${case_db}.rwm18_delete_all_empty;

-- query 17
-- @non_trino=Trino also writes an empty snapshot when it creates the table.
SELECT count(*) AS snapshots FROM ${case_db}."rwm18_delete_all_empty$snapshots";

-- query 18
SELECT s.operation, element_at(s.summary, 'deleted-records') IS NULL AS no_deleted_rows
FROM ${case_db}."rwm18_delete_all_empty$snapshots" AS s
JOIN ${case_db}."rwm18_delete_all_empty$refs" AS r ON s.snapshot_id = r.snapshot_id
WHERE r.name = 'main';

-- query 19
-- @skip_trino=Trino cannot create Iceberg branches. The branch or tag exists only in NovaRocks.
-- @skip_result_check=true
CREATE BRANCH dvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv IN TABLE ice_rest.${case_db}.rwm18_delete_all_empty;
INSERT INTO ${case_db}.rwm18_delete_all_empty @dvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv VALUES (257);

-- query 20
-- @skip_trino=The branch or tag exists only in NovaRocks.
SELECT id FROM ${case_db}.rwm18_delete_all_empty FOR VERSION AS OF 'dvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv';

-- query 21
-- @skip_trino=The branch or tag exists only in NovaRocks.
-- @skip_result_check=true
DELETE FROM ${case_db}.rwm18_delete_all_empty @dvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv;

-- query 22
-- @skip_trino=The branch or tag exists only in NovaRocks.
SELECT count(*) AS remaining FROM ${case_db}.rwm18_delete_all_empty FOR VERSION AS OF 'dvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv';

-- query 23
SELECT count(*) AS main_rows FROM ${case_db}.rwm18_delete_all_empty;

-- query 24
-- @skip_result_check=true
INSERT INTO ${case_db}.rwm18_delete_all_empty VALUES (7), (8);

-- query 25
-- @skip_trino=Trino cannot create Iceberg branches.
-- @skip_result_check=true
CREATE BRANCH review_changes IN TABLE ice_rest.${case_db}.rwm18_delete_all_empty;
INSERT INTO ${case_db}.rwm18_delete_all_empty @review_changes VALUES (9);

-- query 26
-- @skip_trino=The branch exists only in NovaRocks.
-- @skip_result_check=true
-- @expect_update_count=2
DELETE FROM ${case_db}.rwm18_delete_all_empty @review_changes
WHERE id IN (SELECT id FROM ${case_db}.rwm18_delete_all_empty);

-- query 27
-- @skip_trino=The branch exists only in NovaRocks.
SELECT id FROM ${case_db}.rwm18_delete_all_empty FOR VERSION AS OF 'review_changes' ORDER BY id;

-- query 28
SELECT id FROM ${case_db}.rwm18_delete_all_empty ORDER BY id;

-- query 29
-- @skip_trino=The branch exists only in NovaRocks.
-- @skip_result_check=true
DROP BRANCH review_changes IN TABLE ice_rest.${case_db}.rwm18_delete_all_empty;

-- query 30
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.rwm18_delete_all;
DROP TABLE IF EXISTS ${case_db}.rwm18_delete_all_empty;
