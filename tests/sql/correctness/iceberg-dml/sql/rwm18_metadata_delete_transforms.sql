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
-- Aligned transforms select whole files, and partial partitions keep row-level DELETE.

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.rwm18_day6 (id BIGINT, ts TIMESTAMP(6))
WITH (partitioning = ARRAY['day(ts)'], format_version = 3);

-- query 2
-- @skip_result_check=true
INSERT INTO ${case_db}.rwm18_day6 VALUES
  ROW(1, TIMESTAMP '2024-01-01 00:00:00.000000'),
  ROW(2, TIMESTAMP '2024-01-01 12:00:00.000000'),
  ROW(3, TIMESTAMP '2024-01-02 00:00:00.000000'),
  ROW(4, TIMESTAMP '2024-01-02 12:00:00.000001'),
  ROW(5, TIMESTAMP '2024-01-03 00:00:00.000000');

-- query 3
-- @skip_result_check=true
-- @result_contains=TableDelete
-- @result_contains=rows:bigint
-- @result_contains=constraint on [
EXPLAIN DELETE FROM ${case_db}.rwm18_day6 WHERE ts >= TIMESTAMP '2024-01-01 00:00:00.000000' AND ts < TIMESTAMP '2024-01-02 00:00:00.000000';

-- query 4
-- @skip_result_check=true
-- @expect_update_count=2
-- @statement_stats=nodes=0
DELETE FROM ${case_db}.rwm18_day6 WHERE ts >= TIMESTAMP '2024-01-01 00:00:00.000000' AND ts < TIMESTAMP '2024-01-02 00:00:00.000000';

-- query 5
SELECT s.operation,
       CAST(element_at(s.summary, 'deleted-records') AS BIGINT) AS physical_rows,
       CAST(element_at(s.summary, 'deleted-data-files') AS BIGINT) > 0 AS removed_data_files,
       element_at(s.summary, 'added-delete-files') IS NULL AS no_new_delete_files
FROM ${case_db}."rwm18_day6$snapshots" AS s
JOIN ${case_db}."rwm18_day6$refs" AS r ON s.snapshot_id = r.snapshot_id
WHERE r.name = 'main';

-- query 6
-- @skip_result_check=true
-- @result_contains=RowLevelDelete
-- @result_contains=DeletionVector
-- @result_not_contains=TableDelete
EXPLAIN DELETE FROM ${case_db}.rwm18_day6 WHERE ts >= TIMESTAMP '2024-01-02 12:00:00.000000' AND ts < TIMESTAMP '2024-01-03 00:00:00.000000';

-- query 7
-- @skip_result_check=true
-- @expect_update_count=1
-- @statement_stats=nodes>=1
DELETE FROM ${case_db}.rwm18_day6 WHERE ts >= TIMESTAMP '2024-01-02 12:00:00.000000' AND ts < TIMESTAMP '2024-01-03 00:00:00.000000';

-- query 8
SELECT CAST(element_at(s.summary, 'added-position-deletes') AS BIGINT) > 0 AS added_positions
FROM ${case_db}."rwm18_day6$snapshots" AS s
JOIN ${case_db}."rwm18_day6$refs" AS r ON s.snapshot_id = r.snapshot_id
WHERE r.name = 'main';

-- query 9
SELECT count(*) > 0 AS has_delete_file FROM ${case_db}."rwm18_day6$files"
WHERE content = 1 AND file_format = 'PUFFIN';

-- query 10
SELECT id FROM ${case_db}.rwm18_day6 ORDER BY id;

-- query 11
-- @skip_result_check=true
CREATE TABLE ${case_db}.rwm18_hour6 (id BIGINT, ts TIMESTAMP(6))
WITH (partitioning = ARRAY['hour(ts)'], format_version = 3);

-- query 12
-- @skip_result_check=true
INSERT INTO ${case_db}.rwm18_hour6 VALUES
  ROW(1, TIMESTAMP '1969-12-31 22:59:59.999999'),
  ROW(2, TIMESTAMP '1969-12-31 23:00:00.000000'),
  ROW(3, TIMESTAMP '1969-12-31 23:59:59.999999'),
  ROW(4, TIMESTAMP '1970-01-01 00:00:00.000000'),
  ROW(5, TIMESTAMP '1970-01-01 00:00:00.000001');

-- query 13
-- @skip_result_check=true
-- @result_contains=TableDelete
-- @result_contains=rows:bigint
-- @result_contains=constraint on [
EXPLAIN DELETE FROM ${case_db}.rwm18_hour6 WHERE ts >= TIMESTAMP '1969-12-31 23:00:00.000000' AND ts < TIMESTAMP '1970-01-01 00:00:00.000000';

-- query 14
-- @skip_result_check=true
-- @expect_update_count=2
-- @statement_stats=nodes=0
DELETE FROM ${case_db}.rwm18_hour6 WHERE ts >= TIMESTAMP '1969-12-31 23:00:00.000000' AND ts < TIMESTAMP '1970-01-01 00:00:00.000000';

-- query 15
SELECT s.operation,
       CAST(element_at(s.summary, 'deleted-records') AS BIGINT) AS physical_rows,
       CAST(element_at(s.summary, 'deleted-data-files') AS BIGINT) > 0 AS removed_data_files,
       element_at(s.summary, 'added-delete-files') IS NULL AS no_new_delete_files
FROM ${case_db}."rwm18_hour6$snapshots" AS s
JOIN ${case_db}."rwm18_hour6$refs" AS r ON s.snapshot_id = r.snapshot_id
WHERE r.name = 'main';

-- query 16
-- @skip_result_check=true
-- @result_contains=RowLevelDelete
-- @result_contains=DeletionVector
-- @result_not_contains=TableDelete
EXPLAIN DELETE FROM ${case_db}.rwm18_hour6 WHERE ts >= TIMESTAMP '1970-01-01 00:00:00.000001' AND ts < TIMESTAMP '1970-01-01 01:00:00.000000';

-- query 17
-- @skip_result_check=true
-- @expect_update_count=1
-- @statement_stats=nodes>=1
DELETE FROM ${case_db}.rwm18_hour6 WHERE ts >= TIMESTAMP '1970-01-01 00:00:00.000001' AND ts < TIMESTAMP '1970-01-01 01:00:00.000000';

-- query 18
SELECT CAST(element_at(s.summary, 'added-position-deletes') AS BIGINT) > 0 AS added_positions
FROM ${case_db}."rwm18_hour6$snapshots" AS s
JOIN ${case_db}."rwm18_hour6$refs" AS r ON s.snapshot_id = r.snapshot_id
WHERE r.name = 'main';

-- query 19
SELECT count(*) > 0 AS has_delete_file FROM ${case_db}."rwm18_hour6$files"
WHERE content = 1 AND file_format = 'PUFFIN';

-- query 20
SELECT id FROM ${case_db}.rwm18_hour6 ORDER BY id;

-- query 21
-- @skip_result_check=true
CREATE TABLE ${case_db}.rwm18_date_month (id BIGINT, ts DATE)
WITH (partitioning = ARRAY['month(ts)'], format_version = 3);

-- query 22
-- @skip_result_check=true
INSERT INTO ${case_db}.rwm18_date_month VALUES
  ROW(1, DATE '2020-06-01'),
  ROW(2, DATE '2020-06-02'),
  ROW(3, DATE '2020-07-01'),
  ROW(4, DATE '2020-07-02'),
  ROW(5, DATE '2020-08-01');

-- query 23
-- @skip_result_check=true
-- @result_contains=TableDelete
-- @result_contains=rows:bigint
-- @result_contains=constraint on [
EXPLAIN DELETE FROM ${case_db}.rwm18_date_month WHERE ts >= DATE '2020-06-01' AND ts < DATE '2020-07-01';

-- query 24
-- @skip_result_check=true
-- @expect_update_count=2
-- @statement_stats=nodes=0
DELETE FROM ${case_db}.rwm18_date_month WHERE ts >= DATE '2020-06-01' AND ts < DATE '2020-07-01';

-- query 25
SELECT s.operation,
       CAST(element_at(s.summary, 'deleted-records') AS BIGINT) AS physical_rows,
       CAST(element_at(s.summary, 'deleted-data-files') AS BIGINT) > 0 AS removed_data_files,
       element_at(s.summary, 'added-delete-files') IS NULL AS no_new_delete_files
FROM ${case_db}."rwm18_date_month$snapshots" AS s
JOIN ${case_db}."rwm18_date_month$refs" AS r ON s.snapshot_id = r.snapshot_id
WHERE r.name = 'main';

-- query 26
-- @skip_result_check=true
-- @result_contains=RowLevelDelete
-- @result_contains=DeletionVector
-- @result_not_contains=TableDelete
EXPLAIN DELETE FROM ${case_db}.rwm18_date_month WHERE ts >= DATE '2020-07-02' AND ts < DATE '2020-08-01';

-- query 27
-- @skip_result_check=true
-- @expect_update_count=1
-- @statement_stats=nodes>=1
DELETE FROM ${case_db}.rwm18_date_month WHERE ts >= DATE '2020-07-02' AND ts < DATE '2020-08-01';

-- query 28
SELECT CAST(element_at(s.summary, 'added-position-deletes') AS BIGINT) > 0 AS added_positions
FROM ${case_db}."rwm18_date_month$snapshots" AS s
JOIN ${case_db}."rwm18_date_month$refs" AS r ON s.snapshot_id = r.snapshot_id
WHERE r.name = 'main';

-- query 29
SELECT count(*) > 0 AS has_delete_file FROM ${case_db}."rwm18_date_month$files"
WHERE content = 1 AND file_format = 'PUFFIN';

-- query 30
SELECT id FROM ${case_db}.rwm18_date_month ORDER BY id;

-- query 31
-- @skip_result_check=true
CREATE TABLE ${case_db}.rwm18_integer_truncate (id BIGINT, p INTEGER)
WITH (partitioning = ARRAY['truncate(p, 10)'], format_version = 3);

-- query 32
-- @skip_result_check=true
INSERT INTO ${case_db}.rwm18_integer_truncate VALUES
  ROW(1, 9),
  ROW(2, 10),
  ROW(3, 19),
  ROW(4, 20),
  ROW(5, 21),
  ROW(6, 30);

-- query 33
-- @skip_result_check=true
-- @result_contains=TableDelete
-- @result_contains=rows:bigint
-- @result_contains=constraint on [
EXPLAIN DELETE FROM ${case_db}.rwm18_integer_truncate WHERE p >= 10 AND p < 20;

-- query 34
-- @skip_result_check=true
-- @expect_update_count=2
-- @statement_stats=nodes=0
DELETE FROM ${case_db}.rwm18_integer_truncate WHERE p >= 10 AND p < 20;

-- query 35
SELECT s.operation,
       CAST(element_at(s.summary, 'deleted-records') AS BIGINT) AS physical_rows,
       CAST(element_at(s.summary, 'deleted-data-files') AS BIGINT) > 0 AS removed_data_files,
       element_at(s.summary, 'added-delete-files') IS NULL AS no_new_delete_files
FROM ${case_db}."rwm18_integer_truncate$snapshots" AS s
JOIN ${case_db}."rwm18_integer_truncate$refs" AS r ON s.snapshot_id = r.snapshot_id
WHERE r.name = 'main';

-- query 36
-- @skip_result_check=true
-- @result_contains=RowLevelDelete
-- @result_contains=DeletionVector
-- @result_not_contains=TableDelete
EXPLAIN DELETE FROM ${case_db}.rwm18_integer_truncate WHERE p >= 21 AND p < 30;

-- query 37
-- @skip_result_check=true
-- @expect_update_count=1
-- @statement_stats=nodes>=1
DELETE FROM ${case_db}.rwm18_integer_truncate WHERE p >= 21 AND p < 30;

-- query 38
SELECT CAST(element_at(s.summary, 'added-position-deletes') AS BIGINT) > 0 AS added_positions
FROM ${case_db}."rwm18_integer_truncate$snapshots" AS s
JOIN ${case_db}."rwm18_integer_truncate$refs" AS r ON s.snapshot_id = r.snapshot_id
WHERE r.name = 'main';

-- query 39
SELECT count(*) > 0 AS has_delete_file FROM ${case_db}."rwm18_integer_truncate$files"
WHERE content = 1 AND file_format = 'PUFFIN';

-- query 40
SELECT id FROM ${case_db}.rwm18_integer_truncate ORDER BY id;

-- query 41
-- @skip_result_check=true
CREATE TABLE ${case_db}.rwm18_bucket (id BIGINT, p INTEGER)
WITH (partitioning = ARRAY['bucket(p, 16)'], format_version = 3);

-- query 42
-- @skip_result_check=true
INSERT INTO ${case_db}.rwm18_bucket VALUES
  ROW(1, NULL),
  ROW(2, 10),
  ROW(3, 20);

-- query 43
-- @skip_result_check=true
-- @result_contains=TableDelete
-- @result_contains=rows:bigint
-- @result_contains=constraint on [
EXPLAIN DELETE FROM ${case_db}.rwm18_bucket WHERE p IS NULL;

-- query 44
-- @skip_result_check=true
-- @expect_update_count=1
-- @statement_stats=nodes=0
DELETE FROM ${case_db}.rwm18_bucket WHERE p IS NULL;

-- query 45
SELECT s.operation,
       CAST(element_at(s.summary, 'deleted-records') AS BIGINT) AS physical_rows,
       CAST(element_at(s.summary, 'deleted-data-files') AS BIGINT) > 0 AS removed_data_files,
       element_at(s.summary, 'added-delete-files') IS NULL AS no_new_delete_files
FROM ${case_db}."rwm18_bucket$snapshots" AS s
JOIN ${case_db}."rwm18_bucket$refs" AS r ON s.snapshot_id = r.snapshot_id
WHERE r.name = 'main';

-- query 46
-- @skip_result_check=true
-- @result_contains=RowLevelDelete
-- @result_contains=DeletionVector
-- @result_not_contains=TableDelete
EXPLAIN DELETE FROM ${case_db}.rwm18_bucket WHERE p IS NOT NULL;

-- query 47
-- @skip_result_check=true
-- @result_contains=RowLevelDelete
-- @result_contains=DeletionVector
-- @result_not_contains=TableDelete
EXPLAIN DELETE FROM ${case_db}.rwm18_bucket WHERE p = 10;

-- query 48
-- @skip_result_check=true
-- @expect_update_count=1
-- @statement_stats=nodes>=1
DELETE FROM ${case_db}.rwm18_bucket WHERE p = 10;

-- query 49
SELECT CAST(element_at(s.summary, 'added-position-deletes') AS BIGINT) > 0 AS added_positions
FROM ${case_db}."rwm18_bucket$snapshots" AS s
JOIN ${case_db}."rwm18_bucket$refs" AS r ON s.snapshot_id = r.snapshot_id
WHERE r.name = 'main';

-- query 50
SELECT count(*) > 0 AS has_delete_file FROM ${case_db}."rwm18_bucket$files"
WHERE content = 1 AND file_format = 'PUFFIN';

-- query 51
SELECT id FROM ${case_db}.rwm18_bucket ORDER BY id;

-- query 52
-- @skip_result_check=true
-- The literal deletes above left July 1 and August 1.
-- Use separate months for the folded ranges so every endpoint has live rows.
INSERT INTO ${case_db}.rwm18_date_month VALUES
  ROW(6, DATE '2020-09-01'), ROW(7, DATE '2020-09-30'),
  ROW(8, DATE '2020-10-01'), ROW(9, DATE '2020-10-02'),
  ROW(10, DATE '2020-11-01');

-- query 53
-- @skip_result_check=true
-- @result_contains=TableDelete
EXPLAIN DELETE FROM ${case_db}.rwm18_date_month WHERE ts >= CAST('2020-09-01' AS DATE) AND ts < CAST('2020-10-01' AS DATE);

-- query 54
-- @skip_result_check=true
-- @expect_update_count=2
-- @statement_stats=nodes=0
DELETE FROM ${case_db}.rwm18_date_month WHERE ts >= CAST('2020-09-01' AS DATE) AND ts < CAST('2020-10-01' AS DATE);

-- query 55
SELECT id FROM ${case_db}.rwm18_date_month ORDER BY id;

-- query 56
-- @skip_result_check=true
-- @result_contains=RowLevelDelete
EXPLAIN DELETE FROM ${case_db}.rwm18_date_month WHERE ts >= CAST('2020-10-02' AS DATE) AND ts < CAST('2020-11-01' AS DATE);

-- query 57
-- @skip_result_check=true
-- @expect_update_count=1
-- @statement_stats=nodes>=1
DELETE FROM ${case_db}.rwm18_date_month WHERE ts >= CAST('2020-10-02' AS DATE) AND ts < CAST('2020-11-01' AS DATE);

-- query 58
SELECT id FROM ${case_db}.rwm18_date_month ORDER BY id;

-- query 59
-- @skip_result_check=true
-- @result_contains=TableDelete
EXPLAIN DELETE FROM ${case_db}.rwm18_date_month WHERE ts >= TRY_CAST('2020-11-01' AS DATE) AND ts < TRY_CAST('2020-12-01' AS DATE);

-- query 60
-- @skip_result_check=true
-- @expect_update_count=1
-- @statement_stats=nodes=0
DELETE FROM ${case_db}.rwm18_date_month WHERE ts >= TRY_CAST('2020-11-01' AS DATE) AND ts < TRY_CAST('2020-12-01' AS DATE);

-- query 61
SELECT id FROM ${case_db}.rwm18_date_month ORDER BY id;

-- query 62
-- @skip_result_check=true
CREATE TABLE ${case_db}.calendar_month (id BIGINT, d DATE) WITH (partitioning = ARRAY['month(d)'], format_version = 3);
INSERT INTO ${case_db}.calendar_month VALUES
  ROW(1, DATE '1994-01-01'), ROW(2, DATE '1994-12-31'),
  ROW(3, DATE '1995-01-01'), ROW(4, DATE '1995-12-31'),
  ROW(5, DATE '1996-01-01'), ROW(6, DATE '1996-12-31');

-- query 63
-- @non_trino=Trino also writes an empty snapshot when it creates the table.
SELECT count(*) AS snapshots FROM ${case_db}."calendar_month$snapshots";

-- query 64
-- @skip_result_check=true
-- @expect_update_count=0
-- @statement_stats=nodes=0
DELETE FROM ${case_db}.calendar_month WHERE date_trunc('month', d) = DATE '1995-01-15';

-- query 65
-- @non_trino=Trino also writes an empty snapshot when it creates the table.
SELECT count(*) AS snapshots FROM ${case_db}."calendar_month$snapshots";

-- query 66
-- @skip_result_check=true
-- @result_contains=TableDelete
EXPLAIN DELETE FROM ${case_db}.calendar_month WHERE year(d) = 1995;

-- query 67
-- @skip_result_check=true
-- @expect_update_count=2
-- @statement_stats=nodes=0
DELETE FROM ${case_db}.calendar_month WHERE year(d) = 1995;

-- query 68
SELECT id FROM ${case_db}.calendar_month ORDER BY id;

-- query 69
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.rwm18_day6;
DROP TABLE IF EXISTS ${case_db}.rwm18_hour6;
DROP TABLE IF EXISTS ${case_db}.rwm18_date_month;
DROP TABLE IF EXISTS ${case_db}.rwm18_integer_truncate;
DROP TABLE IF EXISTS ${case_db}.rwm18_bucket;
DROP TABLE IF EXISTS ${case_db}.calendar_month;
