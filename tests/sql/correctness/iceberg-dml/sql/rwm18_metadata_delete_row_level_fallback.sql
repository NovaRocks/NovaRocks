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
-- Void, data-only, and volatile predicates stay on the row-level path.

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.rwm18_void (id BIGINT, p INTEGER)
WITH (partitioning = ARRAY['id', 'void(p)'], format_version = 3);

-- query 2
-- @skip_result_check=true
INSERT INTO ${case_db}.rwm18_void VALUES
  ROW(1, 10),
  ROW(2, 20),
  ROW(3, NULL);

-- query 3
-- @skip_result_check=true
-- @result_contains=RowLevelDelete
-- @result_contains=DeletionVector
-- @result_not_contains=TableDelete
EXPLAIN DELETE FROM ${case_db}.rwm18_void WHERE p = 10;

-- query 4
-- @skip_result_check=true
-- @expect_update_count=1
-- @statement_stats=nodes>=1
DELETE FROM ${case_db}.rwm18_void WHERE p = 10;

-- query 5
SELECT CAST(element_at(s.summary, 'added-position-deletes') AS BIGINT) > 0 AS added_positions
FROM ${case_db}."rwm18_void$snapshots" AS s
JOIN ${case_db}."rwm18_void$refs" AS r ON s.snapshot_id = r.snapshot_id
WHERE r.name = 'main';

-- query 6
SELECT count(*) > 0 AS has_delete_file FROM ${case_db}."rwm18_void$files"
WHERE content = 1 AND file_format = 'PUFFIN';

-- query 7
SELECT id FROM ${case_db}.rwm18_void ORDER BY id;

-- query 8
-- @skip_result_check=true
CREATE TABLE ${case_db}.rwm18_fallback_identity (id BIGINT, p INTEGER, payload INTEGER)
WITH (partitioning = ARRAY['p'], format_version = 3);

-- query 9
-- @skip_result_check=true
INSERT INTO ${case_db}.rwm18_fallback_identity VALUES
  ROW(1, 10, 100),
  ROW(2, 10, 200),
  ROW(3, 20, 300);

-- query 10
-- @skip_result_check=true
-- @result_contains=RowLevelDelete
-- @result_contains=DeletionVector
-- @result_not_contains=TableDelete
EXPLAIN DELETE FROM ${case_db}.rwm18_fallback_identity WHERE p = 10 AND payload = 100;

-- query 11
-- @skip_result_check=true
-- @expect_update_count=1
-- @statement_stats=nodes>=1
DELETE FROM ${case_db}.rwm18_fallback_identity WHERE p = 10 AND payload = 100;

-- query 12
SELECT CAST(element_at(s.summary, 'added-position-deletes') AS BIGINT) > 0 AS added_positions
FROM ${case_db}."rwm18_fallback_identity$snapshots" AS s
JOIN ${case_db}."rwm18_fallback_identity$refs" AS r ON s.snapshot_id = r.snapshot_id
WHERE r.name = 'main';

-- query 13
SELECT count(*) > 0 AS has_delete_file FROM ${case_db}."rwm18_fallback_identity$files"
WHERE content = 1 AND file_format = 'PUFFIN';

-- query 14
-- @skip_result_check=true
-- @result_contains=RowLevelDelete
-- @result_contains=DeletionVector
-- @result_not_contains=TableDelete
EXPLAIN DELETE FROM ${case_db}.rwm18_fallback_identity WHERE p = 10 AND random() < 1.0;

-- query 15
-- @skip_result_check=true
-- @expect_update_count=1
-- @statement_stats=nodes>=1
DELETE FROM ${case_db}.rwm18_fallback_identity WHERE p = 10 AND random() < 1.0;

-- query 16
SELECT CAST(element_at(s.summary, 'added-position-deletes') AS BIGINT) > 0 AS added_positions
FROM ${case_db}."rwm18_fallback_identity$snapshots" AS s
JOIN ${case_db}."rwm18_fallback_identity$refs" AS r ON s.snapshot_id = r.snapshot_id
WHERE r.name = 'main';

-- query 17
SELECT count(*) > 0 AS has_delete_file FROM ${case_db}."rwm18_fallback_identity$files"
WHERE content = 1 AND file_format = 'PUFFIN';

-- query 18
SELECT id FROM ${case_db}.rwm18_fallback_identity ORDER BY id;

-- query 19
-- @skip_result_check=true
-- @expect_update_count=1
-- @statement_stats=nodes>=1
DELETE FROM ${case_db}.rwm18_fallback_identity WHERE id IN (SELECT id FROM ${case_db}.rwm18_void);

-- query 20
SELECT id FROM ${case_db}.rwm18_fallback_identity ORDER BY id;

-- query 21
-- @skip_result_check=true
CREATE TABLE ${case_db}.domain_pairs (d INTEGER, q INTEGER) WITH (partitioning = ARRAY['d', 'q'], format_version = 3);

-- query 22
-- @skip_result_check=true
INSERT INTO ${case_db}.domain_pairs VALUES ROW(1,2), ROW(3,4), ROW(1,4);

-- query 23
-- @skip_result_check=true
-- @result_contains=RowLevelDelete
-- @result_not_contains=TableDelete
EXPLAIN DELETE FROM ${case_db}.domain_pairs WHERE (d=1 AND q=2) OR (d=3 AND q=4);

-- query 24
-- @skip_result_check=true
-- @expect_update_count=2
-- @statement_stats=nodes>=1
DELETE FROM ${case_db}.domain_pairs WHERE (d=1 AND q=2) OR (d=3 AND q=4);

-- query 25
SELECT d,q FROM ${case_db}.domain_pairs ORDER BY d,q;

-- query 26
-- @skip_result_check=true
-- @result_contains=RowLevelDelete
-- @result_not_contains=TableDelete
EXPLAIN DELETE FROM ${case_db}.domain_pairs WHERE d=1 AND 10/q > 9;

-- query 27
-- @skip_result_check=true
-- @expect_update_count=0
-- @statement_stats=nodes>=1
DELETE FROM ${case_db}.domain_pairs WHERE d=1 AND 10/q > 9;

-- query 28
SELECT d,q FROM ${case_db}.domain_pairs ORDER BY d,q;

-- query 29
-- @skip_result_check=true
-- One matching data file is insufficient for partition absorption.
CREATE TABLE ${case_db}.unpartitioned_dates (id BIGINT, ts DATE) WITH (format_version = 3);

-- query 30
-- @skip_result_check=true
INSERT INTO ${case_db}.unpartitioned_dates VALUES
  ROW(1, DATE '2020-06-01'), ROW(2, DATE '2020-06-30');

-- query 31
SELECT count(*) AS files FROM ${case_db}."unpartitioned_dates$files" WHERE content = 0;

-- query 32
-- @skip_result_check=true
-- @result_contains=RowLevelDelete
EXPLAIN DELETE FROM ${case_db}.unpartitioned_dates WHERE ts >= DATE '2020-06-01' AND ts < DATE '2020-07-01';

-- query 33
-- @skip_result_check=true
-- @expect_update_count=2
-- @statement_stats=nodes>=1
DELETE FROM ${case_db}.unpartitioned_dates WHERE ts >= DATE '2020-06-01' AND ts < DATE '2020-07-01';

-- query 34
SELECT count(*) AS remaining FROM ${case_db}.unpartitioned_dates;

-- query 35
-- @skip_result_check=true
INSERT INTO ${case_db}.unpartitioned_dates VALUES
  ROW(1, DATE '2020-06-01'), ROW(2, DATE '2020-06-30');

-- query 36
SELECT count(*) AS files FROM ${case_db}."unpartitioned_dates$files" WHERE content = 0;

-- query 37
-- @skip_result_check=true
-- @result_contains=RowLevelDelete
EXPLAIN DELETE FROM ${case_db}.unpartitioned_dates WHERE ts >= CAST('2020-06-01' AS DATE) AND ts < CAST('2020-07-01' AS DATE);

-- query 38
-- @skip_result_check=true
-- @expect_update_count=2
-- @statement_stats=nodes>=1
DELETE FROM ${case_db}.unpartitioned_dates WHERE ts >= CAST('2020-06-01' AS DATE) AND ts < CAST('2020-07-01' AS DATE);

-- query 39
SELECT count(*) AS remaining FROM ${case_db}.unpartitioned_dates;

-- query 40
-- @skip_result_check=true
CREATE TABLE ${case_db}.calendar_mixed (id BIGINT, d DATE) WITH (format_version = 3);
INSERT INTO ${case_db}.calendar_mixed VALUES
  ROW(1, DATE '1994-01-01'), ROW(2, DATE '1994-12-31'),
  ROW(3, DATE '1995-01-01'), ROW(4, DATE '1995-12-31'),
  ROW(5, DATE '1996-01-01'), ROW(6, DATE '1996-12-31');

-- query 41
SELECT count(*) AS files FROM ${case_db}."calendar_mixed$files" WHERE content = 0;

-- query 42
-- @skip_result_check=true
-- @result_contains=RowLevelDelete
EXPLAIN DELETE FROM ${case_db}.calendar_mixed WHERE year(d) = 1995;

-- query 43
-- @skip_result_check=true
-- @expect_update_count=2
-- @statement_stats=nodes>=1
DELETE FROM ${case_db}.calendar_mixed WHERE year(d) = 1995;

-- query 44
SELECT id FROM ${case_db}.calendar_mixed ORDER BY id;

-- query 45
-- @skip_result_check=true
CREATE TABLE ${case_db}.calendar_caught (id BIGINT, date_value DATE) WITH (format_version = 3);
INSERT INTO ${case_db}.calendar_caught VALUES ROW(4, DATE '+5881580-07-11');

-- query 46
-- @skip_result_check=true
SET SESSION novarocks_disable_optimizer_rules = 'RewriteCalendarPreimage';

-- query 47
-- @skip_result_check=true
-- @expect_update_count=0
DELETE FROM ${case_db}.calendar_caught WHERE TRY(CAST(date_value AS TIMESTAMP(0)) > TIMESTAMP '1995-01-01 12:00:00');

-- query 48
SELECT id FROM ${case_db}.calendar_caught ORDER BY id;

-- query 49
-- @skip_result_check=true
SET SESSION novarocks_disable_optimizer_rules = '';

-- query 50
-- @skip_result_check=true
-- @expect_update_count=0
DELETE FROM ${case_db}.calendar_caught WHERE TRY(CAST(date_value AS TIMESTAMP(0)) > TIMESTAMP '1995-01-01 12:00:00');

-- query 51
SELECT id FROM ${case_db}.calendar_caught ORDER BY id;

-- query 52
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.rwm18_void;
DROP TABLE IF EXISTS ${case_db}.rwm18_fallback_identity;
DROP TABLE IF EXISTS ${case_db}.domain_pairs;
DROP TABLE IF EXISTS ${case_db}.unpartitioned_dates;
DROP TABLE IF EXISTS ${case_db}.calendar_mixed;
DROP TABLE IF EXISTS ${case_db}.calendar_caught;
