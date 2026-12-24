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
-- Validate static Iceberg scan pruning preserves results for identity and bucket partitions and file stats.

-- query 1
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.t_scan_pruning;
CREATE TABLE ${case_db}.t_scan_pruning (
  id INT,
  part_id INT,
  payload VARCHAR
) WITH (partitioning = ARRAY['part_id']);
INSERT INTO ${case_db}.t_scan_pruning VALUES
  ROW(1, 1, 'cold-a'),
  ROW(2, 1, 'cold-b'),
  ROW(12, 12, 'target'),
  ROW(13, 12, 'neighbor');

-- query 2
-- @skip_result_check=true
SET SESSION novarocks_enable_connector_static_predicate_pushdown = false;

-- query 3
SELECT id, part_id, payload
FROM ${case_db}.t_scan_pruning
WHERE part_id = 12 AND id = 12
ORDER BY id;

-- query 4
-- @skip_result_check=true
SET SESSION novarocks_enable_connector_static_predicate_pushdown = true;

-- query 5
SELECT id, part_id, payload
FROM ${case_db}.t_scan_pruning
WHERE part_id = 12 AND id = 12
ORDER BY id;

-- query 6
SELECT COUNT(*) AS cnt
FROM ${case_db}.t_scan_pruning
WHERE part_id = 99 AND id = 99;

-- query 7
-- @skip_result_check=true
CREATE TABLE ${case_db}.domain_rows (d INT,q INT,x INT) WITH (format_version = 3);

-- query 8
-- @skip_result_check=true
INSERT INTO ${case_db}.domain_rows VALUES ROW(5,10,0);

-- query 9
-- @skip_result_check=true
INSERT INTO ${case_db}.domain_rows VALUES ROW(2,10,1);

-- query 10
SELECT count(*) AS files FROM ${case_db}."domain_rows$files" WHERE content = 0;

-- query 11
-- @explain_contains=values=[1,3]
-- @explain_contains=25)
SELECT count(*) AS cnt FROM ${case_db}.domain_rows WHERE 100/x > 1 AND d BETWEEN 1 AND 3 AND q < 25;

-- query 12
-- @skip_result_check=true
INSERT INTO ${case_db}.domain_rows VALUES ROW(2,10,0);

-- query 13
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT count(*) AS cnt FROM ${case_db}.domain_rows WHERE 100/x > 1 AND d BETWEEN 1 AND 3 AND q < 25;

-- query 14
-- @skip_result_check=true
INSERT INTO ${case_db}.domain_rows VALUES ROW(1,2,1), ROW(3,4,1), ROW(1,4,1), ROW(NULL,4,1);

-- query 15
-- @skip_result_check=true
SET SESSION novarocks_enable_connector_static_predicate_pushdown = true;

-- query 16
SELECT count(*) AS cnt FROM ${case_db}.domain_rows WHERE d=1 OR d=3;

-- query 17
SELECT count(*) AS cnt FROM ${case_db}.domain_rows WHERE (d=1 AND q=2) OR (d=3 AND q=4);

-- query 18
SELECT count(*) AS cnt FROM ${case_db}.domain_rows WHERE NOT (d=1 OR q=2);

-- query 19
SELECT count(*) AS cnt FROM ${case_db}.domain_rows WHERE d NOT BETWEEN 1 AND 3;

-- query 20
SELECT count(*) AS cnt FROM ${case_db}.domain_rows WHERE d NOT IN (1,3);

-- query 21
SELECT count(*) AS cnt FROM ${case_db}.domain_rows WHERE d NOT IN (1,NULL);

-- query 22
SELECT count(*) AS cnt FROM ${case_db}.domain_rows WHERE d IS NULL OR d>3;

-- query 23
SELECT count(*) AS cnt FROM ${case_db}.domain_rows WHERE NOT (d IS NULL OR d>3);

-- query 24
-- @skip_result_check=true
SET SESSION novarocks_enable_connector_static_predicate_pushdown = false;

-- query 25
SELECT count(*) AS cnt FROM ${case_db}.domain_rows WHERE d=1 OR d=3;

-- query 26
SELECT count(*) AS cnt FROM ${case_db}.domain_rows WHERE (d=1 AND q=2) OR (d=3 AND q=4);

-- query 27
SELECT count(*) AS cnt FROM ${case_db}.domain_rows WHERE NOT (d=1 OR q=2);

-- query 28
SELECT count(*) AS cnt FROM ${case_db}.domain_rows WHERE d NOT BETWEEN 1 AND 3;

-- query 29
SELECT count(*) AS cnt FROM ${case_db}.domain_rows WHERE d NOT IN (1,3);

-- query 30
SELECT count(*) AS cnt FROM ${case_db}.domain_rows WHERE d NOT IN (1,NULL);

-- query 31
SELECT count(*) AS cnt FROM ${case_db}.domain_rows WHERE d IS NULL OR d>3;

-- query 32
SELECT count(*) AS cnt FROM ${case_db}.domain_rows WHERE NOT (d IS NULL OR d>3);

-- query 33
-- @skip_result_check=true
SET SESSION novarocks_enable_connector_static_predicate_pushdown = true;

-- query 34
-- @explain_not_contains=connector-constraint
SELECT count(*) AS cnt FROM ${case_db}.domain_rows WHERE d+1 BETWEEN 2 AND 4;

-- query 35
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT count(*) FROM ${case_db}.domain_rows WHERE 10/x BETWEEN 1 AND 12;

-- query 36
-- @explain_not_contains=connector-constraint
SELECT count(*) AS cnt FROM ${case_db}.domain_rows WHERE d+1 BETWEEN 2 AND 4 LIMIT 1;

-- query 37
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT count(*) FROM ${case_db}.domain_rows WHERE 10/x BETWEEN 1 AND 12 LIMIT 1;

-- query 38
-- @skip_result_check=true
CREATE TABLE ${case_db}.date_rows (d DATE, x INT) WITH (format_version = 3);
INSERT INTO ${case_db}.date_rows VALUES ROW(DATE '1994-01-01', 0);
INSERT INTO ${case_db}.date_rows VALUES ROW(DATE '1995-01-01', 1);

-- query 39
SELECT count(*) AS files FROM ${case_db}."date_rows$files" WHERE content = 0;

-- query 40
-- Only the excluded file contains a zero divisor.
-- @explain_contains=values=[1995-01-01,+inf) null_allowed=false
SELECT count(*) AS cnt FROM ${case_db}.date_rows
WHERE 100 / x > 1 AND d >= CAST('1995-01-01' AS DATE);

-- query 41
-- @skip_result_check=true
INSERT INTO ${case_db}.date_rows VALUES ROW(DATE '1995-06-01', 0);

-- query 42
-- The third file satisfies the date range, so division must still fail.
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT count(*) AS cnt FROM ${case_db}.date_rows
WHERE 100 / x > 1 AND d >= CAST('1995-01-01' AS DATE);

-- query 43
-- bucket(16) puts 34 and 1001 in bucket 3 and 42 in bucket 14.
-- @skip_result_check=true
CREATE TABLE ${case_db}.bucket_rows (id INT, x INT) WITH (partitioning = ARRAY['bucket(id, 16)']);
INSERT INTO ${case_db}.bucket_rows VALUES ROW(34, 0), ROW(1001, 0), ROW(42, 1);

-- query 44
SELECT count(*) AS files FROM ${case_db}."bucket_rows$files" WHERE content = 0;

-- query 45
-- Only the file of the other bucket contains zero divisors.
SELECT id, x FROM ${case_db}.bucket_rows WHERE 100 / x > 1 AND id = 42;

-- query 46
SELECT id, x FROM ${case_db}.bucket_rows WHERE id = 42 ORDER BY id;

-- query 47
SELECT id, x FROM ${case_db}.bucket_rows WHERE id IN (42, 34) ORDER BY id;

-- query 48
SELECT id, x FROM ${case_db}.bucket_rows WHERE id BETWEEN 34 AND 42 ORDER BY id;

-- query 49
-- @skip_result_check=true
SET SESSION novarocks_enable_connector_static_predicate_pushdown = false;

-- query 50
SELECT id, x FROM ${case_db}.bucket_rows WHERE id = 42 ORDER BY id;

-- query 51
SELECT id, x FROM ${case_db}.bucket_rows WHERE id IN (42, 34) ORDER BY id;

-- query 52
SELECT id, x FROM ${case_db}.bucket_rows WHERE id BETWEEN 34 AND 42 ORDER BY id;

-- query 53
-- @skip_result_check=true
SET SESSION novarocks_enable_connector_static_predicate_pushdown = true;

-- query 54
-- @skip_result_check=true
INSERT INTO ${case_db}.bucket_rows VALUES ROW(42, 0);

-- query 55
-- The new file is in the selected bucket, so division must still fail.
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT id, x FROM ${case_db}.bucket_rows WHERE 100 / x > 1 AND id = 42;

-- query 56
-- One ordered file of many row groups; those in the middle hold only NULL or
-- values between the two ranges.
-- @skip_result_check=true
CREATE TABLE ${case_db}.group_rows (id INT, d INT) WITH (parquet_writer_row_group_size = '16kB');
INSERT INTO ${case_db}.group_rows
SELECT CAST(sequential_number AS INT),
  CASE WHEN sequential_number BETWEEN 9001 AND 11000 THEN NULL ELSE CAST(sequential_number AS INT) END
FROM TABLE(sequence(start => 1, stop => 20000));

-- query 57
SELECT max(cardinality(split_offsets)) > 1 AS several_row_groups
FROM ${case_db}."group_rows$files" WHERE content = 0;

-- query 58
SELECT id FROM ${case_db}.group_rows WHERE d BETWEEN 1 AND 3 OR d BETWEEN 19998 AND 20000 ORDER BY id;

-- query 59
-- 2006 ids are admissible, so these three numbers name exactly those rows.
SELECT count(*) AS cnt, count(DISTINCT id) AS ids,
  count_if(id NOT BETWEEN 1 AND 3 AND id NOT BETWEEN 9001 AND 11000 AND id NOT BETWEEN 19998 AND 20000) AS others
FROM ${case_db}.group_rows WHERE d BETWEEN 1 AND 3 OR d BETWEEN 19998 AND 20000 OR d IS NULL;

-- query 60
-- @skip_result_check=true
SET SESSION novarocks_enable_connector_static_predicate_pushdown = false;

-- query 61
SELECT id FROM ${case_db}.group_rows WHERE d BETWEEN 1 AND 3 OR d BETWEEN 19998 AND 20000 ORDER BY id;

-- query 62
-- 2006 ids are admissible, so these three numbers name exactly those rows.
SELECT count(*) AS cnt, count(DISTINCT id) AS ids,
  count_if(id NOT BETWEEN 1 AND 3 AND id NOT BETWEEN 9001 AND 11000 AND id NOT BETWEEN 19998 AND 20000) AS others
FROM ${case_db}.group_rows WHERE d BETWEEN 1 AND 3 OR d BETWEEN 19998 AND 20000 OR d IS NULL;

-- query 63
-- @skip_result_check=true
SET SESSION novarocks_enable_connector_static_predicate_pushdown = true;

-- query 64
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.group_rows;
DROP TABLE IF EXISTS ${case_db}.bucket_rows;
DROP TABLE IF EXISTS ${case_db}.date_rows;
DROP TABLE IF EXISTS ${case_db}.t_scan_pruning;
DROP TABLE IF EXISTS ${case_db}.domain_rows;
