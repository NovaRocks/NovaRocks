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
-- Distinct counts measured by ANALYZE stay in use after DELETE, UPDATE and MERGE,
-- and the next INSERT continues from them. big_rows has 1000 rows with k in
-- [0, 99], small_rows has 800 rows with k in [0, 79]. A join is estimated as
-- rows * rows / larger NDV, where rows are those of the data files.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ndv_dml_${uuid0};

-- query 2
-- @skip_trino=statistics_collect_on_write is a NovaRocks table property.
-- @skip_result_check=true
CREATE TABLE ice_rest.ndv_dml_${uuid0}.big_rows (k INTEGER, payload INTEGER, tag INTEGER)
WITH (format_version = 3, statistics_collect_on_write = true);

-- query 3
-- @only_trino=true
-- @skip_result_check=true
CREATE TABLE ice_rest.ndv_dml_${uuid0}.big_rows (k INTEGER, payload INTEGER, tag INTEGER)
WITH (format_version = 3);

-- query 4
-- @skip_result_check=true
CREATE TABLE ice_rest.ndv_dml_${uuid0}.small_rows (k INTEGER, flag INTEGER);
INSERT INTO ice_rest.ndv_dml_${uuid0}.big_rows
  SELECT n % 100, n, 0 FROM TABLE(sequence(1, 1000)) AS numbers(n);
INSERT INTO ice_rest.ndv_dml_${uuid0}.small_rows
  SELECT n % 80, n % 2 FROM TABLE(sequence(1, 800)) AS numbers(n);
ANALYZE ice_rest.ndv_dml_${uuid0}.big_rows;
ANALYZE ice_rest.ndv_dml_${uuid0}.small_rows;

-- query 5
-- 1000 * 800 / max(100, 80). Without an NDV this would be 200000.
-- @skip_result_check=true
-- @explain_contains=HASH JOIN
-- @explain_contains=Estimates: {rows: 8000 (
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE' SELECT b.k
FROM ice_rest.ndv_dml_${uuid0}.big_rows b JOIN ice_rest.ndv_dml_${uuid0}.small_rows s ON b.k = s.k;

-- query 6
-- @skip_result_check=true
-- @explain_contains=HASH AGGREGATE
-- @explain_contains=Estimates: {rows: 100 (
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE' SELECT k, count(*)
FROM ice_rest.ndv_dml_${uuid0}.big_rows GROUP BY k;

-- query 7
-- @skip_result_check=true
DELETE FROM ice_rest.ndv_dml_${uuid0}.big_rows WHERE payload = 1;

-- query 8
-- DELETE leaves the data files, and so the file row count, as they were.
-- @skip_result_check=true
-- @explain_contains=HASH JOIN
-- @explain_contains=Estimates: {rows: 8000 (
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE' SELECT b.k
FROM ice_rest.ndv_dml_${uuid0}.big_rows b JOIN ice_rest.ndv_dml_${uuid0}.small_rows s ON b.k = s.k;

-- query 9
-- @skip_result_check=true
-- @explain_contains=HASH AGGREGATE
-- @explain_contains=Estimates: {rows: 100 (
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE' SELECT k, count(*)
FROM ice_rest.ndv_dml_${uuid0}.big_rows GROUP BY k;

-- query 10
-- The delete snapshot has no sketch of its own and shows the ANALYZE one.
SHOW STATS FOR ice_rest.ndv_dml_${uuid0}.big_rows;

-- query 11
-- One hundred rows get a new image. The old ones stay in their files.
-- @skip_result_check=true
UPDATE ice_rest.ndv_dml_${uuid0}.big_rows SET tag = 1 WHERE payload BETWEEN 101 AND 200;

-- query 12
-- 1100 * 800 / 100.
-- @skip_result_check=true
-- @explain_contains=HASH JOIN
-- @explain_contains=Estimates: {rows: 8800 (
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE' SELECT b.k
FROM ice_rest.ndv_dml_${uuid0}.big_rows b JOIN ice_rest.ndv_dml_${uuid0}.small_rows s ON b.k = s.k;

-- query 13
-- @skip_result_check=true
-- @explain_contains=HASH AGGREGATE
-- @explain_contains=Estimates: {rows: 100 (
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE' SELECT k, count(*)
FROM ice_rest.ndv_dml_${uuid0}.big_rows GROUP BY k;

-- query 14
-- @skip_result_check=true
MERGE INTO ice_rest.ndv_dml_${uuid0}.big_rows AS target
USING (SELECT n AS payload FROM TABLE(sequence(201, 300)) AS numbers(n)) AS source
ON target.payload = source.payload
WHEN MATCHED THEN UPDATE SET tag = 2;

-- query 15
-- 1200 * 800 / 100.
-- @skip_result_check=true
-- @explain_contains=HASH JOIN
-- @explain_contains=Estimates: {rows: 9600 (
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE' SELECT b.k
FROM ice_rest.ndv_dml_${uuid0}.big_rows b JOIN ice_rest.ndv_dml_${uuid0}.small_rows s ON b.k = s.k;

-- query 16
-- @skip_result_check=true
-- @explain_contains=HASH AGGREGATE
-- @explain_contains=Estimates: {rows: 100 (
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE' SELECT k, count(*)
FROM ice_rest.ndv_dml_${uuid0}.big_rows GROUP BY k;

-- query 17
-- Twenty new keys and payloads. The sketches of three snapshots ago are merged.
-- @skip_result_check=true
INSERT INTO ice_rest.ndv_dml_${uuid0}.big_rows
  SELECT 99 + n, 1000 + n, 3 FROM TABLE(sequence(1, 20)) AS numbers(n);

-- query 18
-- 1220 * 800 / 120.
-- @skip_result_check=true
-- @explain_contains=HASH JOIN
-- @explain_contains=Estimates: {rows: 8133 (
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE' SELECT b.k
FROM ice_rest.ndv_dml_${uuid0}.big_rows b JOIN ice_rest.ndv_dml_${uuid0}.small_rows s ON b.k = s.k;

-- query 19
-- @skip_result_check=true
-- @explain_contains=HASH AGGREGATE
-- @explain_contains=Estimates: {rows: 120 (
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE' SELECT k, count(*)
FROM ice_rest.ndv_dml_${uuid0}.big_rows GROUP BY k;

-- query 20
-- tag is 2: its sketch has 0 from ANALYZE and 3 from this INSERT. The values
-- UPDATE and MERGE wrote are counted by the next ANALYZE.
SHOW STATS FOR ice_rest.ndv_dml_${uuid0}.big_rows;

-- query 21
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ice_rest.ndv_dml_${uuid0}.big_rows;
DROP TABLE IF EXISTS ice_rest.ndv_dml_${uuid0}.small_rows;
DROP SCHEMA IF EXISTS ice_rest.ndv_dml_${uuid0};
