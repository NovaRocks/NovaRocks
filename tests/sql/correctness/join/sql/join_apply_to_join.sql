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

-- Test Objective:
-- 1. Validate LEFT JOIN with correlated subqueries (IN, EXISTS, scalar) in ON clause.
-- 2. Prevent regressions where apply-to-join transformation produces wrong row counts.
-- Test Flow:
-- 1. Create three tables (t0, t1, t2) with nullable BIGINT columns, insert 9 rows each
--    including NULLs.
-- 2. Execute various LEFT JOIN queries with correlated IN subqueries, EXISTS subqueries,
--    and scalar subqueries in the ON clause.
-- 3. Assert correct count(*) for each variant.

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.t0 (
  "v1" bigint,
  "v2" bigint,
  "v3" bigint
) WITH (format_version = 3);

-- query 2
-- @skip_result_check=true
CREATE TABLE ${case_db}.t1 (
  "v4" bigint,
  "v5" bigint,
  "v6" bigint
) WITH (format_version = 3);

-- query 3
-- @skip_result_check=true
CREATE TABLE ${case_db}.t2 (
  "v7" bigint,
  "v8" bigint,
  "v9" bigint
) WITH (format_version = 3);

-- query 4
-- @skip_result_check=true
INSERT INTO ${case_db}.t0 VALUES ROW(null, 1, 1), ROW(2, null, null), ROW(3, 3, null), ROW(4, 4, 4), ROW(5, 5, 5), ROW(6, 6, 6), ROW(null, null, null), ROW(7, 7, 7), ROW(8, 8, 8);

-- query 5
-- @skip_result_check=true
INSERT INTO ${case_db}.t1 VALUES ROW(null, 1, 1), ROW(2, null, null), ROW(3, 3, null), ROW(4, 4, 4), ROW(5, 5, 5), ROW(6, 6, 6), ROW(null, null, null), ROW(7, 7, 7), ROW(8, 8, 8);

-- query 6
-- @skip_result_check=true
INSERT INTO ${case_db}.t2 VALUES ROW(null, 1, 1), ROW(2, null, null), ROW(3, 3, null), ROW(4, 4, 4), ROW(5, 5, 5), ROW(6, 6, 6), ROW(null, null, null), ROW(7, 7, 7), ROW(8, 8, 8);

-- query 7
-- @non_trino=Trino fails with GENERIC_INTERNAL_ERROR.
SELECT count(*) FROM ${case_db}.t0 LEFT JOIN ${case_db}.t1 ON v1 IN (SELECT v7 FROM ${case_db}.t2) OR v1 < v5;

-- query 8
SELECT count(*) FROM ${case_db}.t0 LEFT JOIN ${case_db}.t1 ON v1 IN (SELECT v7 FROM ${case_db}.t2 WHERE v2 = v8) OR v1 < v5;

-- query 9
SELECT count(*) FROM ${case_db}.t0 LEFT JOIN ${case_db}.t1 ON v4 IN (SELECT v7 FROM ${case_db}.t2) OR v1 < v5;

-- query 10
SELECT count(*) FROM ${case_db}.t0 LEFT JOIN ${case_db}.t1 ON v4 IN (SELECT v7 FROM ${case_db}.t2 WHERE v5 = v8) OR v1 < v5;

-- query 11
SELECT count(*) FROM ${case_db}.t0 LEFT JOIN ${case_db}.t1 ON EXISTS (SELECT v7 FROM ${case_db}.t2) OR v1 < v5;

-- query 12
SELECT count(*) FROM ${case_db}.t0 LEFT JOIN ${case_db}.t1 ON EXISTS (SELECT v7 FROM ${case_db}.t2 WHERE v8 = v1) OR v1 < v5;

-- query 13
SELECT count(*) FROM ${case_db}.t0 LEFT JOIN ${case_db}.t1 ON EXISTS (SELECT v7 FROM ${case_db}.t2 WHERE v8 = v4) OR v1 < v5;

-- query 14
SELECT count(*) FROM ${case_db}.t0 LEFT JOIN ${case_db}.t1 ON (SELECT count(*) FROM ${case_db}.t2 WHERE v4 = v7) > 0;

-- query 15
SELECT count(*) FROM ${case_db}.t0 LEFT JOIN ${case_db}.t1 ON (SELECT count(*) FROM ${case_db}.t2 WHERE v4 = v7) > 0 OR v1 > v4;

-- query 16
SELECT count(*) FROM ${case_db}.t0 LEFT JOIN ${case_db}.t1 ON (SELECT count(*) FROM ${case_db}.t2 WHERE v4 = v7) > v1 + v5 OR v1 > v4;

-- query 17
SELECT count(*) FROM ${case_db}.t0 LEFT JOIN ${case_db}.t1 ON (SELECT count(*) FROM ${case_db}.t2) > 0 OR v1 + v4 = v2 + v5;

-- query 18
SELECT count(*) FROM ${case_db}.t0 LEFT JOIN ${case_db}.t1 ON (SELECT count(*) FROM ${case_db}.t2) > v1 + v4 OR v1 < v4;
