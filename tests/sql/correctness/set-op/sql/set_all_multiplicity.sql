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

-- query 1
-- The smaller number of copies survives. NULL is one key.
SELECT x FROM (VALUES 7, 7, 7, NULL) l(x)
INTERSECT ALL
SELECT x FROM (VALUES 7, 7, NULL, NULL) r(x)
ORDER BY x NULLS LAST;

-- query 2
SELECT x FROM (VALUES 7, 7, 7, NULL) l(x)
EXCEPT ALL
SELECT x FROM (VALUES 7, 7, NULL, NULL) r(x)
ORDER BY x NULLS LAST;

-- query 3
SELECT count(*) AS union_rows FROM (SELECT 1 UNION ALL SELECT 1) s;

-- query 4
-- The quantifiers of one pair of inputs, three and two copies of a key.
SELECT
    (SELECT count(*) FROM (VALUES 7, 7, 7 INTERSECT ALL VALUES 7, 7) t(x)) AS common_all,
    (SELECT count(*) FROM (VALUES 7, 7, 7 EXCEPT ALL VALUES 7, 7) t(x)) AS left_all,
    (SELECT count(*) FROM (VALUES 7, 7, 7 INTERSECT VALUES 7, 7) t(x)) AS common_distinct,
    (SELECT count(*) FROM (VALUES 7, 7, 7 EXCEPT VALUES 7, 7) t(x)) AS left_distinct,
    (SELECT count(*) FROM (VALUES 7, 7, 7 UNION ALL VALUES 7, 7) t(x)) AS all_rows;

-- query 5
-- EXCEPT groups from the left and INTERSECT binds tighter.
SELECT
    (SELECT count(*) FROM (VALUES 7, 7, 7 INTERSECT ALL VALUES 7, 7 INTERSECT ALL VALUES 7) t(x)) AS common,
    (SELECT count(*) FROM (VALUES 7, 7, 7 EXCEPT ALL VALUES 7, 7 EXCEPT ALL VALUES 7) t(x)) AS from_left,
    (SELECT count(*) FROM (VALUES 7, 7, 7 EXCEPT ALL (VALUES 7, 7 EXCEPT ALL VALUES 7)) t(x)) AS grouped,
    (SELECT count(*) FROM (VALUES 7, 7 EXCEPT ALL VALUES 7 INTERSECT ALL VALUES 7, 7) t(x)) AS tighter,
    (SELECT count(*) FROM (VALUES 7, 7, 7 INTERSECT ALL VALUES 7, 7 UNION VALUES 7) t(x)) AS mixed;

-- query 6
-- A column that the outer query drops still separates rows.
SELECT a FROM (
    SELECT a, b FROM (VALUES (1, 'x'), (1, 'x'), (1, 'y')) l(a, b)
    INTERSECT ALL
    SELECT a, b FROM (VALUES (1, 'x'), (1, 'y'), (1, 'y')) r(a, b)
) t;

-- query 7
SELECT count(*) AS n, count_if(is_nan(x)) AS nans FROM (
    SELECT x FROM (VALUES nan(), nan(), nan(), 1e0) l(x)
    INTERSECT ALL
    SELECT x FROM (VALUES nan(), nan()) r(x)
) t;

-- query 8
SELECT x FROM (VALUES ROW(ARRAY[1, NULL]), ROW(ARRAY[1, NULL]), ROW(ARRAY[2])) l(x)
INTERSECT ALL
SELECT x FROM (VALUES ROW(ARRAY[1, NULL]), ROW(ARRAY[3])) r(x);

-- query 9
-- Equal zeros are one key. Every delivered row keeps its own sign.
SELECT to_hex(to_ieee754_64(x)) AS bits FROM (
    SELECT x FROM (VALUES DOUBLE '0.0', DOUBLE '-0.0') l(x)
    EXCEPT ALL
    SELECT DOUBLE '2.0'
) t ORDER BY bits;

-- query 10
SELECT CAST(x AS VARCHAR) AS instant FROM (
    SELECT x FROM (VALUES
        TIMESTAMP '2024-01-01 08:00:00 +08:00',
        TIMESTAMP '2024-01-01 00:00:00 UTC') l(x)
    EXCEPT ALL
    SELECT TIMESTAMP '2024-01-02 00:00:00 UTC'
) t ORDER BY instant;

-- query 11
SELECT x FROM (VALUES 1, 1, 2) l(x)
INTERSECT ALL
SELECT x FROM (VALUES 1) r(x) WHERE x > 5;

-- query 12
SELECT x FROM (VALUES 1, 1, 2) l(x)
EXCEPT ALL
SELECT x FROM (VALUES 1) r(x) WHERE x > 5
ORDER BY x;

-- query 13
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT 1, 2 INTERSECT ALL SELECT 1;

-- query 14
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT 1 EXCEPT ALL SELECT 'a';

-- query 15
-- @skip_result_check=true
-- Copies of one key arrive from several files and workers.
CREATE TABLE ${case_db}.set_all_left (k INTEGER, n INTEGER);

-- query 16
-- @skip_result_check=true
CREATE TABLE ${case_db}.set_all_right (k BIGINT);

-- query 17
-- @skip_result_check=true
CREATE TABLE ${case_db}.set_all_third (k BIGINT);

-- query 18
-- @skip_result_check=true
INSERT INTO ${case_db}.set_all_left SELECT k % 100, k FROM UNNEST(sequence(1, 5000)) t(k);

-- query 19
-- @skip_result_check=true
INSERT INTO ${case_db}.set_all_left SELECT k % 100, k FROM UNNEST(sequence(5001, 9000)) t(k);

-- query 20
-- @skip_result_check=true
INSERT INTO ${case_db}.set_all_right SELECT k % 80 FROM UNNEST(sequence(1, 2400)) t(k);

-- query 21
-- @skip_result_check=true
INSERT INTO ${case_db}.set_all_right SELECT k % 80 FROM UNNEST(sequence(2401, 4000)) t(k);

-- query 22
-- @skip_result_check=true
INSERT INTO ${case_db}.set_all_third SELECT k % 90 FROM UNNEST(sequence(1, 1800)) t(k);

-- query 23
-- 90, 50 and 20 copies: the smallest count, for keys of all three inputs.
SELECT copies, count(*) AS keys FROM (
    SELECT k, count(*) AS copies FROM (
        SELECT k FROM ${case_db}.set_all_left
        INTERSECT ALL SELECT k FROM ${case_db}.set_all_right
        INTERSECT ALL SELECT k FROM ${case_db}.set_all_third
    ) s GROUP BY k
) t GROUP BY copies ORDER BY copies;

-- query 24
-- What is left of 90 copies after the other inputs took theirs.
SELECT copies, count(*) AS keys FROM (
    SELECT k, count(*) AS copies FROM (
        SELECT k FROM ${case_db}.set_all_left
        EXCEPT ALL SELECT k FROM ${case_db}.set_all_right
        EXCEPT ALL SELECT k FROM ${case_db}.set_all_third
    ) s GROUP BY k
) t GROUP BY copies ORDER BY copies;
