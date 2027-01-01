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

-- TRIM with a character set and OVERLAY. The set is unordered, a CHAR set keeps
-- its padding, and a CHAR source ignores its own.

-- query 1
SELECT trim('xyabyx', 'yx') AS a, typeof(trim('xyabyx', 'yx')) AS a_type,
       trim('xabcx', '') AS b, typeof(trim('xabcx', '')) AS b_type,
       trim('', 'x') AS c, typeof(trim('', 'x')) AS c_type,
       TRIM(LEADING '你' FROM '你你好你') AS d, typeof(TRIM(LEADING '你' FROM '你你好你')) AS d_type;

-- query 2
SELECT TRIM(BOTH 'x' FROM 'xxokxx') AS both_sides, TRIM(LEADING 'x' FROM 'xxokxx') AS leading_side,
       TRIM(TRAILING 'x' FROM 'xxokxx') AS trailing_side, ltrim('xxokxx', 'x') AS l, rtrim('xxokxx', 'x') AS r;

-- query 3
-- Without a set, every form removes whitespace.
SELECT TRIM(BOTH FROM '  a ') = trim('  a ') AS both_sides,
       TRIM(LEADING FROM '  a ') = ltrim('  a ') AS leading_side,
       TRIM(TRAILING FROM '  a ') = rtrim('  a ') AS trailing_side,
       length(trim('  a ', 'a')) AS spaces_stay;

-- query 4
SELECT trim(CAST('xax' AS char(5)), 'x') AS a, typeof(trim(CAST('xax' AS char(5)), 'x')) AS a_type,
       rtrim(CAST('xax' AS char(5)), 'x') AS b, typeof(rtrim(CAST('xax' AS char(5)), 'x')) AS b_type,
       trim('xax ', CAST('x' AS char(2))) AS c, typeof(trim('xax ', CAST('x' AS char(2)))) AS c_type,
       length(ltrim(CAST('  a' AS char(4)), '')) AS leading_spaces_stay;

-- query 5
SELECT TRIM(BOTH NULL FROM 'abc') AS a, typeof(TRIM(BOTH NULL FROM 'abc')) AS a_type,
       trim(NULL, 'x') AS b, typeof(trim(NULL, 'x')) AS b_type,
       trim(NULL, NULL) AS c, typeof(trim(NULL, NULL)) AS c_type,
       trim(CAST('ab' AS char(4)), NULL) AS d, typeof(trim(CAST('ab' AS char(4)), NULL)) AS d_type;

-- query 6
SELECT OVERLAY('abc' PLACING 'x' FROM 2) AS a, typeof(OVERLAY('abc' PLACING 'x' FROM 2)) AS a_type,
       OVERLAY('你好吗' PLACING 'ab' FROM 2) AS b, typeof(OVERLAY('你好吗' PLACING 'ab' FROM 2)) AS b_type,
       OVERLAY('abc' PLACING 'x' FROM 9) AS c, typeof(OVERLAY('abc' PLACING 'x' FROM 9)) AS c_type;

-- query 7
SELECT OVERLAY('abc' PLACING 'x' FROM 2 FOR 0) AS a, typeof(OVERLAY('abc' PLACING 'x' FROM 2 FOR 0)) AS a_type,
       OVERLAY('abc' PLACING 'x' FROM 2 FOR -5) AS b, OVERLAY('abc' PLACING 'x' FROM 1 FOR 2) AS c,
       OVERLAY(CAST('ab' AS char(4)) PLACING 'x' FROM 2) AS d,
       typeof(OVERLAY(CAST('ab' AS char(4)) PLACING 'x' FROM 2)) AS d_type,
       OVERLAY('abc' PLACING CAST('x' AS char(3)) FROM 2 FOR 1) AS e,
       typeof(OVERLAY('abc' PLACING CAST('x' AS char(3)) FROM 2 FOR 1)) AS e_type;

-- query 8
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT OVERLAY('abc' PLACING 'x' FROM 0);

-- query 9
SELECT TRY(OVERLAY('abc' PLACING 'x' FROM 0)) AS a, typeof(TRY(OVERLAY('abc' PLACING 'x' FROM 0))) AS a_type;

-- query 10
-- Both ends of BIGINT stay in range.
SELECT OVERLAY('abc' PLACING 'x' FROM 9223372036854775807) AS a,
       OVERLAY('abc' PLACING 'x' FROM 2 FOR 9223372036854775807) AS b,
       OVERLAY('abc' PLACING 'x' FROM 2 FOR BIGINT '-9223372036854775808') AS c,
       OVERLAY('abc' PLACING 'x' FROM 9223372036854775807 FOR 9223372036854775807) AS d;

-- query 11
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT OVERLAY('abc' PLACING 'x' FROM BIGINT '-9223372036854775808');

-- query 12
SELECT OVERLAY(NULL PLACING 'x' FROM 1) AS a, OVERLAY('abc' PLACING NULL FROM 1) AS b,
       OVERLAY('abc' PLACING 'x' FROM NULL) AS c, OVERLAY('abc' PLACING 'x' FROM 1 FOR NULL) AS d;

-- query 13
SELECT typeof(trim(CAST('a' AS varchar), 'x')) AS trim_type,
       typeof(OVERLAY(CAST('a' AS varchar) PLACING 'x' FROM 1)) AS unbounded,
       typeof(OVERLAY(CAST('a' AS varchar(2147483646)) PLACING 'hello' FROM 1)) AS beyond_the_limit;

-- query 14
-- @skip_result_check=true
CREATE TABLE ${case_db}.t0(id INT, s VARCHAR, chars VARCHAR, r VARCHAR, start BIGINT, len BIGINT)
WITH (format_version = 3);

-- query 15
-- @skip_result_check=true
INSERT INTO ${case_db}.t0 VALUES
    ROW(1, 'xyabyx', 'yx', 'ZZ', 2, 1),
    ROW(2, '你你好你', '你', 'ab', 2, NULL),
    ROW(3, 'aba', '', '', 1, 3),
    ROW(4, NULL, 'a', 'x', 1, 1),
    ROW(5, 'aba', NULL, NULL, 1, 1),
    ROW(6, NULL, NULL, 'x', NULL, 0),
    ROW(7, 'xx', 'x', 'long', 5, -1);

-- query 16
SELECT id, trim(s, chars) AS b, ltrim(s, chars) AS l, rtrim(s, chars) AS r,
       trim(s, 'xy') AS constant_set, trim('xyabyx', chars) AS constant_source
FROM ${case_db}.t0 ORDER BY id;

-- query 17
SELECT id, OVERLAY(s PLACING r FROM start) AS a, OVERLAY(s PLACING r FROM start FOR len) AS b,
       OVERLAY(s PLACING '-' FROM 2 FOR len) AS c, OVERLAY('abc' PLACING r FROM start FOR 1) AS d
FROM ${case_db}.t0 ORDER BY id;

-- query 18
SELECT trim(max(s), max(chars)) AS a FROM ${case_db}.t0 WHERE id < 3;

-- query 19
-- @non_trino=Trino fails to analyze OVERLAY in an aggregation with GENERIC_INTERNAL_ERROR.
SELECT OVERLAY(max(s) PLACING min(r) FROM min(start) FOR max(len)) AS a
FROM ${case_db}.t0 WHERE id < 3;
