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
-- @skip_result_check=true
-- Each scan partition contributes to both window partitions.
CREATE TABLE ${case_db}.nth_rows (
    g INTEGER, i INTEGER, k INTEGER, v INTEGER, n INTEGER
) WITH (format_version = 3, partitioning = ARRAY['i']);
INSERT INTO ${case_db}.nth_rows VALUES
    ROW(1, 1, 1, NULL, 1), ROW(1, 2, 1, 7, 1), ROW(1, 3, 2, 9, 2),
    ROW(1, 4, 3, NULL, 1), ROW(1, 5, 4, 8, NULL), ROW(1, 6, 4, 4, 2),
    ROW(2, 1, 1, 2, 1), ROW(2, 2, 2, NULL, 2), ROW(2, 3, 2, 5, 2),
    ROW(2, 4, 3, 6, 3), ROW(2, 5, 4, NULL, 4), ROW(2, 6, 4, 8, 5);

-- query 2
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT g, i,
       nth_value(v, n) OVER w AS by_position,
       nth_value(v, n) RESPECT NULLS OVER w AS with_nulls,
       nth_value(v, n) IGNORE NULLS OVER w AS non_null,
       nth_value(v, n) IGNORE NULLS OVER (ordered ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS nearby
FROM ${case_db}.nth_rows
WINDOW base AS (PARTITION BY g), ordered AS (base ORDER BY k, i),
       w AS (ordered ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
ORDER BY g, i;

-- query 3
SELECT i, nth_value(i, 2) OVER (ORDER BY k NULLS FIRST ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS early,
       nth_value(i, 2) OVER (ORDER BY k NULLS LAST ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS late,
       nth_value(i, 1) OVER (ORDER BY i DESC NULLS FIRST ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS backward
FROM (VALUES (1, NULL), (2, 1), (3, 2)) t(i,k) ORDER BY i;

-- query 4
SELECT i, nth_value(k, 2) OVER (ORDER BY k) AS peer,
       nth_value(k, 3) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS whole
FROM (VALUES (1, 2), (2, 2), (3, 8)) t(i,k) ORDER BY i;

-- query 5
SELECT nth_value(v, 0) OVER (ORDER BY v ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING) AS empty_frame,
       nth_value(v, NULL) OVER () AS missing_n,
       nth_value(v, BIGINT '9223372036854775807') IGNORE NULLS OVER () AS far_away
FROM (VALUES 1) t(v);

-- query 6
SELECT nth_value(sum(x), 1) OVER () AS total FROM (VALUES 1, 2) t(x);

-- query 7
SELECT nth_value(x, 1) OVER "W" AS first_x FROM (VALUES 1, 2) t(x)
WINDOW w AS (ORDER BY x ROWS CURRENT ROW)
ORDER BY nth_value(x, 1) OVER w DESC;

-- query 8
-- @expect_trino_error=MISSING_OVER,USER_ERROR
SELECT nth_value(1, 1);

-- query 9
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT nth_value(1);

-- query 10
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT nth_value(1) OVER ();

-- query 11
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT nth_value(1, CAST(1 AS DECIMAL(1,0)));

-- query 12
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT nth_value(1, CAST(1 AS DECIMAL(1,0))) OVER ();

-- query 13
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT nth_value(1, 0) OVER ();

-- query 14
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT nth_value(CAST(NULL AS INTEGER), -1) IGNORE NULLS OVER ();

-- query 15
-- @expect_trino_error=INVALID_WINDOW_REFERENCE,USER_ERROR
SELECT nth_value(1, 1) OVER w;

-- query 16
-- @expect_trino_error=INVALID_PARTITION_BY,USER_ERROR
SELECT nth_value(1, 1) OVER (w PARTITION BY 1) WINDOW w AS ();

-- query 17
-- @expect_trino_error=INVALID_ORDER_BY,USER_ERROR
SELECT nth_value(1, 1) OVER (w ORDER BY 1) WINDOW w AS (ORDER BY 1);

-- query 18
-- @expect_trino_error=INVALID_WINDOW_REFERENCE,USER_ERROR
SELECT nth_value(1, 1) OVER (w) WINDOW w AS (ROWS CURRENT ROW);

-- query 19
-- @expect_trino_error=DUPLICATE_WINDOW_NAME,USER_ERROR
SELECT 1 WINDOW w AS (), "W" AS ();

-- query 20
-- @expect_trino_error=NESTED_WINDOW,USER_ERROR
SELECT 1 WINDOW w AS (ORDER BY row_number() OVER ());

-- query 21
SELECT 1 AS constant_col FROM (VALUES 1,2) t(x) WINDOW w AS (ORDER BY sum(x));

-- query 22
-- @expect_trino_error=EXPRESSION_NOT_AGGREGATE,USER_ERROR
SELECT sum(x) FROM (VALUES 1,2) t(x) WINDOW w AS (ORDER BY x);

-- query 23
SELECT i, nth_value(a,n) IGNORE NULLS OVER w AS chosen, (nth_value(r,n) OVER w).x AS x
FROM (VALUES (1, ARRAY[1,2], CAST(ROW(10) AS ROW(x INTEGER)), 1),
             (2, NULL, CAST(ROW(20) AS ROW(x INTEGER)), 2),
             (3, ARRAY[3,4], CAST(ROW(30) AS ROW(x INTEGER)), 2)) t(i,a,r,n)
WINDOW w AS (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
ORDER BY i;

-- query 24
SELECT i, nth_value(i+n, n) OVER w AS chosen, nth_value(IF(i = 1, NULL, i), n) IGNORE NULLS OVER w AS non_null
FROM (SELECT i, IF(i=8193,8192,1) AS n FROM TABLE(sequence(1,8193)) AS t(i)) t
WINDOW w AS (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
ORDER BY i DESC LIMIT 2;

-- query 25
-- @expect_trino_error=INVALID_WINDOW_FRAME,USER_ERROR
SELECT row_number() OVER w WINDOW w AS (ROWS CURRENT ROW);

-- query 26
-- @expect_trino_error=NULL_TREATMENT_NOT_ALLOWED,USER_ERROR
SELECT rank() RESPECT NULLS OVER w WINDOW w AS (ORDER BY 1);

-- query 27
-- @expect_trino_error=EXPRESSION_NOT_AGGREGATE,USER_ERROR
SELECT nth_value(x,1) OVER w FROM (VALUES 1,2) t(x) WINDOW w AS () ORDER BY sum(x);

-- query 28
-- @expect_trino_error=INVALID_WINDOW_FRAME,USER_ERROR
SELECT nth_value(i,n) OVER (ORDER BY i ROWS BETWEEN d PRECEDING AND CURRENT ROW)
FROM (VALUES (1,0,0),(2,1,-1)) t(i,n,d);

-- query 29
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT nth_value(i,n) OVER (ORDER BY i ROWS BETWEEN d PRECEDING AND CURRENT ROW)
FROM (VALUES (1,0,0),(2,1,0)) t(i,n,d);

-- query 30
SELECT nth_value(i,n) OVER (ORDER BY i ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) AS chosen
FROM (VALUES (1,0)) t(i,n);

-- query 31
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT nth_value(i,n) OVER (ORDER BY i ROWS CURRENT ROW EXCLUDE CURRENT ROW)
FROM (VALUES (1,0)) t(i,n);

-- query 32
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.nth_rows;
