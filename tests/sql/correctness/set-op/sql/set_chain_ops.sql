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
-- Test Objective:
-- 1. Validate chained set-operation semantics.
-- 2. Prevent regressions in operator composition ordering.
-- Test Flow:
-- 1. Build deterministic scalar branches.
-- 2. Compose UNION/EXCEPT/INTERSECT in one query.
-- 3. Assert ordered final output.
-- 4. Pair the columns of one operation of a chain by name.

-- query 1
SELECT x
FROM (
    (
        (
            SELECT CAST(1 AS BIGINT) AS x
            UNION ALL
            SELECT CAST(2 AS BIGINT)
            UNION ALL
            SELECT CAST(3 AS BIGINT)
            UNION ALL
            SELECT CAST(4 AS BIGINT)
        )
        EXCEPT
        (
            SELECT CAST(2 AS BIGINT) AS x
        )
    )
    INTERSECT
    (
        SELECT CAST(1 AS BIGINT) AS x
        UNION ALL
        SELECT CAST(3 AS BIGINT)
        UNION ALL
        SELECT CAST(5 AS BIGINT)
    )
) t
ORDER BY x;

-- query 2
SELECT 1 AS a, 2 AS b UNION CORRESPONDING SELECT 3 AS b, 4 AS a ORDER BY a;

-- query 3
SELECT 1 AS a, 2 AS b UNION CORRESPONDING SELECT 3 AS b, 4 AS c ORDER BY b;

-- query 4
SELECT 1 AS a, 2 AS b EXCEPT ALL CORRESPONDING SELECT 3 AS b;

-- query 5
SELECT a, b FROM (VALUES (1, 'x'), (1, 'x'), (2, 'y')) l(a, b)
INTERSECT ALL CORRESPONDING
SELECT b, a FROM (VALUES ('x', 1), ('x', 1), ('y', 3)) r(b, a);

-- query 6
-- The result keeps the names of the left side as they were written.
SELECT 1 AS "MyCol", 2 AS other UNION ALL CORRESPONDING SELECT 3 AS mycol ORDER BY 1;

-- query 7
-- Only the middle operation pairs its columns by name.
SELECT 1 AS a, 10 AS b
UNION ALL SELECT 2 AS b, 20 AS a
UNION ALL CORRESPONDING SELECT 30 AS b, 0 AS extra, 3 AS a
UNION ALL SELECT 4 AS b, 40 AS a
ORDER BY a;

-- query 8
SELECT a, b FROM (VALUES (1, 10), (2, 20), (3, 30)) l(a, b)
EXCEPT CORRESPONDING SELECT b, a FROM (VALUES (20, 2)) r(b, a)
UNION ALL SELECT 4 AS b, 40 AS a
ORDER BY a;

-- query 9
-- Each operation keeps what its own two sides share. INTERSECT goes first.
SELECT 1 AS a, 2 AS b, 3 AS c
UNION CORRESPONDING
SELECT 2 AS b, 1 AS a
INTERSECT CORRESPONDING
SELECT 9 AS d, 1 AS a, 2 AS b
EXCEPT ALL CORRESPONDING
SELECT 5 AS b, 1 AS e;

-- query 10
SELECT 1 AS a, DECIMAL '2.50' AS b UNION ALL CORRESPONDING SELECT 3 AS b, BIGINT '4' AS a ORDER BY a;

-- query 11
-- The order and the limit of a side apply before its columns are paired.
(SELECT a, b FROM (VALUES (1, 10), (2, 20)) l(a, b) ORDER BY a DESC LIMIT 1)
UNION ALL CORRESPONDING
(SELECT b, c, a FROM (VALUES (30, 5, 3), (40, 4, 4)) r(b, c, a) ORDER BY c LIMIT 1)
ORDER BY a;

-- query 12
WITH pairs AS (SELECT 1 AS a, 2 AS b UNION ALL CORRESPONDING SELECT 3 AS b, 4 AS a)
SELECT x.a, y.b FROM pairs x JOIN pairs y ON x.a = y.a ORDER BY x.a;

-- query 13
-- @expect_trino_error=MISMATCHED_COLUMN_ALIASES,USER_ERROR
SELECT 1 AS a UNION CORRESPONDING SELECT 2 AS b;

-- query 14
-- The other side does not have the repeated name.
-- @expect_trino_error=AMBIGUOUS_NAME,USER_ERROR
SELECT 1 AS a, 2 AS a, 3 AS b UNION CORRESPONDING SELECT 4 AS b;

-- query 15
-- @expect_trino_error=MISSING_COLUMN_NAME,USER_ERROR
SELECT 1 AS a UNION CORRESPONDING SELECT 2 AS a, 3;

-- query 16
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT 1 AS a UNION CORRESPONDING BY (a) SELECT 2 AS a;

-- query 17
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT 1 AS a, 2 AS b UNION CORRESPONDING SELECT true AS b, 3 AS a;
