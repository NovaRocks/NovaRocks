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

-- @order_sensitive=false
-- Test Objective:
-- MATCH_RECOGNIZE finds consecutive rows of a partition and returns one row for each match.

-- query 1
-- A purchase directly after a page view of the same user.
SELECT * FROM (VALUES (1,1,'view'),(1,2,'view'),(1,3,'buy'),(2,1,'buy')) t(uid,seq,act)
MATCH_RECOGNIZE (PARTITION BY uid ORDER BY seq
    MEASURES V.seq AS viewed, B.seq AS bought
    PATTERN (V B)
    DEFINE V AS act = 'view', B AS act = 'buy');

-- query 2
-- An undefined variable matches any row. A match consumes its rows.
SELECT * FROM (VALUES 1,2,3,4,5) t(x)
MATCH_RECOGNIZE (ORDER BY x
    MEASURES A.x AS ax, B.x AS bx, x AS cur, A.x + B.x AS total
    PATTERN (A B)
    DEFINE A AS true);

-- query 3
-- A repeated variable reads its latest row.
SELECT * FROM (VALUES 1,2,3,4,5,6) t(x)
MATCH_RECOGNIZE (ORDER BY x
    MEASURES A.x AS ax, B.x AS bx
    PATTERN (A (B A))
    DEFINE A AS x > 1) AS m(p, q);

-- query 4
-- NULL does not satisfy a condition.
SELECT * FROM (VALUES (1,1),(2,NULL),(3,2),(4,3)) t(k,x)
MATCH_RECOGNIZE (ORDER BY k
    MEASURES A.k AS ak, B.k AS bk
    PATTERN (A B)
    DEFINE A AS x > 0, B AS x > A.x);

-- query 5
-- A variable without a row reads NULL. A failed attempt restarts one row later.
SELECT * FROM (VALUES (1,10),(2,20),(3,5),(4,6)) t(k,x)
MATCH_RECOGNIZE (ORDER BY k
    MEASURES A.k AS ak, B.k AS bk
    PATTERN (A B)
    DEFINE A AS B.x IS NULL AND x > 9, B AS x < A.x);

-- query 6
-- Rows with a NULL key are one partition.
SELECT count(*), sum(ax) FROM (VALUES (1,1),(1,2),(1,3),(NULL,4),(NULL,5)) t(g,x)
MATCH_RECOGNIZE (PARTITION BY g ORDER BY x
    MEASURES A.x AS ax
    PATTERN (A B)
    DEFINE A AS true);

-- query 7
-- Nested values keep their types.
SELECT g, s, r FROM (VALUES (1,ROW(7,'a')),(1,ROW(8,'b'))) t(g,x)
MATCH_RECOGNIZE (PARTITION BY g ORDER BY x
    MEASURES A.x AS r, typeof(B.x) AS s ONE ROW PER MATCH AFTER MATCH SKIP PAST LAST ROW
    PATTERN (A B)
    DEFINE A AS A.x[1] = 7);

-- query 8
-- An error in a condition is not a failed match.
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT * FROM (VALUES (1,2),(2,0)) t(k,x)
MATCH_RECOGNIZE (ORDER BY k
    MEASURES A.k AS ak
    PATTERN (A B)
    DEFINE A AS k = 1, B AS 1 / x > 0);

-- query 9
-- Rows no attempt reaches with B are not divided.
SELECT * FROM (VALUES (1,2),(2,0),(3,1)) t(k,x)
MATCH_RECOGNIZE (ORDER BY k
    MEASURES A.k AS ak
    PATTERN (A B)
    DEFINE A AS k = 1 , B AS 1 / (x - 5) > 0);

-- query 10
-- Measures read the matched rows.
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT * FROM (VALUES (1,0),(2,0)) t(k,x)
MATCH_RECOGNIZE (ORDER BY k
    MEASURES 1 / A.x AS q
    PATTERN (A)
    DEFINE A AS true);

-- query 11
-- No match.
SELECT * FROM (VALUES 1) t(x)
MATCH_RECOGNIZE (MEASURES x AS y
    PATTERN (A)
    DEFINE A AS x > 1);

-- query 12
-- MATCH_RECOGNIZE belongs to the relation before it.
SELECT a.y, b.y FROM (VALUES 1,2) t(x)
MATCH_RECOGNIZE (ORDER BY x
    MEASURES x AS y
    PATTERN (A)
    DEFINE A AS true) a JOIN (VALUES 2,3) t(x)
MATCH_RECOGNIZE (ORDER BY x
    MEASURES x AS y
    PATTERN (A)
    DEFINE A AS true) b ON a.y = b.y;

-- query 13
-- The order decides which row follows.
SELECT * FROM (VALUES (1,'x'),(2,'y')) t(k,v)
MATCH_RECOGNIZE (ORDER BY k DESC
    MEASURES A.v || B.v AS s
    PATTERN (A B)
    DEFINE A AS true);

-- query 14
-- @expect_trino_error=TABLE_HAS_NO_COLUMNS,USER_ERROR
SELECT * FROM (VALUES (1, 1)) t(g, x)
MATCH_RECOGNIZE (PATTERN (A) DEFINE A AS true);

-- query 15
-- @expect_trino_error=INVALID_LABEL,USER_ERROR
SELECT * FROM (VALUES (1, 1)) t(g, x)
MATCH_RECOGNIZE (PARTITION BY g PATTERN (A) DEFINE B AS true);

-- query 16
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT * FROM (VALUES (1, 1)) t(g, x)
MATCH_RECOGNIZE (PARTITION BY g PATTERN (A) DEFINE A AS x);

-- query 17
-- @expect_trino_error=INVALID_COLUMN_REFERENCE,USER_ERROR
SELECT * FROM (VALUES (1, 1)) t(g, x)
MATCH_RECOGNIZE (PARTITION BY g + 1 PATTERN (A) DEFINE A AS true);

-- query 18
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
SELECT * FROM (VALUES (1, 1)) t(g, x)
MATCH_RECOGNIZE (PARTITION BY g PATTERN (A) DEFINE A AS t.x > 1);

-- query 19
-- @expect_trino_error=NESTED_WINDOW,USER_ERROR
SELECT * FROM (VALUES (1, 1)) t(g, x)
MATCH_RECOGNIZE (PARTITION BY g PATTERN (A) DEFINE A AS row_number() OVER () > 1);

-- query 20
-- @expect_trino_error=NESTED_ROW_PATTERN_RECOGNITION,USER_ERROR
SELECT * FROM (VALUES (1, 1)) t(g, x)
MATCH_RECOGNIZE (PARTITION BY g PATTERN (A) DEFINE A AS EXISTS (SELECT 1 FROM (VALUES 1) u(y) MATCH_RECOGNIZE (MEASURES y AS y PATTERN (A) DEFINE A AS true)));

-- query 21
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT * FROM (VALUES (1, 1)) t(g, x)
MATCH_RECOGNIZE (PARTITION BY g MEASURES try(x) AS y PATTERN (A) DEFINE A AS true);

-- query 22
-- @expect_trino_error=AMBIGUOUS_NAME,USER_ERROR
SELECT * FROM (VALUES (1, 1)) t(g, G)
MATCH_RECOGNIZE (MEASURES 1 AS y PATTERN (A) DEFINE A AS true);
