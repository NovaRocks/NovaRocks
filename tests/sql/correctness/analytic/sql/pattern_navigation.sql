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
-- FIRST and LAST choose a row of the match, PREV and NEXT move from it within the partition.
-- RUNNING sees the match up to the row, FINAL sees all of it. Conditions keep every candidate
-- that such a read can still tell apart.

-- query 1
-- Moves leave the match but not the partition.
SELECT * FROM (VALUES ('a',1),('a',2),('a',3),('a',4),('b',1)) e(uid, id)
MATCH_RECOGNIZE (PARTITION BY uid ORDER BY id
    MEASURES PREV(id) AS p, PREV(id, 2) AS p2, NEXT(id) AS n, NEXT(id, 9) AS far, PREV(id, 0) AS here
    ALL ROWS PER MATCH
    AFTER MATCH SKIP PAST LAST ROW
    PATTERN (B B)
    DEFINE B AS id > 1);

-- query 2
-- FIRST and LAST count the rows of their variables.
SELECT * FROM (VALUES 1,2,3,4,5) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES FIRST(id) AS f, FIRST(A.id, 1) AS a1, LAST(B.id) AS b, LAST(B.id, 1) AS b1,
             LAST(U.id, 2) AS u2, FIRST(id, 2147483647) AS none
    ALL ROWS PER MATCH
    PATTERN (A B A B B)
    SUBSET U = (A, B)
    DEFINE A AS true);

-- query 3
-- RUNNING is the default.
SELECT * FROM (VALUES (1,10),(2,20),(3,30)) e(seq, v)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES LAST(v) AS d, RUNNING LAST(v) AS r, FINAL LAST(v) AS f,
             FIRST(B.v) AS fb, FINAL FIRST(B.v) AS ffb, FINAL LAST(v, 1) AS f1
    ALL ROWS PER MATCH
    PATTERN (A B+)
    DEFINE B AS v > PREV(v));

-- query 4
-- One row per match reads from the last row.
SELECT * FROM (VALUES (1,10),(2,20),(3,30),(4,5),(5,6)) e(seq, v)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES FIRST(v) AS f, LAST(v) AS l, PREV(v) AS p, NEXT(v) AS n, FINAL LAST(A.v) AS a
    ONE ROW PER MATCH
    PATTERN (A B+)
    DEFINE B AS v > PREV(v));

-- query 5
-- A move starts from a chosen row.
SELECT * FROM (VALUES 1,2,3,4) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES PREV(FIRST(B.id)) AS p, NEXT(LAST(A.id), 2) AS n, PREV(FINAL LAST(id)) AS fl,
             NEXT(FIRST(id, 1), 3) AS out
    ALL ROWS PER MATCH
    PATTERN (A B B)
    DEFINE A AS id > 1);

-- query 6
-- The whole argument is read at the chosen row, names and numbers included.
SELECT * FROM (VALUES 1,2,3) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES LAST(A.id + 1, 1) AS none, PREV(A.id IS NULL) AS absent, NEXT(CLASSIFIER()) AS name,
             LAST(1 + MATCH_NUMBER() * A.id) AS n, FIRST(CLASSIFIER(U)) AS u
    ALL ROWS PER MATCH
    PATTERN (A B C)
    SUBSET U = (B, C)
    DEFINE A AS true);

-- query 7
-- Rows outside every match, empty matches and excluded rows.
SELECT * FROM (VALUES 1,2,3,4) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES FIRST(id) AS f, PREV(id) AS p, coalesce(LAST(id), -1) AS l
    ALL ROWS PER MATCH WITH UNMATCHED ROWS
    PATTERN (A B)
    DEFINE A AS id = 2);

-- query 8
SELECT * FROM (VALUES 1,2) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES FIRST(id) AS f, PREV(id) AS p, NEXT(id) AS n, coalesce(LAST(id), -1) AS l
    ALL ROWS PER MATCH
    PATTERN (A?)
    DEFINE A AS id = 2);

-- query 9
SELECT * FROM (VALUES 1,2,3,4) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES PREV(id) AS p, FINAL LAST(B.id) AS l, LAST(CLASSIFIER(), 1) AS name
    ALL ROWS PER MATCH
    PATTERN (A {- B+ -} C)
    DEFINE B AS id < 4);

-- query 10
-- A failed attempt that is within five steps of the previous one, then a success.
SELECT * FROM (VALUES ('a',1,'fail'),('a',2,'fail'),('a',3,'fail'),('a',4,'ok'),('a',5,'view'),('a',20,'fail'),('a',30,'ok'),('b',1,'ok'),('b',2,'fail')) e(uid, seq, act)
MATCH_RECOGNIZE (PARTITION BY uid ORDER BY seq
    MEASURES FIRST(F.seq) AS first_fail, LAST(F.seq) AS last_fail, S.seq AS success
    PATTERN (F+ S)
    DEFINE F AS act = 'fail', S AS act = 'ok' AND seq - PREV(seq) <= 5);

-- query 11
-- The second path has three rows of A when the first has two.
SELECT * FROM (VALUES 1,2,3,4,5) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES CLASSIFIER() AS name
    ALL ROWS PER MATCH
    PATTERN ((B A | A A) B A C)
    DEFINE C AS LAST(A.id, 2) = 1);

-- query 12
-- Paths that look alike until a later row moves onto their names.
SELECT * FROM (VALUES 1,2,3) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES CLASSIFIER() AS name
    ALL ROWS PER MATCH
    PATTERN (X (A | B) C)
    DEFINE C AS NEXT(LAST(CLASSIFIER(X))) = 'B');

-- query 13
SELECT * FROM (VALUES 1,2,3,4) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES CLASSIFIER() AS name
    ALL ROWS PER MATCH
    PATTERN ((A X | B X) Y C)
    DEFINE C AS PREV(LAST(CLASSIFIER(X))) = 'B');

-- query 14
-- Paths merge while no condition can tell them apart, and the preferred one stays.
SELECT * FROM (VALUES 1,2,3,4) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES CLASSIFIER() AS name
    ALL ROWS PER MATCH
    PATTERN ((A | B) X Y C)
    DEFINE C AS PREV(LAST(CLASSIFIER(X))) = 'B');

-- query 15
SELECT * FROM (VALUES 1,2,3,4) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES CLASSIFIER() AS name
    ALL ROWS PER MATCH
    PATTERN ((B | A) X Y C)
    DEFINE C AS PREV(LAST(CLASSIFIER(X))) = 'B');

-- query 16
-- A subquery is a value of each input row.
SELECT * FROM (VALUES 1,2,3) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES (SELECT max(x) FROM (VALUES 4,7) t(x)) AS s, id + (SELECT 3) AS plus,
             LAST(A.id = (SELECT 1)) AS nested, PREV(id IN (SELECT 1)) AS previous,
             EXISTS (SELECT 1) AS found
    ALL ROWS PER MATCH
    PATTERN (A B)
    DEFINE B AS id = (SELECT 2));

-- query 17
-- An empty match has no row, and so no value of a subquery.
SELECT * FROM (VALUES 1) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES (SELECT 4) AS s, EXISTS (SELECT 1) AS found, id IN (SELECT 1) AS within, 4 AS four
    ALL ROWS PER MATCH
    PATTERN (A?)
    DEFINE A AS id IN (SELECT 5));

-- query 18
-- Lists are tested in the match.
SELECT * FROM (VALUES 1,2,3) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES FIRST(id) IN (1, 5) AS a, CLASSIFIER() IN ('B', 'C') AS b
    ALL ROWS PER MATCH
    PATTERN (A B C)
    DEFINE C AS LAST(A.id) IN (1, NULL));

-- query 19
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT * FROM (VALUES 1) e(id)
MATCH_RECOGNIZE (MEASURES LAST(id) IN (SELECT 1) AS m PATTERN (A) DEFINE A AS true);

-- query 20
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT * FROM (VALUES 1) e(id)
MATCH_RECOGNIZE (MEASURES (SELECT id) AS m PATTERN (A) DEFINE A AS true);

-- query 21
-- @expect_trino_error=INVALID_NAVIGATION_NESTING,USER_ERROR
SELECT * FROM (VALUES 1) e(id)
MATCH_RECOGNIZE (MEASURES LAST(PREV(id)) AS m PATTERN (A) DEFINE A AS true);

-- query 22
-- @expect_trino_error=INVALID_NAVIGATION_NESTING,USER_ERROR
SELECT * FROM (VALUES 1) e(id)
MATCH_RECOGNIZE (MEASURES PREV(LAST(id) + 1) AS m PATTERN (A) DEFINE A AS true);

-- query 23
-- @expect_trino_error=INVALID_PROCESSING_MODE,USER_ERROR
SELECT * FROM (VALUES 1) e(id)
MATCH_RECOGNIZE (MEASURES 1 AS m PATTERN (A) DEFINE A AS FINAL LAST(id) = 1);

-- query 24
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT * FROM (VALUES 1) e(id)
MATCH_RECOGNIZE (MEASURES PREV(id, 2147483648) AS m PATTERN (A) DEFINE A AS true);

-- query 25
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
SELECT * FROM (VALUES 1) e(id)
MATCH_RECOGNIZE (MEASURES LAST(A.id + B.id) AS m PATTERN (A B) DEFINE A AS true);
