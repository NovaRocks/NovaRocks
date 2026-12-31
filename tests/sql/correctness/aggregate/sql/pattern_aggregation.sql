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
-- An aggregate in a row pattern takes in the rows that its variables have in the match. It
-- follows the returned rows or sees the whole match, and a condition sees the tested row too.

-- query 1
SELECT * FROM (VALUES (1,10),(2,20),(3,30)) e(seq, v)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES PREV(v) AS prev_v, sum(v) AS d, RUNNING sum(v) AS subtotal, FINAL sum(v) AS total
    ALL ROWS PER MATCH
    PATTERN (A B+)
    DEFINE B AS v > PREV(v));

-- query 2
-- Which rows count depends on the variable, and which values on NULL.
SELECT * FROM (VALUES (1,CAST(NULL AS INTEGER)),(2,20),(3,30)) e(seq, v)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES count(*) AS n, count() AS n0, count(v) AS v, count(A.*) AS a, count(A.v) AS av,
             count(U.*) AS u, count(CLASSIFIER(B)) AS b
    ALL ROWS PER MATCH
    PATTERN (A B A)
    SUBSET U = (A, B)
    DEFINE A AS true);

-- query 3
-- Arguments may use names and match numbers. A constant is taken in for every row.
SELECT * FROM (VALUES 1,2,3,4) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES sum(1) AS ones, sum(A.id + MATCH_NUMBER()) AS a, max_by(U.id, -U.id) AS least,
             array_agg(CLASSIFIER()) AS names, FINAL array_agg(id) AS ids
    ALL ROWS PER MATCH
    PATTERN (A B)
    SUBSET U = (A, B)
    DEFINE A AS true);

-- query 4
-- One row per match has the whole match. Different functions keep their own types.
SELECT * FROM (VALUES ('a',1,1.5),('a',2,2.5),('a',3,3.5),('b',1,4.0),('b',2,6.0)) e(uid, id, v)
MATCH_RECOGNIZE (PARTITION BY uid ORDER BY id
    MEASURES sum(v) AS s, avg(v) AS a, min(B.v) AS mn, max(v) AS mx, bool_and(v > 2) AS every,
             count(DISTINCT_ID.*) AS n
    ONE ROW PER MATCH
    PATTERN (DISTINCT_ID B+)
    DEFINE B AS true);

-- query 5
-- Empty matches have empty results. Unmatched rows have none.
SELECT * FROM (VALUES 1,2,3) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES count(*) AS n, sum(id) AS s, FINAL count(*) AS f, coalesce(sum(id), -1) AS c
    ALL ROWS PER MATCH
    PATTERN (A?)
    DEFINE A AS id = 2);

-- query 6
SELECT * FROM (VALUES 1,2,3) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES count(*) AS n, sum(id) AS s, coalesce(sum(id), -1) AS c
    ALL ROWS PER MATCH WITH UNMATCHED ROWS
    PATTERN (A B)
    DEFINE A AS id = 2);

-- query 7
-- Excluded rows are taken in, and a later match starts again.
SELECT * FROM (VALUES 1,2,3,4,5,6) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES sum(id) AS s, sum(B.id) AS b, FINAL sum(id) AS f
    ALL ROWS PER MATCH
    PATTERN (A {- B -} C)
    DEFINE A AS true);

-- query 8
SELECT * FROM (VALUES 1,2,3,4) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES MATCH_NUMBER() AS n, sum(id) AS s, FINAL sum(id) AS f
    ALL ROWS PER MATCH
    AFTER MATCH SKIP TO NEXT ROW
    PATTERN (A B)
    DEFINE A AS true);

-- query 9
-- A condition takes in the row that it tests.
SELECT * FROM (VALUES 1,2,3) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES count(A.*) AS n, sum(id) AS s
    ALL ROWS PER MATCH
    PATTERN (A+)
    DEFINE A AS RUNNING count(*) < 3);

-- query 10
SELECT * FROM (VALUES 1,2,3,4,5,6) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES FIRST(id) AS f, LAST(id) AS l, sum(id) AS s
    PATTERN (A+)
    DEFINE A AS sum(id) <= 9);

-- query 11
-- An average of an earlier variable.
SELECT * FROM (VALUES (1,10),(2,14),(3,13),(4,11),(5,30)) e(id, v)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES CLASSIFIER() AS name, avg(A.v) AS a
    ALL ROWS PER MATCH
    PATTERN (A A B+)
    DEFINE B AS v < avg(A.v) + 2);

-- query 12
-- Paths with different histories stay apart when a condition takes them in.
SELECT * FROM (VALUES 1,2,3) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES CLASSIFIER() AS name, array_agg(CLASSIFIER()) AS names
    ALL ROWS PER MATCH
    PATTERN ((A | B) (A | B) C)
    DEFINE C AS array_join(array_agg(CLASSIFIER()), '') = 'BBC');

-- query 13
SELECT * FROM (VALUES 1,2,3) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES CLASSIFIER() AS name
    ALL ROWS PER MATCH
    PATTERN ((A | B) (A | B) C)
    DEFINE C AS count(B.*) = 2);

-- query 14
-- Each failure run, with a count that follows the rows and one of the whole run.
SELECT * FROM (VALUES ('a',1,'fail'),('a',2,'fail'),('a',3,'fail'),('a',4,'ok'),('a',5,'view'),('a',20,'fail'),('a',30,'ok'),('b',1,'ok'),('b',2,'fail')) e(uid, seq, act)
MATCH_RECOGNIZE (PARTITION BY uid ORDER BY seq
    MEASURES RUNNING count(F.*) AS so_far, FINAL count(F.*) AS total
    ALL ROWS PER MATCH
    PATTERN (F+ S)
    DEFINE F AS act = 'fail', S AS act = 'ok');

-- query 15
-- A subquery is a value of each row that is taken in.
SELECT * FROM (VALUES 1,2) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES sum(id + (SELECT 2)) AS s, count(id IN (SELECT 1)) AS n
    ALL ROWS PER MATCH
    PATTERN (A B)
    DEFINE A AS true);

-- query 16
-- Many rows in one match.
SELECT * FROM (SELECT x FROM UNNEST(sequence(1, 5000)) t(x))
MATCH_RECOGNIZE (ORDER BY x
    MEASURES count(*) AS n, sum(A.x) AS a, sum(B.x) AS b, FIRST(x) AS f, LAST(x, 4999) AS l
    PATTERN ((A | B)+)
    DEFINE A AS x % 2 = 0);

-- query 17
-- An argument that fails is an error of the query.
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT * FROM (VALUES 1,2) e(id)
MATCH_RECOGNIZE (ORDER BY id MEASURES sum(10 / (2 - id)) AS s PATTERN (A B) DEFINE A AS true);

-- query 18
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT * FROM (VALUES 1) e(id)
MATCH_RECOGNIZE (MEASURES sum(DISTINCT id) AS s PATTERN (A) DEFINE A AS true);

-- query 19
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT * FROM (VALUES 1) e(id)
MATCH_RECOGNIZE (MEASURES array_agg(id ORDER BY id) AS s PATTERN (A) DEFINE A AS true);

-- query 20
-- @expect_trino_error=NESTED_AGGREGATION,USER_ERROR
SELECT * FROM (VALUES 1) e(id)
MATCH_RECOGNIZE (MEASURES sum(count(id)) AS s PATTERN (A) DEFINE A AS true);

-- query 21
-- @expect_trino_error=INVALID_NAVIGATION_NESTING,USER_ERROR
SELECT * FROM (VALUES 1) e(id)
MATCH_RECOGNIZE (MEASURES sum(LAST(id)) AS s PATTERN (A) DEFINE A AS true);

-- query 22
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
SELECT * FROM (VALUES 1) e(id)
MATCH_RECOGNIZE (MEASURES sum(A.id + id) AS s PATTERN (A) DEFINE A AS true);

-- query 23
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT * FROM (VALUES 1) e(id)
MATCH_RECOGNIZE (MEASURES sum(A.*) AS s PATTERN (A) DEFINE A AS true);

-- query 24
-- @expect_trino_error=INVALID_PROCESSING_MODE,USER_ERROR
SELECT * FROM (VALUES 1) e(id)
MATCH_RECOGNIZE (MEASURES RUNNING abs(id) AS s PATTERN (A) DEFINE A AS true);
