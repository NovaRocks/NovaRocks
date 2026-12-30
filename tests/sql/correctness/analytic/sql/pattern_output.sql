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
-- A match returns one row or its own rows. Each returned row knows its number, its variable and
-- what the match has seen up to it. Excluded rows are matched but not returned.

-- query 1
-- Every row of a match, with what the match knows at that row.
SELECT * FROM (VALUES ('a',1,'fail'),('a',2,'fail'),('a',3,'fail'),('a',4,'ok'),('a',5,'view'),('a',20,'fail'),('a',30,'ok'),('b',1,'ok'),('b',2,'fail')) e(uid, seq, act)
MATCH_RECOGNIZE (PARTITION BY uid ORDER BY seq
    MEASURES MATCH_NUMBER() AS n, CLASSIFIER() AS name, F.seq AS failed, S.seq AS logged_in
    ALL ROWS PER MATCH
    PATTERN (F+ S)
    DEFINE F AS act = 'fail', S AS act = 'ok');

-- query 2
-- One row knows the whole match.
SELECT * FROM (VALUES ('a',1,'fail'),('a',2,'fail'),('a',3,'fail'),('a',4,'ok'),('a',5,'view'),('a',20,'fail'),('a',30,'ok'),('b',1,'ok'),('b',2,'fail')) e(uid, seq, act)
MATCH_RECOGNIZE (PARTITION BY uid ORDER BY seq
    MEASURES MATCH_NUMBER() AS n, CLASSIFIER() AS name, CLASSIFIER(F) AS failed, seq AS last_seq
    ONE ROW PER MATCH
    PATTERN (F+ S)
    DEFINE F AS act = 'fail', S AS act = 'ok');

-- query 3
-- Rows outside every match have no measures, not even constant ones.
SELECT * FROM (VALUES ('a',1,'fail'),('a',2,'fail'),('a',3,'fail'),('a',4,'ok'),('a',5,'view'),('a',20,'fail'),('a',30,'ok'),('b',1,'ok'),('b',2,'fail')) e(uid, seq, act)
MATCH_RECOGNIZE (PARTITION BY uid ORDER BY seq
    MEASURES MATCH_NUMBER() AS n, CLASSIFIER() AS name, 7 AS seven, coalesce(F.seq, -1) AS failed
    ALL ROWS PER MATCH WITH UNMATCHED ROWS
    PATTERN (F+ S)
    DEFINE F AS act = 'fail', S AS act = 'ok');

-- query 4
-- Keys come first, each as often as it is written. The other columns follow the measures.
SELECT * FROM (VALUES (1, 10, 'x'), (2, 10, 'y')) e(id, v, t)
MATCH_RECOGNIZE (PARTITION BY v ORDER BY id, v, id DESC
    MEASURES CLASSIFIER() AS name
    ALL ROWS PER MATCH
    PATTERN (A+)
    DEFINE A AS true);

-- query 5
-- An empty match has a number and no name. It is shown unless it is omitted.
SELECT * FROM (VALUES (1, 'n'), (2, 'y'), (3, 'n')) e(id, v)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES MATCH_NUMBER() AS n, CLASSIFIER() AS name, A.id AS a, 7 AS seven
    ALL ROWS PER MATCH
    PATTERN (A?)
    DEFINE A AS v = 'y');

-- query 6
SELECT * FROM (VALUES (1, 'n'), (2, 'y'), (3, 'n')) e(id, v)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES MATCH_NUMBER() AS n, CLASSIFIER() AS name
    ALL ROWS PER MATCH SHOW EMPTY MATCHES
    PATTERN (A?)
    DEFINE A AS v = 'y');

-- query 7
-- The number of an omitted match is still taken.
SELECT * FROM (VALUES (1, 'n'), (2, 'y'), (3, 'n')) e(id, v)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES MATCH_NUMBER() AS n, CLASSIFIER() AS name
    ALL ROWS PER MATCH OMIT EMPTY MATCHES
    PATTERN (A?)
    DEFINE A AS v = 'y');

-- query 8
-- An empty match is a match, so its row is not unmatched.
SELECT * FROM (VALUES (1, 'n'), (2, 'y'), (3, 'n')) e(id, v)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES MATCH_NUMBER() AS n, 7 AS seven
    ALL ROWS PER MATCH WITH UNMATCHED ROWS
    PATTERN (A?)
    DEFINE A AS v = 'y');

-- query 9
-- Overlapping matches return a row more than once.
SELECT * FROM (VALUES 1,2,3) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES MATCH_NUMBER() AS n, CLASSIFIER() AS name
    ALL ROWS PER MATCH
    AFTER MATCH SKIP TO NEXT ROW
    PATTERN (A B)
    DEFINE B AS true);

-- query 10
-- A row that starts no match is only unmatched if no earlier match has it.
SELECT * FROM (VALUES (1, 'a'), (2, 'a'), (3, 'b'), (4, 'b'), (5, 'a')) e(id, v)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES MATCH_NUMBER() AS n
    ALL ROWS PER MATCH WITH UNMATCHED ROWS
    AFTER MATCH SKIP TO NEXT ROW
    PATTERN (A+ B)
    DEFINE A AS v = 'a', B AS v = 'b');

-- query 11
-- Excluded rows belong to the match but are not returned.
SELECT * FROM (VALUES 1,2,3,4,5,6) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES CLASSIFIER() AS name, B.id AS b
    ALL ROWS PER MATCH
    PATTERN (A {- B+ -} C)
    DEFINE A AS id = 1, B AS id < 5, C AS id = 5);

-- query 12
-- An exclusion inside another one adds nothing.
SELECT * FROM (VALUES 1,2,3,4,5,6) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES CLASSIFIER() AS name
    ALL ROWS PER MATCH
    PATTERN (A {- B {- C -} D -} E)
    DEFINE A AS true);

-- query 13
-- An exclusion can repeat, and the same variable can be returned elsewhere.
SELECT * FROM (VALUES 1,2,3,4,5,6) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES CLASSIFIER() AS name, MATCH_NUMBER() AS n
    ALL ROWS PER MATCH
    PATTERN ((A {- A -})+ A?)
    DEFINE A AS id <> 6);

-- query 14
-- A match whose rows are all excluded returns none.
SELECT * FROM (VALUES 1,2,3,4,5,6) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES CLASSIFIER() AS name
    ALL ROWS PER MATCH
    PATTERN ({- A B -})
    DEFINE A AS true);

-- query 15
-- One row per match ignores exclusions.
SELECT * FROM (VALUES 1,2,3,4,5,6) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES CLASSIFIER() AS name, B.id AS b
    ONE ROW PER MATCH
    PATTERN (A {- B B -})
    DEFINE A AS true);

-- query 16
-- The name of the latest row with one of the variables.
SELECT * FROM (VALUES 1,2,3,4,5,6) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES CLASSIFIER(U) AS u, CLASSIFIER(C) AS c, CLASSIFIER() AS name
    ALL ROWS PER MATCH
    PATTERN (A B C)
    SUBSET U = (A, B)
    DEFINE A AS true);

-- query 17
-- Quoted variables keep their case.
SELECT * FROM (VALUES 1,2) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES CLASSIFIER() AS name, CLASSIFIER("a") AS quoted
    ALL ROWS PER MATCH
    PATTERN (a "a")
    DEFINE a AS true);

-- query 18
-- A condition reads the name of an earlier row and the number of its own match.
SELECT * FROM (VALUES 1,2,3,4) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES CLASSIFIER(U) AS u, MATCH_NUMBER() AS n
    ALL ROWS PER MATCH
    PATTERN ((A | B) C)
    SUBSET U = (A, B)
    DEFINE A AS MATCH_NUMBER() > 1, C AS CLASSIFIER(U) = 'B' OR MATCH_NUMBER() = 2);

-- query 19
-- The name of the tested row is the tested variable.
SELECT * FROM (VALUES 1,2,3) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES CLASSIFIER() AS name
    ALL ROWS PER MATCH
    PATTERN ((A | B)+)
    SUBSET U = (A, B)
    DEFINE A AS CLASSIFIER() = 'B', B AS CLASSIFIER(U) = 'B');

-- query 20
-- Numbers start again in every partition.
SELECT uid, max(n), count(*) FROM (VALUES ('a',1,'fail'),('a',2,'fail'),('a',3,'fail'),('a',4,'ok'),('a',5,'view'),('a',20,'fail'),('a',30,'ok'),('b',1,'ok'),('b',2,'fail')) e(uid, seq, act)
MATCH_RECOGNIZE (PARTITION BY uid ORDER BY seq
    MEASURES MATCH_NUMBER() AS n
    ALL ROWS PER MATCH
    PATTERN (A)
    DEFINE A AS true)
GROUP BY uid;

-- query 21
-- The result is an ordinary relation.
SELECT m.uid, m.name, x.k FROM (VALUES ('a',1,'fail'),('a',2,'fail'),('a',3,'fail'),('a',4,'ok'),('a',5,'view'),('a',20,'fail'),('a',30,'ok'),('b',1,'ok'),('b',2,'fail')) e(uid, seq, act)
MATCH_RECOGNIZE (PARTITION BY uid ORDER BY seq
    MEASURES CLASSIFIER() AS name
    ALL ROWS PER MATCH
    PATTERN (F+ S)
    DEFINE F AS act = 'fail', S AS act = 'ok') AS m
JOIN (VALUES ('F', 1), ('S', 2)) x(name, k) ON m.name = x.name
WHERE m.seq > 2;

-- query 22
-- A measure that fails outside a match is not evaluated there.
SELECT * FROM (VALUES (1, 0), (2, 1)) e(id, v)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES 10 / coalesce(A.v, 0) AS q
    ALL ROWS PER MATCH WITH UNMATCHED ROWS
    PATTERN (A)
    DEFINE A AS v > 0);

-- query 23
-- @expect_trino_error=INVALID_ROW_PATTERN,USER_ERROR
SELECT * FROM (VALUES 1) e(id)
MATCH_RECOGNIZE (ORDER BY id
    ALL ROWS PER MATCH WITH UNMATCHED ROWS
    PATTERN (A {- B -})
    DEFINE A AS true);

-- query 24
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT * FROM (VALUES 1) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES CLASSIFIER(X) AS name
    PATTERN (A)
    DEFINE A AS true);

-- query 25
-- @expect_trino_error=INVALID_PATTERN_RECOGNITION_FUNCTION,USER_ERROR
SELECT * FROM (VALUES 1) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES CLASSIFIER(DISTINCT A) AS name
    PATTERN (A)
    DEFINE A AS true);

-- query 26
-- @expect_trino_error=INVALID_PROCESSING_MODE,USER_ERROR
SELECT * FROM (VALUES 1) e(id)
MATCH_RECOGNIZE (ORDER BY id
    MEASURES RUNNING CLASSIFIER() AS name
    PATTERN (A)
    DEFINE A AS true);

-- query 27
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT CLASSIFIER();
