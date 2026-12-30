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
-- Row patterns with alternatives, repetitions, permutations and anchors find the preferred match,
-- and the skip clause decides where the search continues.

-- query 1
-- Failed logins before a login. The match takes as many as it can.
SELECT * FROM (VALUES ('a',1,'fail'),('a',2,'fail'),('a',3,'fail'),('a',4,'ok'),('a',5,'view'),('a',20,'fail'),('a',30,'ok'),('b',1,'ok'),('b',2,'fail')) e(uid, seq, act)
MATCH_RECOGNIZE (PARTITION BY uid ORDER BY seq
    MEASURES F.seq AS failed, S.seq AS logged_in
    PATTERN (F+ S)
    DEFINE F AS act = 'fail', S AS act = 'ok');

-- query 2
-- At least two failed logins.
SELECT * FROM (VALUES ('a',1,'fail'),('a',2,'fail'),('a',3,'fail'),('a',4,'ok'),('a',5,'view'),('a',20,'fail'),('a',30,'ok'),('b',1,'ok'),('b',2,'fail')) e(uid, seq, act)
MATCH_RECOGNIZE (PARTITION BY uid ORDER BY seq
    MEASURES F.seq AS failed, S.seq AS logged_in
    PATTERN (F{2,} S)
    DEFINE F AS act = 'fail', S AS act = 'ok');

-- query 3
-- Every failed login starts a match.
SELECT * FROM (VALUES ('a',1,'fail'),('a',2,'fail'),('a',3,'fail'),('a',4,'ok'),('a',5,'view'),('a',20,'fail'),('a',30,'ok'),('b',1,'ok'),('b',2,'fail')) e(uid, seq, act)
MATCH_RECOGNIZE (PARTITION BY uid ORDER BY seq
    MEASURES S.seq AS logged_in
    AFTER MATCH SKIP TO NEXT ROW
    PATTERN (F+ S)
    DEFINE F AS act = 'fail', S AS act = 'ok');

-- query 4
-- A greedy repetition takes more rows than a reluctant one.
SELECT * FROM (VALUES 1,2,3) e(seq)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES A.seq AS lo, B.seq AS hi
    AFTER MATCH SKIP TO NEXT ROW
    PATTERN (A B+)
    DEFINE A AS true);

-- query 5
SELECT * FROM (VALUES 1,2,3) e(seq)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES A.seq AS lo, B.seq AS hi
    AFTER MATCH SKIP TO NEXT ROW
    PATTERN (A B+?)
    DEFINE A AS true);

-- query 6
-- An empty match keeps its row number and constants, but reads no row.
SELECT * FROM (VALUES 1,2,3) e(seq)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES A.seq AS a, seq AS cur, 7 AS n
    PATTERN (A?)
    DEFINE A AS seq = 2);

-- query 7
-- An empty choice is preferred when it is written first.
SELECT * FROM (VALUES 1,2,3) e(seq)
MATCH_RECOGNIZE (PARTITION BY seq
    MEASURES seq AS cur, 7 AS n
    PATTERN (() | A)
    DEFINE A AS seq = 2);

-- query 8
-- The first alternative that leads to a match wins.
SELECT * FROM (VALUES 1,2,3) e(seq)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES A.seq AS a, B.seq AS b, C.seq AS c
    PATTERN ((A | B) C)
    DEFINE A AS true, C AS B.seq = 1);

-- query 9
-- A permutation prefers the written order.
SELECT * FROM (VALUES 1,2,3) e(seq)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES A.seq AS a, B.seq AS b, C.seq AS c
    PATTERN (PERMUTE(A, B, C))
    DEFINE A AS true);

-- query 10
SELECT * FROM (VALUES 1,2,3) e(seq)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES A.seq AS a, B.seq AS b, C.seq AS c
    PATTERN (PERMUTE(A, B, C))
    DEFINE A AS seq > 1, B AS seq < 3);

-- query 11
SELECT * FROM (VALUES 1,2,3) e(seq)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES A.seq AS a, B.seq AS b, C.seq AS c
    PATTERN (PERMUTE(A?, B??, C))
    DEFINE A AS seq < 3);

-- query 12
-- Anchors bind a match to the ends of the partition.
SELECT * FROM (VALUES 1,2,3) e(seq)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES A.seq AS a
    PATTERN (^A)
    DEFINE A AS true);

-- query 13
SELECT * FROM (VALUES 1,2,3) e(seq)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES A.seq AS a
    PATTERN (A$)
    DEFINE A AS true);

-- query 14
SELECT * FROM (VALUES 1,2,3) e(seq)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES A.seq AS a, B.seq AS b
    PATTERN ((A | B)* $)
    DEFINE A AS seq <> 2);

-- query 15
-- A loop ends with a round that takes no row.
SELECT * FROM (VALUES 1,2,3) e(seq)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES A.seq AS a, B.seq AS b
    PATTERN ((A?)* B)
    DEFINE A AS true);

-- query 16
SELECT * FROM (VALUES 1,2,3) e(seq)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES A.seq AS a, B.seq AS b
    PATTERN ((A??)* B)
    DEFINE A AS true);

-- query 17
SELECT * FROM (VALUES 1,2,3) e(seq)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES A.seq AS a, B.seq AS b
    PATTERN ((A??){2,3} B)
    DEFINE A AS true);

-- query 18
-- Quantifier bounds can be left out.
SELECT * FROM (VALUES 1,2,3) e(seq)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES A.seq AS a
    PATTERN (A{,})
    DEFINE A AS true);

-- query 19
SELECT * FROM (VALUES 1,2,3) e(seq)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES A.seq AS a
    PATTERN (A{0,1})
    DEFINE A AS true);

-- query 20
SELECT * FROM (VALUES 1,2,3) e(seq)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES A.seq AS a, B.seq AS b
    PATTERN (A{0,} B)
    DEFINE A AS seq < 0);

-- query 21
-- A subset reads the latest row of its variables.
SELECT * FROM (VALUES 1,2,3) e(seq)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES U.seq AS u
    PATTERN (A B C)
    SUBSET U = (A, B)
    DEFINE A AS true);

-- query 22
SELECT * FROM (VALUES 1,2,3) e(seq)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES U.seq AS u
    PATTERN (A B)
    SUBSET U = (B, B)
    DEFINE B AS U.seq = 2);

-- query 23
-- The search continues at the first or last row of a variable.
SELECT * FROM (VALUES 1,2,3,4,5) e(seq)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES A.seq AS a, C.seq AS c
    AFTER MATCH SKIP TO FIRST U
    PATTERN (A B C)
    SUBSET U = (B, C)
    DEFINE A AS true);

-- query 24
SELECT * FROM (VALUES 1,2,3,4,5) e(seq)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES A.seq AS a, C.seq AS c
    AFTER MATCH SKIP TO C
    PATTERN (A B C)
    DEFINE A AS true);

-- query 25
-- Conditions read the rows of their own path.
SELECT * FROM (VALUES 1,2,3,4) e(seq)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES A.seq AS a, B.seq AS b, C.seq AS c
    PATTERN ((A | B) (A | B) C)
    DEFINE C AS A.seq = 1 AND B.seq = 2 OR A.seq = 2 AND B.seq = 1 AND C.seq > 3);

-- query 26
-- Every alternative is tested against the row, so an error of a later one counts.
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT * FROM (VALUES 1) e(seq)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES A.seq AS a
    PATTERN (A | B)
    DEFINE A AS true, B AS 1 / (seq - seq) = 1);

-- query 27
-- The search cannot continue at the row it started from.
-- @expect_trino_error=GENERIC_USER_ERROR,USER_ERROR
SELECT * FROM (VALUES 1,2,3) e(seq)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES A.seq AS a
    AFTER MATCH SKIP TO FIRST A
    PATTERN (A B)
    DEFINE A AS true);

-- query 28
-- @expect_trino_error=GENERIC_USER_ERROR,USER_ERROR
SELECT * FROM (VALUES 1,2,3) e(seq)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES A.seq AS a
    AFTER MATCH SKIP TO B
    PATTERN (A B? C)
    DEFINE B AS false);

-- query 29
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT * FROM (VALUES 1,2,3) e(seq)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES A.seq AS a
    PATTERN (A{0})
    DEFINE A AS true);

-- query 30
-- @expect_trino_error=INVALID_RANGE,USER_ERROR
SELECT * FROM (VALUES 1,2,3) e(seq)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES A.seq AS a
    PATTERN (A{3,2})
    DEFINE A AS true);

-- query 31
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT * FROM (VALUES 1,2,3) e(seq)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES A.seq AS a
    PATTERN (A{2147483648})
    DEFINE A AS true);

-- query 32
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
SELECT * FROM (VALUES 1,2,3) e(seq)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES A.seq AS a
    PATTERN (A{-1})
    DEFINE A AS true);

-- query 33
-- @expect_trino_error=INVALID_LABEL,USER_ERROR
SELECT * FROM (VALUES 1,2,3) e(seq)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES A.seq AS a
    PATTERN (A B)
    SUBSET a = (B)
    DEFINE A AS true);

-- query 34
-- @expect_trino_error=INVALID_LABEL,USER_ERROR
SELECT * FROM (VALUES 1,2,3) e(seq)
MATCH_RECOGNIZE (ORDER BY seq
    MEASURES A.seq AS a
    AFTER MATCH SKIP TO Z
    PATTERN (A B)
    DEFINE A AS true);
