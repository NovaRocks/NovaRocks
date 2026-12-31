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
-- A pattern sees every row of its partition in order, whichever file and worker
-- held it, and never matches across two partitions.

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.events (uid INT, seq INT, act VARCHAR) WITH (format_version = 3);
INSERT INTO ${case_db}.events VALUES ROW(1, 3, 'buy');
INSERT INTO ${case_db}.events VALUES ROW(2, 1, 'buy'), ROW(1, 1, 'view');
INSERT INTO ${case_db}.events VALUES ROW(1, 2, 'view');

-- query 2
-- @explain_contains=EXCHANGE
-- @explain_contains=ROW PATTERN
SELECT * FROM ${case_db}.events
MATCH_RECOGNIZE (PARTITION BY uid ORDER BY seq
    MEASURES V.seq AS viewed, B.seq AS bought
    PATTERN (V B)
    DEFINE V AS act = 'view', B AS act = 'buy');

-- query 3
-- The next earlier view takes the place of a deleted one.
-- @skip_result_check=true
DELETE FROM ${case_db}.events WHERE uid = 1 AND seq = 2;

-- query 4
SELECT * FROM ${case_db}.events
MATCH_RECOGNIZE (PARTITION BY uid ORDER BY seq
    MEASURES V.seq AS viewed, B.seq AS bought
    PATTERN (V B)
    DEFINE V AS act = 'view', B AS act = 'buy');

-- query 5
-- Without partitions the purchases of both users follow each other.
SELECT * FROM ${case_db}.events
MATCH_RECOGNIZE (ORDER BY uid DESC, seq
    MEASURES A.uid AS first_user, B.uid AS second_user, B.seq AS seq
    PATTERN (A B)
    DEFINE A AS act = 'buy');

-- query 6
-- @skip_result_check=true
DELETE FROM ${case_db}.events WHERE uid = 1 AND act = 'buy';

-- query 7
SELECT * FROM ${case_db}.events
MATCH_RECOGNIZE (PARTITION BY uid ORDER BY seq
    MEASURES V.seq AS viewed, B.seq AS bought
    PATTERN (V B)
    DEFINE V AS act = 'view', B AS act = 'buy');

-- query 8
-- Many partitions over several batches. Each has 100 rows and a match takes 3.
SELECT count(*) AS matches, count(DISTINCT p) AS partitions,
       sum(IF(b = a + 1 AND c = a + 2, 1, 0)) AS consecutive, min(a) AS first, max(c) AS last
FROM (SELECT mod(i, 97) AS p, i / 97 AS n FROM TABLE(sequence(0, 9699)) AS s(i))
MATCH_RECOGNIZE (PARTITION BY p ORDER BY n
    MEASURES A.n AS a, B.n AS b, C.n AS c
    PATTERN (A B C)
    DEFINE A AS mod(n, 2) = 1, C AS n > B.n AND B.n > A.n);

-- query 9
-- The order of the keys and the place of NULL are part of the input.
SELECT * FROM (VALUES (1, NULL), (1, 1), (1, 2)) t(g, x)
MATCH_RECOGNIZE (PARTITION BY g ORDER BY x DESC NULLS FIRST
    MEASURES A.x AS a, B.x AS b, C.x AS c
    PATTERN (A B C)
    DEFINE A AS x IS NULL);

-- query 10
-- Each match needs one row from either file.
-- @skip_result_check=true
CREATE TABLE ${case_db}.points (x INT) WITH (format_version = 3);
INSERT INTO ${case_db}.points VALUES ROW(3), ROW(1);
INSERT INTO ${case_db}.points VALUES ROW(4), ROW(2);

-- query 11
-- @explain_contains=MERGING-EXCHANGE [x ASC NULLS LAST]
SELECT a, b FROM ${case_db}.points
MATCH_RECOGNIZE (ORDER BY x
    MEASURES A.x AS a, B.x AS b
    PATTERN (A B)
    DEFINE B AS B.x = A.x + 1)
ORDER BY a;

-- query 12
SELECT x, m, c FROM ${case_db}.points
MATCH_RECOGNIZE (ORDER BY x
    MEASURES MATCH_NUMBER() AS m, CLASSIFIER() AS c
    ALL ROWS PER MATCH
    PATTERN (A B)
    DEFINE B AS B.x = A.x + 1)
ORDER BY x;

-- query 13
WITH SESSION distributed_sort = false
SELECT a, b FROM ${case_db}.points
MATCH_RECOGNIZE (ORDER BY x
    MEASURES A.x AS a, B.x AS b
    PATTERN (A B)
    DEFINE B AS B.x = A.x + 1)
ORDER BY a;
