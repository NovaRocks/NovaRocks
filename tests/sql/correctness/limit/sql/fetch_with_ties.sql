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
-- 1. FETCH FIRST ... WITH TIES returns every row equal to its last row by all sort keys.
-- 2. Rows that OFFSET skipped stay skipped, even inside the boundary group.
-- 3. Peers stored on different workers survive the local limits.

-- query 1
-- Six files hold the boundary groups, so no worker sees a whole group.
-- @skip_result_check=true
CREATE TABLE ${case_db}.t_ties (score INTEGER, tier INTEGER, id INTEGER) WITH (format_version = 3);
INSERT INTO ${case_db}.t_ties VALUES (9, 1, 1), (8, 1, 5);
INSERT INTO ${case_db}.t_ties VALUES (9, 1, 2), (NULL, 1, 6);
INSERT INTO ${case_db}.t_ties VALUES (9, 1, 3), (7, 3, 8);
INSERT INTO ${case_db}.t_ties VALUES (9, 2, 4), (NULL, 1, 7);
INSERT INTO ${case_db}.t_ties VALUES (3, 1, 9), (3, 2, 10);
INSERT INTO ${case_db}.t_ties VALUES (3, 3, 11), (4, 1, 12);

-- query 2
-- The skipped row belongs to the group that the boundary row keeps.
SELECT score, tier FROM ${case_db}.t_ties ORDER BY score DESC, tier OFFSET 1 ROW FETCH NEXT 1 ROW WITH TIES;

-- query 3
SELECT score, tier FROM ${case_db}.t_ties ORDER BY score DESC, tier OFFSET 1 ROW FETCH NEXT 1 ROW ONLY;

-- query 4
-- Only the last key separates the fourth row from the first three.
SELECT score, tier FROM ${case_db}.t_ties ORDER BY score DESC, tier OFFSET 3 ROWS FETCH FIRST ROW WITH TIES;

-- query 5
-- NULL is a peer of NULL.
SELECT score FROM ${case_db}.t_ties ORDER BY score NULLS FIRST FETCH FIRST 1 ROW WITH TIES;

-- query 6
SELECT score FROM ${case_db}.t_ties ORDER BY score DESC OFFSET 10 ROWS FETCH FIRST 1 ROW WITH TIES;

-- query 7
-- The rows are counted before the clause ends in the middle of a group.
SELECT count(*), sum(id) FROM (SELECT id FROM ${case_db}.t_ties ORDER BY score FETCH FIRST 5 ROWS WITH TIES) t;

-- query 8
SELECT count(*) FROM (SELECT id FROM ${case_db}.t_ties ORDER BY score OFFSET 1 ROW FETCH FIRST 1 ROW WITH TIES) t;

-- query 9
-- The sort key is an expression that the query does not return.
SELECT count(*) FROM (SELECT id FROM ${case_db}.t_ties ORDER BY score % 3 FETCH FIRST 1 ROW WITH TIES) t;

-- query 10
-- All rows are peers.
SELECT count(*) FROM (SELECT id FROM ${case_db}.t_ties ORDER BY tier * 0 FETCH FIRST 1 ROW WITH TIES) t;

-- query 11
SELECT count(*) FROM (SELECT id FROM ${case_db}.t_ties ORDER BY score FETCH FIRST 100 ROWS WITH TIES) t;

-- query 12
SELECT count(*) FROM (SELECT id FROM ${case_db}.t_ties ORDER BY score OFFSET 100 ROWS FETCH FIRST 1 ROW WITH TIES) t;

-- query 13
-- Groups are counted after aggregation.
SELECT score, count(*) AS c FROM ${case_db}.t_ties GROUP BY score ORDER BY score FETCH FIRST 2 ROWS WITH TIES;

-- query 14
SELECT count(*) AS c FROM ${case_db}.t_ties GROUP BY score ORDER BY c FETCH FIRST 1 ROW WITH TIES;

-- query 15
-- The clause applies to the whole set operation.
SELECT score FROM ${case_db}.t_ties WHERE id < 6 UNION ALL SELECT score FROM ${case_db}.t_ties WHERE id > 2 ORDER BY 1 DESC FETCH FIRST 1 ROW WITH TIES;

-- query 16
-- An exact inner limit has already dropped the other peers.
SELECT count(*) FROM (SELECT score FROM (SELECT score FROM ${case_db}.t_ties ORDER BY score FETCH FIRST 2 ROWS ONLY) a ORDER BY score FETCH FIRST 1 ROW WITH TIES) t;

-- query 17
-- The outer join repeats rows after the left side was cut.
SELECT a.score, b.v FROM ${case_db}.t_ties a LEFT JOIN (VALUES (3, 10), (3, 20)) b(k, v) ON a.score = b.k AND a.tier = 1 ORDER BY a.score, b.v FETCH FIRST 3 ROWS WITH TIES;

-- query 18
-- Zeros of both signs are peers, and so are NaN values.
SELECT count(*) FROM (SELECT x FROM (VALUES 0e0, -0e0, 1e0) t(x) ORDER BY x FETCH FIRST 1 ROW WITH TIES) t;

-- query 19
SELECT x FROM (VALUES nan(), 1e0, nan()) t(x) ORDER BY x DESC FETCH FIRST 1 ROW WITH TIES;

-- query 20
SELECT 9 IN (SELECT score FROM ${case_db}.t_ties ORDER BY score DESC FETCH FIRST 1 ROW WITH TIES) AS kept, EXISTS (SELECT score FROM ${case_db}.t_ties ORDER BY score FETCH FIRST 1 ROW WITH TIES) AS found;

-- query 21
EXECUTE IMMEDIATE 'SELECT score, tier FROM ${case_db}.t_ties ORDER BY score DESC, tier OFFSET ? ROWS FETCH FIRST ? ROWS WITH TIES' USING 2, 1;

-- query 22
-- @expect_trino_error=MISSING_ORDER_BY,USER_ERROR
SELECT score FROM ${case_db}.t_ties FETCH FIRST 1 ROW WITH TIES;

-- query 23
-- An ordered input does not order this query.
-- @expect_trino_error=MISSING_ORDER_BY,USER_ERROR
SELECT score FROM (SELECT score FROM ${case_db}.t_ties ORDER BY score) t FETCH FIRST 1 ROW WITH TIES;

-- query 24
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT score FROM ${case_db}.t_ties FETCH FIRST 0 ROWS WITH TIES;

-- query 25
-- Each worker keeps its own peers of the third row.
-- @skip_result_check=true
-- @result_contains=LOCAL TOP-N (limit=3, offset=0, with ties)
-- @result_contains=1:TOP-N (limit=3, offset=0, with ties)
EXPLAIN SELECT id FROM ${case_db}.t_ties ORDER BY score FETCH FIRST 3 ROWS WITH TIES;
