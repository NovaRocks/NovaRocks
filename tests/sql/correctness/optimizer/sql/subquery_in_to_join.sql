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

-- Test Objective:
-- IN / NOT IN subqueries are eliminated into semi/null-aware anti joins.
-- The nullable NOT IN case includes a NULL inner value so NAAJ semantics matter.
-- query 1
DROP TABLE IF EXISTS ${case_db}.sq_t1;
-- query 2
DROP TABLE IF EXISTS ${case_db}.sq_t2;
-- query 3
CREATE TABLE ${case_db}.sq_t1 (k INT, v INT);
-- query 4
CREATE TABLE ${case_db}.sq_t2 (k INT, v INT);
-- query 5
INSERT INTO ${case_db}.sq_t1 VALUES ROW(1, 10), ROW(2, 20), ROW(3, 30), ROW(4, 40);
-- query 6
INSERT INTO ${case_db}.sq_t2 VALUES ROW(1, 100), ROW(3, 300), ROW(5, NULL);
-- query 7
ANALYZE ${case_db}.sq_t1;
-- query 8
ANALYZE ${case_db}.sq_t2;
-- query 9

-- query 10

-- IN rewrites to a LEFT SEMI join.
-- @explain_contains=HASH JOIN (BROADCAST, LEFT SEMI
SELECT k, v
FROM ${case_db}.sq_t1 t1
WHERE t1.k IN (
    SELECT t2.k
    FROM ${case_db}.sq_t2 t2
)
ORDER BY k;
-- query 11

-- Nullable NOT IN rewrites to a NULL AWARE LEFT ANTI join.
-- @explain_contains=HASH JOIN (BROADCAST, NULL AWARE LEFT ANTI
SELECT k, v
FROM ${case_db}.sq_t1 t1
WHERE t1.v NOT IN (
    SELECT t2.v
    FROM ${case_db}.sq_t2 t2
)
ORDER BY k;
-- query 12
SET SESSION novarocks_disable_optimizer_rules = 'JoinToHashJoin';

-- query 13
-- @explain_contains=NEST LOOP JOIN
SELECT k, v
FROM ${case_db}.sq_t1 t1
WHERE t1.k IN (
    SELECT t2.k
    FROM ${case_db}.sq_t2 t2
)
ORDER BY k;
-- query 14

SET SESSION novarocks_disable_optimizer_rules = '';

-- query 15
-- @skip_trino=NovaRocks rule selection.
SET SESSION novarocks_disable_optimizer_rules = 'PruneAggregateColumns,PushDownPredicateProject';

-- query 16
SELECT id FROM (VALUES (1,nan()),(2,NULL),(3,0e0),(4,-0e0)) t(id,x) WHERE x IN (VALUES nan(),NULL,-0e0) ORDER BY id;

-- query 17
SET SESSION rewrite_filtering_semi_join_to_inner_join = false;

-- query 18
SELECT id FROM (VALUES (1,nan()),(2,NULL),(3,0e0),(4,-0e0)) t(id,x) WHERE x IN (VALUES nan(),NULL,-0e0) ORDER BY id;

-- query 19
WITH SESSION rewrite_filtering_semi_join_to_inner_join=true WITH t(k,r) AS (VALUES (100, CAST(NULL AS INTEGER)), (200, 2))
SELECT n FROM (SELECT count(*) FILTER (WHERE ROW(k,r) IN (SELECT k,r FROM t)) AS n,count(*) AS total FROM t) q;

-- query 20
WITH t(k,r) AS (VALUES (100, CAST(NULL AS INTEGER)), (200, 2))
SELECT n FROM (SELECT count(*) FILTER (WHERE ROW(k,r) IN (SELECT k,r FROM t)) AS n,count(*) AS total FROM t) q;

-- query 21
-- @expect_update_count=NULL
RESET SESSION rewrite_filtering_semi_join_to_inner_join;

-- query 22
SELECT id FROM (VALUES (1,nan()),(2,NULL),(3,0e0),(4,-0e0)) t(id,x) WHERE x IN (VALUES nan(),NULL,-0e0) ORDER BY id;

-- query 23
-- @skip_trino=NovaRocks rule selection.
-- @expect_update_count=NULL
RESET SESSION novarocks_disable_optimizer_rules;
