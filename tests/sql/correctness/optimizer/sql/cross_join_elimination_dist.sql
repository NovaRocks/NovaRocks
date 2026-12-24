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

CREATE TABLE ${case_db}.a (k BIGINT, x BIGINT);
CREATE TABLE ${case_db}.b (k BIGINT);
CREATE TABLE ${case_db}.c (k BIGINT);
INSERT INTO ${case_db}.a SELECT i, i % 7 FROM TABLE(sequence(0, 299)) AS t(i);
INSERT INTO ${case_db}.b SELECT i FROM TABLE(sequence(0, 299)) AS t(i);
INSERT INTO ${case_db}.c SELECT i FROM TABLE(sequence(0, 299)) AS t(i);

-- A term that may overflow does not keep the join keys out of the joins.
-- @explain_contains=HASH JOIN
-- @explain_not_contains=NEST LOOP JOIN
SELECT count(*) FROM ${case_db}.a a, ${case_db}.b b, ${case_db}.c c
WHERE a.k = b.k AND b.k = c.k AND a.x > 1;
-- @explain_contains=HASH JOIN
-- @explain_not_contains=NEST LOOP JOIN
SELECT count(*) FROM ${case_db}.a a, ${case_db}.b b, ${case_db}.c c
WHERE a.k = b.k AND b.k = c.k AND a.x * 2 > 3;
-- @explain_contains=HASH JOIN
-- @explain_not_contains=NEST LOOP JOIN
SELECT count(*) FROM ${case_db}.a a JOIN ${case_db}.b b ON a.k = b.k JOIN ${case_db}.c c ON b.k = c.k
WHERE a.x * 2 > 3;

-- Only key 100 is in both p and r, so joining them first leaves one row for
-- the product instead of 10,000.
CREATE TABLE ${case_db}.p (k BIGINT);
CREATE TABLE ${case_db}.q (k BIGINT);
CREATE TABLE ${case_db}.r (k BIGINT);
INSERT INTO ${case_db}.p SELECT i FROM TABLE(sequence(1, 100)) AS t(i);
INSERT INTO ${case_db}.q SELECT i FROM TABLE(sequence(1, 100)) AS t(i);
INSERT INTO ${case_db}.r SELECT i FROM TABLE(sequence(100, 199)) AS t(i);
SET SESSION join_reordering_strategy = 'NONE';
SELECT count(*) FROM ${case_db}.p p CROSS JOIN ${case_db}.q q JOIN ${case_db}.r r ON p.k = r.k;
SET SESSION join_reordering_strategy = 'ELIMINATE_CROSS_JOINS';
SELECT count(*) FROM ${case_db}.p p CROSS JOIN ${case_db}.q q JOIN ${case_db}.r r ON p.k = r.k;
-- The limit applies to enumeration only.
SET SESSION join_reordering_strategy = 'AUTOMATIC';
SET SESSION max_reordered_joins = 2;
SELECT count(*) FROM ${case_db}.p p CROSS JOIN ${case_db}.q q JOIN ${case_db}.r r ON p.k = r.k;
RESET SESSION max_reordered_joins;

-- Both columns of o meet the same key. Without the rules that normally push
-- predicates, elimination alone must still require them to be equal.
CREATE TABLE ${case_db}.o (x BIGINT, y BIGINT);
CREATE TABLE ${case_db}.other (v BIGINT);
CREATE TABLE ${case_db}.keys (k BIGINT);
INSERT INTO ${case_db}.o VALUES (1, 2);
INSERT INTO ${case_db}.other VALUES (7);
INSERT INTO ${case_db}.keys VALUES (1), (2);
SET SESSION join_reordering_strategy = 'ELIMINATE_CROSS_JOINS';
SET SESSION novarocks_disable_optimizer_rules = 'PushDownPredicateJoin,JoinPredicateMoveAround';
SELECT count(*) FROM ${case_db}.o o CROSS JOIN ${case_db}.other t
JOIN ${case_db}.keys keys ON o.x = keys.k AND o.y = keys.k;
