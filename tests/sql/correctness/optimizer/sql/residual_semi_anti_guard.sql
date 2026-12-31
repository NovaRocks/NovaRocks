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
-- SEMI/ANTI join conditions stay guarded from the inner/cross-only
-- predicate move-around derivation path.
DROP TABLE IF EXISTS ${case_db}.residual_sa_l;
DROP TABLE IF EXISTS ${case_db}.residual_sa_r;
CREATE TABLE ${case_db}.residual_sa_l (k INT, flag INT, payload INT);
CREATE TABLE ${case_db}.residual_sa_r (k INT, flag INT, payload INT);

-- @skip_result_check=true
-- @result_contains=LEFT SEMI, eq: [l.k = r.k, l.flag = r.flag]
-- @result_contains=other: l.flag = 1
-- @result_not_contains=predicates: l.flag = 1
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT l.k
FROM ${case_db}.residual_sa_l l
WHERE EXISTS (SELECT 1 FROM ${case_db}.residual_sa_r r WHERE l.k = r.k AND l.flag = r.flag AND l.flag = 1);

-- @skip_result_check=true
-- @result_contains=LEFT ANTI, eq: [l.k = r.k, l.flag = r.flag]
-- @result_contains=other: l.flag = 1
-- @result_not_contains=predicates: l.flag = 1
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT l.k
FROM ${case_db}.residual_sa_l l
WHERE NOT EXISTS (SELECT 1 FROM ${case_db}.residual_sa_r r WHERE l.k = r.k AND l.flag = r.flag AND l.flag = 1);

-- A residual that fails is not a miss. With no match for the row the error is
-- reported, whichever input is built. Rows that a guard excludes never fail.
CREATE TABLE ${case_db}.price (k BIGINT, price BIGINT);
CREATE TABLE ${case_db}.quantity (k BIGINT, quantity BIGINT);
INSERT INTO ${case_db}.price VALUES (1, 100), (2, 100), (3, 100);
INSERT INTO ${case_db}.quantity VALUES (1, 0), (1, 2), (2, 0);
INSERT INTO ${case_db}.quantity SELECT 1000 + i, 0 FROM TABLE(sequence(1, 5000)) AS t(i);
SET SESSION join_distribution_type = 'PARTITIONED';

-- @skip_result_check=true
-- @result_contains=kind=LEFT ANTI, build-side=left
EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT'
SELECT p.k FROM ${case_db}.price p
WHERE NOT EXISTS (
  SELECT 1 FROM ${case_db}.quantity q WHERE q.k = p.k AND p.price / q.quantity > 10);

-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT p.k FROM ${case_db}.price p
WHERE p.k = 2 AND EXISTS (
  SELECT 1 FROM ${case_db}.quantity q WHERE q.k = p.k AND p.price / q.quantity > 10);

-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT p.k FROM ${case_db}.price p
WHERE NOT EXISTS (
  SELECT 1 FROM ${case_db}.quantity q WHERE q.k = p.k AND p.price / q.quantity > 10);

SELECT p.k FROM ${case_db}.price p
WHERE EXISTS (
  SELECT 1 FROM ${case_db}.quantity q
  WHERE q.k = p.k AND CASE WHEN q.quantity <> 0 THEN p.price / q.quantity > 10 ELSE false END)
ORDER BY p.k;

SELECT p.k FROM ${case_db}.price p
WHERE NOT EXISTS (
  SELECT 1 FROM ${case_db}.quantity q
  WHERE q.k = p.k AND CASE WHEN q.quantity <> 0 THEN p.price / q.quantity > 10 ELSE false END)
ORDER BY p.k;

SET SESSION novarocks_disable_optimizer_rules = 'ChooseHashJoinBuildSide';

-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT p.k FROM ${case_db}.price p
WHERE NOT EXISTS (
  SELECT 1 FROM ${case_db}.quantity q WHERE q.k = p.k AND p.price / q.quantity > 10);

SELECT p.k FROM ${case_db}.price p
WHERE NOT EXISTS (
  SELECT 1 FROM ${case_db}.quantity q
  WHERE q.k = p.k AND CASE WHEN q.quantity <> 0 THEN p.price / q.quantity > 10 ELSE false END)
ORDER BY p.k;
