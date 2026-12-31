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
-- 1. Validate NOT EXISTS subquery semantics equivalent to anti-join behavior.
-- 2. Prevent regressions where matched rows are incorrectly retained.
-- Test Flow:
-- 1. Create/reset left and right tables.
-- 2. Insert deterministic overlapping keys.
-- 3. Query with NOT EXISTS and assert ordered output.
DROP TABLE IF EXISTS ${case_db}.t_join_not_exists_l;
DROP TABLE IF EXISTS ${case_db}.t_join_not_exists_r;
CREATE TABLE ${case_db}.t_join_not_exists_l (
  id INT,
  v VARCHAR
) WITH (format_version = 3);
CREATE TABLE ${case_db}.t_join_not_exists_r (
  id INT
) WITH (format_version = 3);
INSERT INTO ${case_db}.t_join_not_exists_l VALUES
  ROW(1, 'a'),
  ROW(2, 'b'),
  ROW(3, 'c'),
  ROW(4, 'd');
INSERT INTO ${case_db}.t_join_not_exists_r VALUES
  ROW(2),
  ROW(4);
SELECT l.id, l.v
FROM ${case_db}.t_join_not_exists_l l
WHERE NOT EXISTS (
  SELECT 1
  FROM ${case_db}.t_join_not_exists_r r
  WHERE r.id = l.id
)
ORDER BY l.id;

-- A row stays once for every time it occurs in the preserved input. A NULL
-- key and a condition that is only ever unknown both leave it unmatched.
CREATE TABLE ${case_db}.kept (k BIGINT, v BIGINT);
CREATE TABLE ${case_db}.probe (k BIGINT, w BIGINT);
INSERT INTO ${case_db}.kept VALUES (1, 5), (1, 5), (2, 5), (2, 9), (3, 5), (4, NULL), (NULL, 5);
INSERT INTO ${case_db}.probe VALUES (1, 1), (2, 7), (2, 7), (4, 1), (NULL, 1);
INSERT INTO ${case_db}.probe SELECT 1000 + i, 1 FROM TABLE(sequence(1, 5000)) AS t(i);
SET SESSION join_distribution_type = 'PARTITIONED';

-- @skip_result_check=true
-- @result_contains=kind=LEFT ANTI, build-side=left
EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT'
SELECT t.k, t.v FROM ${case_db}.kept t
WHERE NOT EXISTS (SELECT 1 FROM ${case_db}.probe p WHERE p.k = t.k);

SELECT t.k, t.v FROM ${case_db}.kept t
WHERE NOT EXISTS (SELECT 1 FROM ${case_db}.probe p WHERE p.k = t.k)
ORDER BY t.k, t.v;

SELECT t.k, t.v FROM ${case_db}.kept t
WHERE NOT EXISTS (SELECT 1 FROM ${case_db}.probe p WHERE p.k = t.k AND p.w < t.v)
ORDER BY t.k, t.v;

-- Nothing is left to probe, so every preserved row is unmatched.
SELECT t.k, t.v FROM ${case_db}.kept t
WHERE NOT EXISTS (SELECT 1 FROM ${case_db}.probe p WHERE p.k = t.k AND p.w > 100)
ORDER BY t.k, t.v;

SET SESSION novarocks_disable_optimizer_rules = 'ChooseHashJoinBuildSide';

SELECT t.k, t.v FROM ${case_db}.kept t
WHERE NOT EXISTS (SELECT 1 FROM ${case_db}.probe p WHERE p.k = t.k AND p.w < t.v)
ORDER BY t.k, t.v;
