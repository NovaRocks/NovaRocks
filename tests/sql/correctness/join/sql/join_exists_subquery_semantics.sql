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
-- 1. Validate EXISTS subquery semantics equivalent to semi-join behavior.
-- 2. Prevent regressions in correlated subquery key matching.
-- Test Flow:
-- 1. Create/reset left and right tables.
-- 2. Insert deterministic overlapping keys.
-- 3. Query with EXISTS and assert ordered output.
DROP TABLE IF EXISTS ${case_db}.t_join_exists_l;
DROP TABLE IF EXISTS ${case_db}.t_join_exists_r;
CREATE TABLE ${case_db}.t_join_exists_l (
  id INT,
  v VARCHAR
) WITH (format_version = 3);
CREATE TABLE ${case_db}.t_join_exists_r (
  id INT
) WITH (format_version = 3);
INSERT INTO ${case_db}.t_join_exists_l VALUES
  ROW(1, 'a'),
  ROW(2, 'b'),
  ROW(3, 'c'),
  ROW(4, 'd');
INSERT INTO ${case_db}.t_join_exists_r VALUES
  ROW(2),
  ROW(4);
SELECT l.id, l.v
FROM ${case_db}.t_join_exists_l l
WHERE EXISTS (
  SELECT 1
  FROM ${case_db}.t_join_exists_r r
  WHERE r.id = l.id
)
ORDER BY l.id;

-- Two identical candidates per order. The other lines of the order decide
-- whether another supplier took part and whether another one was late. A
-- NULL order never matches, and filler orders make the lines the larger input.
CREATE TABLE ${case_db}.candidate (ok BIGINT, supp BIGINT, name VARCHAR);
CREATE TABLE ${case_db}.line (ok BIGINT, supp BIGINT, late BIGINT);
INSERT INTO ${case_db}.candidate VALUES
  (41, 1, 'A'), (41, 1, 'A'), (42, 1, 'A'), (42, 1, 'A'), (43, 1, 'A'), (43, 1, 'A'),
  (44, 1, 'A'), (44, 1, 'A'), (45, 1, 'A'), (45, 1, 'A'), (NULL, 1, 'A');
INSERT INTO ${case_db}.line VALUES
  (41, 1, 1), (41, 1, 0),
  (42, 2, 0), (42, 2, 0), (42, 2, 0),
  (43, 2, 0), (43, 2, 1),
  (44, NULL, 1),
  (45, 2, NULL),
  (NULL, 2, 1);
INSERT INTO ${case_db}.line SELECT 1000 + i, 2, 1 FROM TABLE(sequence(1, 5000)) AS t(i);
SET SESSION join_distribution_type = 'PARTITIONED';

-- @skip_result_check=true
-- @result_contains=kind=LEFT SEMI, build-side=left
EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT'
SELECT c.ok, c.name FROM ${case_db}.candidate c
WHERE EXISTS (SELECT 1 FROM ${case_db}.line l WHERE l.ok = c.ok AND l.supp <> c.supp);

SELECT c.ok, c.name FROM ${case_db}.candidate c
WHERE EXISTS (SELECT 1 FROM ${case_db}.line l WHERE l.ok = c.ok AND l.supp <> c.supp)
ORDER BY c.ok;

SELECT c.ok, c.name FROM ${case_db}.candidate c
WHERE EXISTS (SELECT 1 FROM ${case_db}.line l WHERE l.ok = c.ok AND l.supp <> c.supp)
  AND NOT EXISTS (
    SELECT 1 FROM ${case_db}.line l WHERE l.ok = c.ok AND l.supp <> c.supp AND l.late > 0)
ORDER BY c.ok;

SET SESSION novarocks_disable_optimizer_rules = 'ChooseHashJoinBuildSide';

-- @skip_result_check=true
-- @result_contains=kind=LEFT SEMI, build-side=right
EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT'
SELECT c.ok, c.name FROM ${case_db}.candidate c
WHERE EXISTS (SELECT 1 FROM ${case_db}.line l WHERE l.ok = c.ok AND l.supp <> c.supp);

SELECT c.ok, c.name FROM ${case_db}.candidate c
WHERE EXISTS (SELECT 1 FROM ${case_db}.line l WHERE l.ok = c.ok AND l.supp <> c.supp)
  AND NOT EXISTS (
    SELECT 1 FROM ${case_db}.line l WHERE l.ok = c.ok AND l.supp <> c.supp AND l.late > 0)
ORDER BY c.ok;

SET SESSION novarocks_disable_optimizer_rules = '';
INSERT INTO ${case_db}.candidate VALUES (10, 1, 'B');
INSERT INTO ${case_db}.line VALUES (10, 1, 1), (11, 2, 1);
ANALYZE ${case_db}.candidate;
ANALYZE ${case_db}.line;

-- Different rows meet the two comparisons. Neither is a witness.
SELECT count(*) AS n FROM ${case_db}.candidate c
JOIN ${case_db}.line a ON c.ok = a.ok AND c.supp = a.supp
WHERE c.ok = 10 AND EXISTS (
  SELECT 1 FROM ${case_db}.line b WHERE b.ok = a.ok AND b.supp <> c.supp);
SELECT c.ok FROM ${case_db}.candidate c
JOIN ${case_db}.line a ON c.ok = a.ok AND c.supp = a.supp
WHERE c.ok = 10 AND NOT EXISTS (
  SELECT 1 FROM ${case_db}.line b WHERE b.ok = a.ok AND b.supp <> c.supp);

-- Two witnesses still yield just one copy. The two aliases supply distinct
-- parts of the condition even though both scan the same physical table.
INSERT INTO ${case_db}.line VALUES (10, 2, 0), (10, 2, 1);
ANALYZE ${case_db}.line;
SELECT c.ok, a.supp, c.ok FROM ${case_db}.candidate c
JOIN ${case_db}.line a ON c.ok = a.ok AND c.supp = a.supp
WHERE c.ok = 10 AND EXISTS (
  SELECT 1 FROM ${case_db}.line b WHERE b.ok = a.ok AND b.supp <> c.supp);
SELECT count(*) AS n FROM ${case_db}.candidate c
JOIN ${case_db}.line a ON c.ok = a.ok AND c.supp = a.supp
WHERE c.ok = 10 AND NOT EXISTS (
  SELECT 1 FROM ${case_db}.line b WHERE b.ok = a.ok AND b.supp <> c.supp);

-- A false or null left predicate never witnesses a match for an anti join.
SELECT c.ok, a.late FROM ${case_db}.candidate c
JOIN ${case_db}.line a ON c.ok = a.ok
WHERE c.ok IN (10,45) AND NOT EXISTS (
  SELECT 1 FROM ${case_db}.line b WHERE b.ok = c.ok AND b.supp <> c.supp AND a.late > 0)
ORDER BY c.ok;
