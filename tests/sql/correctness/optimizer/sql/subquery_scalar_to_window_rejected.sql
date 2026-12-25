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

-- Test Objective: ApplyToWindow is NOT applied to shapes that violate its
-- preconditions. Each sub-case asserts @explain_not_contains=WINDOW [ and
-- verifies the result rows are correct (ScalarApplyToJoin fallback is sound).
--
-- Rejection guards:
--   1. Self-join: outer has two instances of the subquery's table.
--   2. Predicate mismatch: subquery has an extra residual filter absent from outer.
--   3. Distinct aggregate: avg(DISTINCT ...) is not window-eligible.
--   4. The window would read other rows than the subquery: a derived table on
--      either side filters or groups them, or a repeated key of wm_dup repeats
--      them.
--   5. The aggregate reads a column that only the subquery computes.
-- query 1
DROP TABLE IF EXISTS ${case_db}.wm_line;
-- query 2
DROP TABLE IF EXISTS ${case_db}.wm_part;
-- query 3
CREATE TABLE ${case_db}.wm_line (l_partkey INT, l_quantity INT, l_ext INT);
-- query 4
CREATE TABLE ${case_db}.wm_part (p_partkey INT, p_brand VARCHAR(16));
-- query 5
INSERT INTO ${case_db}.wm_line VALUES ROW(1,5,100),ROW(1,50,200),ROW(2,7,300),ROW(2,8,150),ROW(3,9,90);
-- query 6
INSERT INTO ${case_db}.wm_part VALUES ROW(1,'B1'),ROW(2,'B1'),ROW(3,'B2');
-- query 7
ANALYZE ${case_db}.wm_line;
-- query 8
ANALYZE ${case_db}.wm_part;
-- query 9

-- query 10

-- Guard 1: self-join — outer has two instances of wm_line (table-set check fails).
-- @explain_not_contains=WINDOW [
-- @explain_contains=OUTER
SELECT sum(a.l_ext)
FROM ${case_db}.wm_line a, ${case_db}.wm_line b
WHERE a.l_partkey = b.l_partkey
  AND a.l_quantity < (SELECT avg(l_quantity) FROM ${case_db}.wm_line WHERE l_partkey = a.l_partkey);
-- query 11

-- Correctness for self-join rejection.
SELECT sum(a.l_ext)
FROM ${case_db}.wm_line a, ${case_db}.wm_line b
WHERE a.l_partkey = b.l_partkey
  AND a.l_quantity < (SELECT avg(l_quantity) FROM ${case_db}.wm_line WHERE l_partkey = a.l_partkey);
-- query 12

-- Guard 2: predicate mismatch — subquery has extra residual filter (l_quantity > 0)
-- with no matching twin in the outer WHERE block.
-- @explain_not_contains=WINDOW [
-- @explain_contains=OUTER
SELECT sum(l_ext)
FROM ${case_db}.wm_line, ${case_db}.wm_part
WHERE p_partkey = l_partkey
  AND l_quantity < (SELECT avg(l_quantity) FROM ${case_db}.wm_line WHERE l_partkey = p_partkey AND l_quantity > 0);
-- query 13

-- Correctness for predicate mismatch rejection.
SELECT sum(l_ext)
FROM ${case_db}.wm_line, ${case_db}.wm_part
WHERE p_partkey = l_partkey
  AND l_quantity < (SELECT avg(l_quantity) FROM ${case_db}.wm_line WHERE l_partkey = p_partkey AND l_quantity > 0);
-- query 14

-- Guard 3: distinct aggregate — avg(DISTINCT ...) has no window analogue.
-- @explain_not_contains=WINDOW [
-- @explain_contains=OUTER
SELECT sum(l_ext)
FROM ${case_db}.wm_line, ${case_db}.wm_part
WHERE p_partkey = l_partkey
  AND l_quantity < (SELECT avg(DISTINCT l_quantity) FROM ${case_db}.wm_line WHERE l_partkey = p_partkey);
-- query 15

-- Correctness for distinct agg rejection.
SELECT sum(l_ext)
FROM ${case_db}.wm_line, ${case_db}.wm_part
WHERE p_partkey = l_partkey
  AND l_quantity < (SELECT avg(DISTINCT l_quantity) FROM ${case_db}.wm_line WHERE l_partkey = p_partkey);

-- query 16
-- @skip_result_check=true
CREATE TABLE ${case_db}.wm_rep (l_partkey INT, l_quantity INT);
CREATE TABLE ${case_db}.wm_dup (p_partkey INT, p_name VARCHAR(16));

-- query 17
-- @skip_result_check=true
INSERT INTO ${case_db}.wm_rep VALUES ROW(1,1),ROW(1,1),ROW(1,5),ROW(1,10),ROW(2,3);
INSERT INTO ${case_db}.wm_dup VALUES ROW(1,'a'),ROW(1,'b'),ROW(2,'a'),ROW(3,'a');

-- query 18
-- The subquery reads a filtered derived table. The averages are 5, 7.5 and 9.
-- @explain_not_contains=WINDOW [
-- @explain_contains=OUTER
SELECT l_partkey, l_quantity
FROM ${case_db}.wm_line, ${case_db}.wm_part
WHERE p_partkey = l_partkey
  AND l_quantity < (SELECT avg(i_quantity) FROM (SELECT l_partkey AS i_partkey, l_quantity AS i_quantity FROM ${case_db}.wm_line WHERE l_quantity < 50) i WHERE i_partkey = p_partkey)
ORDER BY l_partkey, l_quantity;

-- query 19
SELECT l_partkey, l_quantity
FROM ${case_db}.wm_line, ${case_db}.wm_part
WHERE p_partkey = l_partkey
  AND l_quantity < (SELECT avg(i_quantity) FROM (SELECT l_partkey AS i_partkey, l_quantity AS i_quantity FROM ${case_db}.wm_line WHERE l_quantity < 50) i WHERE i_partkey = p_partkey)
ORDER BY l_partkey, l_quantity;

-- query 20
-- The outer side reads a filtered derived table. The averages stay 27.5, 7.5 and 9.
-- @explain_not_contains=WINDOW [
-- @explain_contains=OUTER
SELECT l_partkey, l_quantity
FROM (SELECT * FROM ${case_db}.wm_line WHERE l_quantity < 50) o, ${case_db}.wm_part
WHERE p_partkey = l_partkey
  AND l_quantity < (SELECT avg(i_quantity) FROM (SELECT l_partkey AS i_partkey, l_quantity AS i_quantity FROM ${case_db}.wm_line) i WHERE i_partkey = p_partkey)
ORDER BY l_partkey, l_quantity;

-- query 21
SELECT l_partkey, l_quantity
FROM (SELECT * FROM ${case_db}.wm_line WHERE l_quantity < 50) o, ${case_db}.wm_part
WHERE p_partkey = l_partkey
  AND l_quantity < (SELECT avg(i_quantity) FROM (SELECT l_partkey AS i_partkey, l_quantity AS i_quantity FROM ${case_db}.wm_line) i WHERE i_partkey = p_partkey)
ORDER BY l_partkey, l_quantity;

-- query 22
-- The subquery removes duplicates first. The averages are 16 / 3 and 3.
-- @explain_not_contains=WINDOW [
-- @explain_contains=OUTER
SELECT l_partkey, l_quantity
FROM ${case_db}.wm_rep, ${case_db}.wm_part
WHERE p_partkey = l_partkey
  AND l_quantity < (SELECT avg(i_quantity) FROM (SELECT DISTINCT l_partkey AS i_partkey, l_quantity AS i_quantity FROM ${case_db}.wm_rep) i WHERE i_partkey = p_partkey)
ORDER BY l_partkey, l_quantity;

-- query 23
SELECT l_partkey, l_quantity
FROM ${case_db}.wm_rep, ${case_db}.wm_part
WHERE p_partkey = l_partkey
  AND l_quantity < (SELECT avg(i_quantity) FROM (SELECT DISTINCT l_partkey AS i_partkey, l_quantity AS i_quantity FROM ${case_db}.wm_rep) i WHERE i_partkey = p_partkey)
ORDER BY l_partkey, l_quantity;

-- query 24
-- The subquery computes the aggregated column. The averages are 55, 15 and 18.
-- @explain_not_contains=WINDOW [
-- @explain_contains=OUTER
SELECT l_partkey, l_quantity
FROM ${case_db}.wm_line, ${case_db}.wm_part
WHERE p_partkey = l_partkey
  AND l_quantity < (SELECT avg(i_quantity) FROM (SELECT l_partkey AS i_partkey, l_quantity * 2 AS i_quantity FROM ${case_db}.wm_line) i WHERE i_partkey = p_partkey)
ORDER BY l_partkey, l_quantity;

-- query 25
SELECT l_partkey, l_quantity
FROM ${case_db}.wm_line, ${case_db}.wm_part
WHERE p_partkey = l_partkey
  AND l_quantity < (SELECT avg(i_quantity) FROM (SELECT l_partkey AS i_partkey, l_quantity * 2 AS i_quantity FROM ${case_db}.wm_line) i WHERE i_partkey = p_partkey)
ORDER BY l_partkey, l_quantity;

-- query 26
-- wm_dup has key 1 twice. The sums stay 55, 15 and 9.
-- @explain_not_contains=WINDOW [
-- @explain_contains=OUTER
SELECT l_partkey, l_quantity
FROM ${case_db}.wm_line, ${case_db}.wm_dup
WHERE p_partkey = l_partkey
  AND 2 * l_quantity < (SELECT sum(i_quantity) FROM (SELECT l_partkey AS i_partkey, l_quantity AS i_quantity FROM ${case_db}.wm_line) i WHERE i_partkey = p_partkey)
ORDER BY l_partkey, l_quantity;

-- query 27
SELECT l_partkey, l_quantity
FROM ${case_db}.wm_line, ${case_db}.wm_dup
WHERE p_partkey = l_partkey
  AND 2 * l_quantity < (SELECT sum(i_quantity) FROM (SELECT l_partkey AS i_partkey, l_quantity AS i_quantity FROM ${case_db}.wm_line) i WHERE i_partkey = p_partkey)
ORDER BY l_partkey, l_quantity;

-- query 28
-- The same with a count. The counts stay 2, 2 and 1.
-- @explain_not_contains=WINDOW [
-- @explain_contains=OUTER
SELECT l_partkey, l_quantity
FROM ${case_db}.wm_line, ${case_db}.wm_dup
WHERE p_partkey = l_partkey
  AND l_quantity < (SELECT 3 * count(*) FROM (SELECT l_partkey AS i_partkey, l_quantity AS i_quantity FROM ${case_db}.wm_line) i WHERE i_partkey = p_partkey)
ORDER BY l_partkey, l_quantity;

-- query 29
SELECT l_partkey, l_quantity
FROM ${case_db}.wm_line, ${case_db}.wm_dup
WHERE p_partkey = l_partkey
  AND l_quantity < (SELECT 3 * count(*) FROM (SELECT l_partkey AS i_partkey, l_quantity AS i_quantity FROM ${case_db}.wm_line) i WHERE i_partkey = p_partkey)
ORDER BY l_partkey, l_quantity;
