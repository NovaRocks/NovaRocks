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

-- Four orders between two cities with 100 couriers each. Only the order inside
-- Hangzhou is eligible, and it meets 100 couriers. Its weight is not zero,
-- while the weight of the order from Hangzhou to Beijing is.
CREATE TABLE ${case_db}.o (id BIGINT, from_city VARCHAR, to_city VARCHAR, weight BIGINT);
CREATE TABLE ${case_db}.k (city VARCHAR, id BIGINT);
CREATE TABLE ${case_db}.c (city VARCHAR, area VARCHAR);
CREATE TABLE ${case_db}.d (id BIGINT);
CREATE TABLE ${case_db}.e (id BIGINT);
INSERT INTO ${case_db}.o VALUES (1, 'HZ', 'HZ', 5), (2, 'HZ', 'BJ', 0), (3, 'BJ', 'HZ', 4), (4, 'BJ', 'BJ', 8);
INSERT INTO ${case_db}.k SELECT CASE i % 2 WHEN 0 THEN 'HZ' ELSE 'BJ' END, i FROM TABLE(sequence(1, 200)) AS t(i);
INSERT INTO ${case_db}.c VALUES ('HZ', 'East'), ('BJ', 'North');
INSERT INTO ${case_db}.d VALUES (1), (2), (3), (4);
INSERT INTO ${case_db}.e VALUES (1), (2), (3), (4);
ANALYZE ${case_db}.o;
ANALYZE ${case_db}.k;
ANALYZE ${case_db}.c;
ANALYZE ${case_db}.d;
ANALYZE ${case_db}.e;

SELECT count(*) FROM ${case_db}.o o
JOIN ${case_db}.k k ON o.from_city = k.city AND o.to_city = k.city
JOIN ${case_db}.c c ON k.city = c.city
WHERE c.area = 'East';
SELECT count(*) FROM ${case_db}.o o
JOIN ${case_db}.k k ON o.from_city = k.city AND o.to_city = k.city
JOIN ${case_db}.c c ON k.city = c.city
JOIN ${case_db}.d d ON o.id = d.id JOIN ${case_db}.e e ON o.id = e.id
WHERE c.area = 'East';
WITH SESSION join_reordering_strategy = 'ELIMINATE_CROSS_JOINS'
SELECT count(*) FROM ${case_db}.o o
JOIN ${case_db}.k k ON o.from_city = k.city AND o.to_city = k.city
JOIN ${case_db}.c c ON k.city = c.city
WHERE c.area = 'East';
WITH SESSION join_reordering_strategy = 'NONE'
SELECT count(*) FROM ${case_db}.o o
JOIN ${case_db}.k k ON o.from_city = k.city AND o.to_city = k.city
JOIN ${case_db}.c c ON k.city = c.city
WHERE c.area = 'East';

-- The zero weight matches no courier.
SELECT count(*) FROM ${case_db}.o o
JOIN ${case_db}.k k ON o.from_city = k.city AND o.to_city = k.city
JOIN ${case_db}.c c ON k.city = c.city
WHERE c.area = 'East' AND 100 / o.weight > 10;
SELECT count(*) FROM ${case_db}.o o
JOIN ${case_db}.k k ON o.from_city = k.city AND o.to_city = k.city
JOIN ${case_db}.c c ON k.city = c.city AND 100 / o.weight > 10
JOIN ${case_db}.d d ON o.id = d.id JOIN ${case_db}.e e ON o.id = e.id
WHERE c.area = 'East';

-- Here it does match, unless a random term that is never true comes first.
CREATE TABLE ${case_db}.z (id BIGINT, from_city VARCHAR, to_city VARCHAR, weight BIGINT);
INSERT INTO ${case_db}.z VALUES (1, 'HZ', 'HZ', 0), (2, 'HZ', 'BJ', 5);
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT count(*) FROM ${case_db}.z o
JOIN ${case_db}.k k ON o.from_city = k.city AND o.to_city = k.city
JOIN ${case_db}.c c ON k.city = c.city
WHERE c.area = 'East' AND 100 / o.weight > 10;
SELECT count(*) FROM ${case_db}.z o
JOIN ${case_db}.k k ON o.from_city = k.city AND o.to_city = k.city
JOIN ${case_db}.c c ON k.city = c.city
WHERE rand() < 0 AND 100 / o.weight > 10;

-- NULL keys match only under a null-safe comparison.
CREATE TABLE ${case_db}.n2 (k BIGINT);
CREATE TABLE ${case_db}.n3 (k BIGINT);
CREATE TABLE ${case_db}.one (v BIGINT);
INSERT INTO ${case_db}.n2 VALUES (NULL), (NULL);
INSERT INTO ${case_db}.n3 VALUES (NULL), (NULL), (NULL);
INSERT INTO ${case_db}.one VALUES (1);
SELECT count(*) FROM ${case_db}.n2 a CROSS JOIN ${case_db}.one t JOIN ${case_db}.n3 b ON a.k = b.k;
SELECT count(*) FROM ${case_db}.n2 a CROSS JOIN ${case_db}.one t
JOIN ${case_db}.n3 b ON a.k IS NOT DISTINCT FROM b.k;

-- The selective dimension comes last in the query. Only enumeration can join
-- it to the fact table before the larger one.
CREATE TABLE ${case_db}.fact (id BIGINT, big_key BIGINT, small_key BIGINT);
CREATE TABLE ${case_db}.big_dim (k BIGINT);
CREATE TABLE ${case_db}.small_dim (k BIGINT, tag BIGINT);
INSERT INTO ${case_db}.fact SELECT i, i % 5000, i % 1000 FROM TABLE(sequence(1, 10000)) AS t(i);
INSERT INTO ${case_db}.big_dim SELECT i FROM TABLE(sequence(0, 4999)) AS t(i);
INSERT INTO ${case_db}.small_dim SELECT i, i FROM TABLE(sequence(0, 999)) AS t(i);
ANALYZE ${case_db}.fact;
ANALYZE ${case_db}.big_dim;
ANALYZE ${case_db}.small_dim;
SET SESSION join_reordering_strategy = 'AUTOMATIC';
-- @explain_contains=4:HASH JOIN (BROADCAST, INNER, eq: [b.k = f.big_key])
-- @explain_contains=7:HASH JOIN (BROADCAST, INNER, eq: [f.small_key = s.k])
SELECT count(*) FROM ${case_db}.fact f JOIN ${case_db}.big_dim b ON f.big_key = b.k
JOIN ${case_db}.small_dim s ON f.small_key = s.k WHERE s.tag = 7;
SET SESSION join_reordering_strategy = 'ELIMINATE_CROSS_JOINS';
-- @explain_contains=4:HASH JOIN (BROADCAST, INNER, eq: [f.small_key = s.k])
-- @explain_contains=5:HASH JOIN (BROADCAST, INNER, eq: [f.big_key = b.k])
SELECT count(*) FROM ${case_db}.fact f JOIN ${case_db}.big_dim b ON f.big_key = b.k
JOIN ${case_db}.small_dim s ON f.small_key = s.k WHERE s.tag = 7;
SET SESSION join_reordering_strategy = 'NONE';
-- @explain_contains=4:HASH JOIN (BROADCAST, INNER, eq: [f.small_key = s.k])
-- @explain_contains=5:HASH JOIN (BROADCAST, INNER, eq: [f.big_key = b.k])
SELECT count(*) FROM ${case_db}.fact f JOIN ${case_db}.big_dim b ON f.big_key = b.k
JOIN ${case_db}.small_dim s ON f.small_key = s.k WHERE s.tag = 7;

-- Key 7 occurs twice on both dimensions. Inner duplicates the facts with
-- ids 7 and 5007. The list tests membership once per row even on two hits.
INSERT INTO ${case_db}.big_dim VALUES (7);
INSERT INTO ${case_db}.small_dim VALUES (7, 7);
ANALYZE ${case_db}.big_dim;
ANALYZE ${case_db}.small_dim;
SET SESSION join_reordering_strategy = 'AUTOMATIC';

SELECT count(*) AS n, sum(f.id) AS total FROM ${case_db}.fact f
JOIN ${case_db}.big_dim b ON f.big_key = b.k
WHERE EXISTS (SELECT 1 FROM ${case_db}.small_dim s WHERE f.small_key = s.k AND s.tag = 7);

WITH SESSION novarocks_disable_optimizer_rules = 'ReorderSemiAntiJoins'
SELECT count(*) AS n, sum(f.id) AS total FROM ${case_db}.fact f
JOIN ${case_db}.big_dim b ON f.big_key = b.k
WHERE EXISTS (SELECT 1 FROM ${case_db}.small_dim s WHERE f.small_key = s.k AND s.tag = 7);

WITH SESSION join_reordering_strategy = 'NONE'
SELECT count(*) AS n, sum(f.id) AS total FROM ${case_db}.fact f
JOIN ${case_db}.big_dim b ON f.big_key = b.k
WHERE EXISTS (SELECT 1 FROM ${case_db}.small_dim s WHERE f.small_key = s.k AND s.tag = 7);

WITH SESSION join_reordering_strategy = 'ELIMINATE_CROSS_JOINS'
SELECT count(*) AS n, sum(f.id) AS total FROM ${case_db}.fact f
JOIN ${case_db}.big_dim b ON f.big_key = b.k
WHERE EXISTS (SELECT 1 FROM ${case_db}.small_dim s WHERE f.small_key = s.k AND s.tag = 7);

-- Here the dimension itself selects only key 7. The list accepts every fact.
SELECT count(*) AS n, sum(f.id) AS total FROM ${case_db}.fact f
JOIN ${case_db}.big_dim b ON f.big_key = b.k AND b.k = 7
WHERE EXISTS (SELECT 1 FROM ${case_db}.small_dim s WHERE f.small_key = s.k);
