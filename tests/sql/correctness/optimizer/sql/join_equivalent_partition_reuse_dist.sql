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

-- Fix the tree so only the one-row dimension can be broadcast.
SET SESSION join_reordering_strategy = 'NONE';
SET SESSION novarocks_disable_optimizer_rules = 'JoinCommutativity';
SET SESSION join_max_broadcast_table_size = '1kB';
CREATE TABLE ${case_db}.a (k BIGINT, d_id BIGINT);
CREATE TABLE ${case_db}.b (k BIGINT, v BIGINT);
CREATE TABLE ${case_db}.c (k BIGINT, v BIGINT);
CREATE TABLE ${case_db}.d (id BIGINT, name VARCHAR);
CREATE TABLE ${case_db}.e (k BIGINT, d_id BIGINT);

INSERT INTO ${case_db}.a VALUES (1, 7), (2, 7), (NULL, 7);
INSERT INTO ${case_db}.b VALUES (1, 10), (1, 10), (2, 20), (NULL, 30);
INSERT INTO ${case_db}.c VALUES (1, 100), (2, 200), (NULL, 300), (7, 700);
INSERT INTO ${case_db}.d VALUES (7, 'd');
INSERT INTO ${case_db}.e VALUES (1, 7), (1, 8), (2, 7), (NULL, 7);

-- Disjoint ranges keep the output small. Separate writes provide scan work on all workers.
INSERT INTO ${case_db}.a SELECT i, 7 FROM TABLE(sequence(1000001, 1001000)) AS t(i);
INSERT INTO ${case_db}.a SELECT i, 7 FROM TABLE(sequence(1001001, 1002000)) AS t(i);
INSERT INTO ${case_db}.a SELECT i, 7 FROM TABLE(sequence(1002001, 1003000)) AS t(i);
INSERT INTO ${case_db}.b SELECT i, i FROM TABLE(sequence(2000001, 2001000)) AS t(i);
INSERT INTO ${case_db}.b SELECT i, i FROM TABLE(sequence(2001001, 2002000)) AS t(i);
INSERT INTO ${case_db}.b SELECT i, i FROM TABLE(sequence(2002001, 2003000)) AS t(i);
INSERT INTO ${case_db}.c SELECT i, i FROM TABLE(sequence(3000001, 3001000)) AS t(i);
INSERT INTO ${case_db}.c SELECT i, i FROM TABLE(sequence(3001001, 3002000)) AS t(i);
INSERT INTO ${case_db}.c SELECT i, i FROM TABLE(sequence(3002001, 3003000)) AS t(i);
INSERT INTO ${case_db}.e SELECT i, 7 FROM TABLE(sequence(4000001, 4001000)) AS t(i);
INSERT INTO ${case_db}.e SELECT i, 7 FROM TABLE(sequence(4001001, 4002000)) AS t(i);
INSERT INTO ${case_db}.e SELECT i, 7 FROM TABLE(sequence(4002001, 4003000)) AS t(i);

ANALYZE ${case_db}.a;
ANALYZE ${case_db}.b;
ANALYZE ${case_db}.c;
ANALYZE ${case_db}.d;
ANALYZE ${case_db}.e;

-- The first join delivers a.k and the broadcast preserves it.
-- @non_trino=The verbose plan includes NovaRocks fragment placement and driver domains.
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT a.k, b.v, d.name, c.v
FROM ${case_db}.a a JOIN ${case_db}.b b ON a.k = b.k
JOIN ${case_db}.d d ON a.d_id = d.id
JOIN ${case_db}.c c ON a.k = c.k
ORDER BY a.k, b.v;

-- @explain_contains=HASH JOIN (BROADCAST, INNER, eq: [a.d_id = d.id])
-- @explain_contains=HASH JOIN (PARTITIONED, INNER, eq: [a.k = b.k])
-- @explain_contains=HASH JOIN (PARTITIONED, INNER, eq: [a.k = c.k])
SELECT a.k, b.v, d.name, c.v
FROM ${case_db}.a a JOIN ${case_db}.b b ON a.k = b.k
JOIN ${case_db}.d d ON a.d_id = d.id
JOIN ${case_db}.c c ON a.k = c.k
ORDER BY a.k, b.v;

-- The final comparison must bind a.k even though the query names b.k.
-- @non_trino=The verbose plan includes NovaRocks fragment placement and driver domains.
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT a.k, b.v, d.name, c.v
FROM ${case_db}.a a JOIN ${case_db}.b b ON a.k = b.k
JOIN ${case_db}.d d ON a.d_id = d.id
JOIN ${case_db}.c c ON b.k = c.k
ORDER BY a.k, b.v;

-- @explain_contains=HASH JOIN (BROADCAST, INNER, eq: [a.d_id = d.id])
-- @explain_contains=HASH JOIN (PARTITIONED, INNER, eq: [a.k = b.k])
-- @explain_contains=HASH JOIN (PARTITIONED, INNER, eq: [a.k = c.k])
SELECT a.k, b.v, d.name, c.v
FROM ${case_db}.a a JOIN ${case_db}.b b ON a.k = b.k
JOIN ${case_db}.d d ON a.d_id = d.id
JOIN ${case_db}.c c ON b.k = c.k
ORDER BY a.k, b.v;

-- The non-equivalent key needs an exchange on a.d_id between A join B and the join to D.
-- The partitioned join to D then passes that layout to the join to C.
-- @explain_contains=PARTITION: HASH_PARTITIONED (a.d_id)
-- @explain_contains=HASH JOIN (PARTITIONED, INNER, eq: [a.d_id = c.k])
SELECT a.k, b.v, d.name, c.v
FROM ${case_db}.a a JOIN ${case_db}.b b ON a.k = b.k
JOIN ${case_db}.d d ON a.d_id = d.id
JOIN ${case_db}.c c ON a.d_id = c.k
ORDER BY a.k, b.v;

-- The window can use the existing single key. The next join needs both keys.
-- Seven fragments suffice for four scans, the window, the final join and the gather.
-- @explain_not_contains=PLAN FRAGMENT 7
-- @explain_contains=HASH JOIN (PARTITIONED, INNER, eq: [a.k = e.k, a.d_id = e.d_id])
-- @explain_contains=HASH JOIN (PARTITIONED, INNER, eq: [a.k = b.k])
-- @explain_contains=HASH JOIN (BROADCAST, INNER, eq: [a.d_id = d.id])
-- @explain_contains=PARTITION: HASH_PARTITIONED (a.k, a.d_id)
-- @explain_contains=WINDOW [row_number()]
SELECT w.k, w.d_id, w.rn
FROM (
    SELECT a.k, a.d_id, row_number() OVER (PARTITION BY a.k, a.d_id ORDER BY b.v) AS rn
    FROM ${case_db}.a a JOIN ${case_db}.b b ON a.k = b.k
    JOIN ${case_db}.d d ON a.d_id = d.id
) w
JOIN ${case_db}.e e ON w.k = e.k AND w.d_id = e.d_id
ORDER BY w.k, w.rn;

-- Use only the intended keys and NULLs for the outer and semi joins.
-- With no exchange between joins there are five fragments (three scans, joins, gather).
SET SESSION join_distribution_type = 'PARTITIONED';
CREATE TABLE ${case_db}.small_a (k BIGINT, d_id BIGINT);
CREATE TABLE ${case_db}.small_b (k BIGINT, v BIGINT);
CREATE TABLE ${case_db}.small_c (k BIGINT, v BIGINT);
INSERT INTO ${case_db}.small_a VALUES (1, 7), (2, 7), (NULL, 7);
INSERT INTO ${case_db}.small_b VALUES (1, 10), (1, 10), (2, 20), (NULL, 30);
INSERT INTO ${case_db}.small_c VALUES (1, 100), (3, 300), (NULL, 300);

SELECT a.k, b.k, c.k, c.v
FROM ${case_db}.small_a a JOIN ${case_db}.small_b b ON a.k = b.k
INNER JOIN ${case_db}.small_c c ON b.k = c.k
ORDER BY a.k NULLS LAST, c.k NULLS LAST;

-- @explain_not_contains=PLAN FRAGMENT 5
-- @explain_contains=PARTITION: HASH_PARTITIONED (a.k)
-- @explain_contains=HASH JOIN (PARTITIONED, LEFT OUTER, eq: [a.k = c.k])
SELECT a.k, b.k, c.k, c.v
FROM ${case_db}.small_a a JOIN ${case_db}.small_b b ON a.k = b.k
LEFT JOIN ${case_db}.small_c c ON b.k = c.k
ORDER BY a.k NULLS LAST, c.k NULLS LAST;

SELECT a.k, b.k, c.k, c.v
FROM ${case_db}.small_a a JOIN ${case_db}.small_b b ON a.k = b.k
RIGHT JOIN ${case_db}.small_c c ON b.k = c.k
ORDER BY a.k NULLS LAST, c.k NULLS LAST;

-- @explain_not_contains=PLAN FRAGMENT 5
-- @explain_contains=PARTITION: HASH_PARTITIONED (a.k)
-- @explain_contains=HASH JOIN (PARTITIONED, FULL OUTER, eq: [a.k = c.k])
SELECT a.k, b.k, c.k, c.v
FROM ${case_db}.small_a a JOIN ${case_db}.small_b b ON a.k = b.k
FULL JOIN ${case_db}.small_c c ON b.k = c.k
ORDER BY a.k NULLS LAST, c.k NULLS LAST;

-- @explain_not_contains=PLAN FRAGMENT 5
-- @explain_contains=PARTITION: HASH_PARTITIONED (a.k)
-- @explain_contains=HASH JOIN (PARTITIONED, LEFT SEMI, eq: [a.k = c.k])
SELECT a.k, b.k
FROM ${case_db}.small_a a JOIN ${case_db}.small_b b ON a.k = b.k
WHERE EXISTS (SELECT 1 FROM ${case_db}.small_c c WHERE b.k = c.k)
ORDER BY a.k;

SELECT a.k, b.k
FROM ${case_db}.small_a a JOIN ${case_db}.small_b b ON a.k = b.k
WHERE NOT EXISTS (SELECT 1 FROM ${case_db}.small_c c WHERE b.k = c.k)
ORDER BY a.k;

-- Grouping and set operations apply their own distribution rules.
SELECT a.k, count(*) AS n
FROM ${case_db}.small_a a JOIN ${case_db}.small_b b ON a.k = b.k
GROUP BY a.k ORDER BY a.k;

SELECT b.k, count(*) AS n
FROM ${case_db}.small_a a JOIN ${case_db}.small_b b ON a.k = b.k
GROUP BY b.k ORDER BY b.k;

SELECT a.k FROM ${case_db}.small_a a JOIN ${case_db}.small_b b ON a.k = b.k
INTERSECT
SELECT c.k FROM ${case_db}.small_c c JOIN ${case_db}.small_b b ON c.k = b.k
ORDER BY 1;

SELECT a.k FROM ${case_db}.small_a a JOIN ${case_db}.small_b b ON a.k = b.k
EXCEPT
SELECT c.k FROM ${case_db}.small_c c JOIN ${case_db}.small_b b ON c.k = b.k
ORDER BY 1;

SELECT a.k FROM ${case_db}.small_a a JOIN ${case_db}.small_b b ON a.k = b.k
UNION
SELECT c.k FROM ${case_db}.small_c c JOIN ${case_db}.small_b b ON c.k = b.k
ORDER BY 1;

CREATE TABLE ${case_db}.empty_c (k BIGINT, v BIGINT);

SELECT a.k, b.k, c.k, c.v
FROM ${case_db}.small_a a JOIN ${case_db}.small_b b ON a.k = b.k
INNER JOIN ${case_db}.empty_c c ON b.k = c.k
ORDER BY a.k;

SELECT a.k, b.k, c.k, c.v
FROM ${case_db}.small_a a JOIN ${case_db}.small_b b ON a.k = b.k
LEFT JOIN ${case_db}.empty_c c ON b.k = c.k
ORDER BY a.k;
