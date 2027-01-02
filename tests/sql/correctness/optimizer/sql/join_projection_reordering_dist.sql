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
-- Joins below a projection take part in reordering, and the columns it computes
-- move to the input they read. Four orders between two cities with 100 couriers
-- each. The order from Hangzhou to Beijing has weight zero and no courier.
CREATE TABLE ${case_db}.o (id BIGINT, from_city VARCHAR, to_city VARCHAR, weight BIGINT, txt VARCHAR);
CREATE TABLE ${case_db}.k (city VARCHAR, id BIGINT);
CREATE TABLE ${case_db}.c (city VARCHAR, area VARCHAR);
CREATE TABLE ${case_db}.z (id BIGINT, from_city VARCHAR, to_city VARCHAR, weight BIGINT);
CREATE TABLE ${case_db}.far (id BIGINT, from_city VARCHAR, to_city VARCHAR, weight BIGINT);
CREATE TABLE ${case_db}.east (city VARCHAR, area VARCHAR);
INSERT INTO ${case_db}.o VALUES (1, 'HZ', 'HZ', 5, 'bad'), (2, 'HZ', 'BJ', 0, '2'), (3, 'BJ', 'HZ', 4, '3'), (4, 'BJ', 'BJ', 8, '4');
INSERT INTO ${case_db}.k SELECT CASE i % 2 WHEN 0 THEN 'HZ' ELSE 'BJ' END, i FROM TABLE(sequence(1, 200)) AS t(i);
INSERT INTO ${case_db}.c VALUES ('HZ', 'East'), ('BJ', 'North');
INSERT INTO ${case_db}.z VALUES (1, 'HZ', 'HZ', 0), (2, 'HZ', 'BJ', 5);
INSERT INTO ${case_db}.far VALUES (1, 'HZ', 'HZ', 5), (5, 'SH', 'SH', 0);
INSERT INTO ${case_db}.east VALUES ('HZ', 'East'), ('SH', 'East');
ANALYZE ${case_db}.o;
ANALYZE ${case_db}.k;
ANALYZE ${case_db}.c;
ANALYZE ${case_db}.z;
ANALYZE ${case_db}.far;
ANALYZE ${case_db}.east;

-- The division only meets the order inside Hangzhou.
WITH SESSION join_reordering_strategy = 'AUTOMATIC'
SELECT count(*), sum(v.r)
FROM (SELECT o.from_city, k.id, 100 / o.weight AS r
      FROM ${case_db}.o o JOIN ${case_db}.k k ON o.from_city = k.city AND o.to_city = k.city) v
JOIN ${case_db}.c c ON v.from_city = c.city
WHERE c.area = 'East';
WITH SESSION join_reordering_strategy = 'ELIMINATE_CROSS_JOINS'
SELECT count(*), sum(v.r)
FROM (SELECT o.from_city, k.id, 100 / o.weight AS r
      FROM ${case_db}.o o JOIN ${case_db}.k k ON o.from_city = k.city AND o.to_city = k.city) v
JOIN ${case_db}.c c ON v.from_city = c.city
WHERE c.area = 'East';
WITH SESSION join_reordering_strategy = 'NONE'
SELECT count(*), sum(v.r)
FROM (SELECT o.from_city, k.id, 100 / o.weight AS r
      FROM ${case_db}.o o JOIN ${case_db}.k k ON o.from_city = k.city AND o.to_city = k.city) v
JOIN ${case_db}.c c ON v.from_city = c.city
WHERE c.area = 'East';

-- Two projections with a guard between them. The guard runs before the division.
WITH SESSION join_reordering_strategy = 'AUTOMATIC'
SELECT count(*), sum(w.r)
FROM (SELECT v.city, 100 / v.weight AS r
      FROM (SELECT o.from_city AS city, COALESCE(o.weight, 0) AS weight
            FROM ${case_db}.o o JOIN ${case_db}.k k ON o.from_city = k.city) v
      WHERE v.weight <> 0) w
JOIN ${case_db}.c c ON w.city = c.city;
WITH SESSION join_reordering_strategy = 'ELIMINATE_CROSS_JOINS'
SELECT count(*), sum(w.r)
FROM (SELECT v.city, 100 / v.weight AS r
      FROM (SELECT o.from_city AS city, COALESCE(o.weight, 0) AS weight
            FROM ${case_db}.o o JOIN ${case_db}.k k ON o.from_city = k.city) v
      WHERE v.weight <> 0) w
JOIN ${case_db}.c c ON w.city = c.city;
WITH SESSION join_reordering_strategy = 'NONE'
SELECT count(*), sum(w.r)
FROM (SELECT v.city, 100 / v.weight AS r
      FROM (SELECT o.from_city AS city, COALESCE(o.weight, 0) AS weight
            FROM ${case_db}.o o JOIN ${case_db}.k k ON o.from_city = k.city) v
      WHERE v.weight <> 0) w
JOIN ${case_db}.c c ON w.city = c.city;

-- A product inside a derived table.
-- @explain_contains=HASH JOIN
-- @explain_not_contains=NEST LOOP JOIN
WITH SESSION join_reordering_strategy = 'AUTOMATIC'
SELECT count(*)
FROM (SELECT o.from_city AS a, c.city AS b FROM ${case_db}.o o CROSS JOIN ${case_db}.c c) v
JOIN ${case_db}.k k ON v.a = k.city AND v.b = k.city;
-- @explain_contains=HASH JOIN
-- @explain_not_contains=NEST LOOP JOIN
WITH SESSION join_reordering_strategy = 'ELIMINATE_CROSS_JOINS'
SELECT count(*)
FROM (SELECT o.from_city AS a, c.city AS b FROM ${case_db}.o o CROSS JOIN ${case_db}.c c) v
JOIN ${case_db}.k k ON v.a = k.city AND v.b = k.city;
WITH SESSION join_reordering_strategy = 'NONE'
SELECT count(*)
FROM (SELECT o.from_city AS a, c.city AS b FROM ${case_db}.o o CROSS JOIN ${case_db}.c c) v
JOIN ${case_db}.k k ON v.a = k.city AND v.b = k.city;

-- The order inside Shanghai has weight zero and no courier. Reordering may
-- divide before it is dropped, so only the written order has a fixed answer.
WITH SESSION join_reordering_strategy = 'NONE'
SELECT count(*), sum(v.r)
FROM (SELECT o.from_city, k.id, 100 / o.weight AS r
      FROM ${case_db}.far o JOIN ${case_db}.k k ON o.from_city = k.city AND o.to_city = k.city) v
JOIN ${case_db}.east c ON v.from_city = c.city
WHERE c.area = 'East';
WITH SESSION join_reordering_strategy = 'AUTOMATIC'
SELECT count(*), sum(v.r)
FROM (SELECT o.from_city, k.id, TRY(100 / o.weight) AS r
      FROM ${case_db}.far o JOIN ${case_db}.k k ON o.from_city = k.city AND o.to_city = k.city) v
JOIN ${case_db}.east c ON v.from_city = c.city
WHERE c.area = 'East';
WITH SESSION join_reordering_strategy = 'ELIMINATE_CROSS_JOINS'
SELECT count(*), sum(v.r)
FROM (SELECT o.from_city, k.id, TRY(100 / o.weight) AS r
      FROM ${case_db}.far o JOIN ${case_db}.k k ON o.from_city = k.city AND o.to_city = k.city) v
JOIN ${case_db}.east c ON v.from_city = c.city
WHERE c.area = 'East';
WITH SESSION join_reordering_strategy = 'NONE'
SELECT count(*), sum(v.r)
FROM (SELECT o.from_city, k.id, TRY(100 / o.weight) AS r
      FROM ${case_db}.far o JOIN ${case_db}.k k ON o.from_city = k.city AND o.to_city = k.city) v
JOIN ${case_db}.east c ON v.from_city = c.city
WHERE c.area = 'East';

-- A row of the result divides by zero or fails to convert in every order.
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
WITH SESSION join_reordering_strategy = 'AUTOMATIC'
SELECT count(*), sum(v.r)
FROM (SELECT o.from_city, k.id, 100 / o.weight AS r
      FROM ${case_db}.z o JOIN ${case_db}.k k ON o.from_city = k.city AND o.to_city = k.city) v
JOIN ${case_db}.c c ON v.from_city = c.city
WHERE c.area = 'East';
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
WITH SESSION join_reordering_strategy = 'ELIMINATE_CROSS_JOINS'
SELECT count(*), sum(v.r)
FROM (SELECT o.from_city, k.id, 100 / o.weight AS r
      FROM ${case_db}.z o JOIN ${case_db}.k k ON o.from_city = k.city AND o.to_city = k.city) v
JOIN ${case_db}.c c ON v.from_city = c.city
WHERE c.area = 'East';
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
WITH SESSION join_reordering_strategy = 'NONE'
SELECT count(*), sum(v.r)
FROM (SELECT o.from_city, k.id, 100 / o.weight AS r
      FROM ${case_db}.z o JOIN ${case_db}.k k ON o.from_city = k.city AND o.to_city = k.city) v
JOIN ${case_db}.c c ON v.from_city = c.city
WHERE c.area = 'East';
-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
WITH SESSION join_reordering_strategy = 'AUTOMATIC'
SELECT count(*), sum(TRY(v.n + 1))
FROM (SELECT o.from_city, CAST(o.txt AS BIGINT) AS n
      FROM ${case_db}.o o JOIN ${case_db}.k k ON o.from_city = k.city AND o.to_city = k.city) v
JOIN ${case_db}.c c ON v.from_city = c.city
WHERE c.area = 'East';
-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
WITH SESSION join_reordering_strategy = 'ELIMINATE_CROSS_JOINS'
SELECT count(*), sum(TRY(v.n + 1))
FROM (SELECT o.from_city, CAST(o.txt AS BIGINT) AS n
      FROM ${case_db}.o o JOIN ${case_db}.k k ON o.from_city = k.city AND o.to_city = k.city) v
JOIN ${case_db}.c c ON v.from_city = c.city
WHERE c.area = 'East';
-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
WITH SESSION join_reordering_strategy = 'NONE'
SELECT count(*), sum(TRY(v.n + 1))
FROM (SELECT o.from_city, CAST(o.txt AS BIGINT) AS n
      FROM ${case_db}.o o JOIN ${case_db}.k k ON o.from_city = k.city AND o.to_city = k.city) v
JOIN ${case_db}.c c ON v.from_city = c.city
WHERE c.area = 'East';

-- The view drops a wide key. Rows i of a, b and x meet once each, and the level
-- of row i is i % 10.
CREATE TABLE ${case_db}.wa (id BIGINT, note VARCHAR);
CREATE TABLE ${case_db}.wb (note VARCHAR, level BIGINT);
CREATE TABLE ${case_db}.wx (id BIGINT, v BIGINT);
CREATE TABLE ${case_db}.wd (id BIGINT, v BIGINT);
INSERT INTO ${case_db}.wa SELECT i, concat('a long note to carry along ', CAST(i AS VARCHAR)) FROM TABLE(sequence(1, 200)) AS t(i);
INSERT INTO ${case_db}.wb SELECT concat('a long note to carry along ', CAST(i AS VARCHAR)), i % 10 FROM TABLE(sequence(1, 200)) AS t(i);
INSERT INTO ${case_db}.wx SELECT i, 1 FROM TABLE(sequence(1, 200)) AS t(i);
INSERT INTO ${case_db}.wd SELECT i, 100 * i FROM TABLE(sequence(0, 9)) AS t(i);
ANALYZE ${case_db}.wa;
ANALYZE ${case_db}.wb;
ANALYZE ${case_db}.wx;
ANALYZE ${case_db}.wd;
WITH SESSION join_reordering_strategy = 'AUTOMATIC'
SELECT count(*), sum(v.level + x.v + d.v)
FROM (SELECT a.id, b.level FROM ${case_db}.wa a JOIN ${case_db}.wb b ON a.note = b.note) v
JOIN ${case_db}.wx x ON v.id = x.id JOIN ${case_db}.wd d ON v.level = d.id;
WITH SESSION join_reordering_strategy = 'ELIMINATE_CROSS_JOINS'
SELECT count(*), sum(v.level + x.v + d.v)
FROM (SELECT a.id, b.level FROM ${case_db}.wa a JOIN ${case_db}.wb b ON a.note = b.note) v
JOIN ${case_db}.wx x ON v.id = x.id JOIN ${case_db}.wd d ON v.level = d.id;
WITH SESSION join_reordering_strategy = 'NONE'
SELECT count(*), sum(v.level + x.v + d.v)
FROM (SELECT a.id, b.level FROM ${case_db}.wa a JOIN ${case_db}.wb b ON a.note = b.note) v
JOIN ${case_db}.wx x ON v.id = x.id JOIN ${case_db}.wd d ON v.level = d.id;

-- The view keeps the rows with 20 / level >= 10, which are levels 1 and 2.
WITH SESSION join_reordering_strategy = 'AUTOMATIC'
SELECT count(*), sum(v.level + x.v + d.v)
FROM (SELECT a.id, b.level FROM ${case_db}.wa a JOIN ${case_db}.wb b ON a.note = b.note
      WHERE 20 / (b.level + 10 * CAST(b.level = 0 AS BIGINT)) >= 10) v
JOIN ${case_db}.wx x ON v.id = x.id JOIN ${case_db}.wd d ON v.level = d.id;
WITH SESSION join_reordering_strategy = 'ELIMINATE_CROSS_JOINS'
SELECT count(*), sum(v.level + x.v + d.v)
FROM (SELECT a.id, b.level FROM ${case_db}.wa a JOIN ${case_db}.wb b ON a.note = b.note
      WHERE 20 / (b.level + 10 * CAST(b.level = 0 AS BIGINT)) >= 10) v
JOIN ${case_db}.wx x ON v.id = x.id JOIN ${case_db}.wd d ON v.level = d.id;
WITH SESSION join_reordering_strategy = 'NONE'
SELECT count(*), sum(v.level + x.v + d.v)
FROM (SELECT a.id, b.level FROM ${case_db}.wa a JOIN ${case_db}.wb b ON a.note = b.note
      WHERE 20 / (b.level + 10 * CAST(b.level = 0 AS BIGINT)) >= 10) v
JOIN ${case_db}.wx x ON v.id = x.id JOIN ${case_db}.wd d ON v.level = d.id;

-- A match removes the zero before the projection. Only id 1 is in far.
SELECT sum(v.r) AS total
FROM (SELECT o.from_city AS city, 100 / o.weight AS r FROM ${case_db}.o o
      WHERE EXISTS (SELECT 1 FROM ${case_db}.far f WHERE f.id = o.id)) v
JOIN ${case_db}.c c ON c.city = v.city;

-- Excluding id 1 removes the invalid string. The filter between the two
-- projections then drops id 2, leaving the text of orders 3 and 4.
SELECT sum(w.n) AS total
FROM (SELECT v.city, CAST(v.txt AS BIGINT) AS n
      FROM (SELECT o.from_city AS city, o.txt, coalesce(o.weight, 0) AS quantity
            FROM ${case_db}.o o
            WHERE NOT EXISTS (SELECT 1 FROM ${case_db}.far f WHERE f.id = o.id)) v
      WHERE v.quantity <> 0) w JOIN ${case_db}.c c ON c.city = w.city;

-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT sum(v.n) AS total
FROM (SELECT o.from_city AS city, CAST(o.txt AS BIGINT) AS n FROM ${case_db}.o o
      WHERE EXISTS (SELECT 1 FROM ${case_db}.far f WHERE f.id = o.id)) v
JOIN ${case_db}.c c ON c.city = v.city;

-- Paid orders must have a matching detail with amount / quantity > 100.
-- Both orders have details. Order 2 has not yet been paid.
SELECT p.id FROM (
    SELECT o.id, o.weight AS quantity FROM ${case_db}.o o
    WHERE EXISTS (SELECT 1 FROM ${case_db}.far f WHERE f.id = o.id)
) p WHERE EXISTS (SELECT 1 FROM ${case_db}.k d WHERE d.id = p.id AND 1000 / p.quantity > 100);

INSERT INTO ${case_db}.far VALUES (2, 'HZ', 'BJ', 0);
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT p.id FROM (
    SELECT o.id, o.weight AS quantity FROM ${case_db}.o o
    WHERE EXISTS (SELECT 1 FROM ${case_db}.far f WHERE f.id = o.id)
) p WHERE EXISTS (SELECT 1 FROM ${case_db}.k d WHERE d.id = p.id AND 1000 / p.quantity > 100);
