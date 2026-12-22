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
-- 1. Strict equivalence facts are the only facts exposed through logical properties.
-- 2. Null-safe equality remains a null-safe atom predicate in the final plan;
--    Rust unit tests cover the transitive edge synthesis guard directly.
-- 3. Reordering must retain every equality needed to match a row. Run each
--    example with the rule enabled and disabled on exactly the same rows.

-- No pair initially agrees. Adding (0, 0) matches all 64 copies of key 0.
CREATE TABLE ${case_db}.pairs (x BIGINT, y BIGINT);
INSERT INTO ${case_db}.pairs SELECT s % 2, 1 - s % 2 FROM TABLE(sequence(1, 128)) t(s);
CREATE TABLE ${case_db}.copies (bk BIGINT);
INSERT INTO ${case_db}.copies SELECT s % 2 FROM TABLE(sequence(1, 128)) t(s);
CREATE TABLE ${case_db}.keys_c (ck BIGINT);
INSERT INTO ${case_db}.keys_c VALUES (0), (1);
CREATE TABLE ${case_db}.keys_d (dk BIGINT);
INSERT INTO ${case_db}.keys_d VALUES (0), (1);
CREATE TABLE ${case_db}.keys_e (ek BIGINT);
INSERT INTO ${case_db}.keys_e VALUES (0), (1);

SELECT count(*) FROM ${case_db}.pairs a
JOIN ${case_db}.copies b ON a.x = b.bk AND a.y = b.bk
JOIN ${case_db}.keys_c c ON b.bk = c.ck
JOIN ${case_db}.keys_d d ON c.ck = d.dk
JOIN ${case_db}.keys_e e ON d.dk = e.ek;
WITH SESSION novarocks_disable_optimizer_rules = 'MultiJoinReorder'
SELECT count(*) FROM ${case_db}.pairs a
JOIN ${case_db}.copies b ON a.x = b.bk AND a.y = b.bk
JOIN ${case_db}.keys_c c ON b.bk = c.ck
JOIN ${case_db}.keys_d d ON c.ck = d.dk
JOIN ${case_db}.keys_e e ON d.dk = e.ek;

WITH SESSION novarocks_cbo_max_reorder_node_use_exhaustive = 2
SELECT count(*) FROM ${case_db}.pairs a
JOIN ${case_db}.copies b ON a.x = b.bk AND a.y = b.bk
JOIN ${case_db}.keys_c c ON b.bk = c.ck;
WITH SESSION novarocks_cbo_max_reorder_node_use_exhaustive = 2, novarocks_disable_optimizer_rules = 'MultiJoinReorder'
SELECT count(*) FROM ${case_db}.pairs a
JOIN ${case_db}.copies b ON a.x = b.bk AND a.y = b.bk
JOIN ${case_db}.keys_c c ON b.bk = c.ck;

INSERT INTO ${case_db}.pairs VALUES (0, 0);
SELECT count(*) FROM ${case_db}.pairs a
JOIN ${case_db}.copies b ON a.x = b.bk AND a.y = b.bk
JOIN ${case_db}.keys_c c ON b.bk = c.ck
JOIN ${case_db}.keys_d d ON c.ck = d.dk
JOIN ${case_db}.keys_e e ON d.dk = e.ek;
WITH SESSION novarocks_disable_optimizer_rules = 'MultiJoinReorder'
SELECT count(*) FROM ${case_db}.pairs a
JOIN ${case_db}.copies b ON a.x = b.bk AND a.y = b.bk
JOIN ${case_db}.keys_c c ON b.bk = c.ck
JOIN ${case_db}.keys_d d ON c.ck = d.dk
JOIN ${case_db}.keys_e e ON d.dk = e.ek;

-- The CROSS JOIN hides p and q from the strict class at the root.
CREATE TABLE ${case_db}.one_a (x BIGINT);
INSERT INTO ${case_db}.one_a VALUES (1);
CREATE TABLE ${case_db}.candidates (p BIGINT, q BIGINT);
INSERT INTO ${case_db}.candidates VALUES (1, 2), (2, 1);
CREATE TABLE ${case_db}.one_c (k BIGINT);
INSERT INTO ${case_db}.one_c VALUES (1);
CREATE TABLE ${case_db}.one_d (k BIGINT);
INSERT INTO ${case_db}.one_d VALUES (1);
CREATE TABLE ${case_db}.one_e (k BIGINT);
INSERT INTO ${case_db}.one_e VALUES (1);

SELECT count(*) FROM ${case_db}.one_a a
JOIN ${case_db}.candidates b ON a.x = b.p AND a.x = b.q
CROSS JOIN ${case_db}.one_c c
JOIN ${case_db}.one_d d ON c.k = d.k
JOIN ${case_db}.one_e e ON d.k = e.k AND a.x = e.k;
WITH SESSION novarocks_disable_optimizer_rules = 'MultiJoinReorder'
SELECT count(*) FROM ${case_db}.one_a a
JOIN ${case_db}.candidates b ON a.x = b.p AND a.x = b.q
CROSS JOIN ${case_db}.one_c c
JOIN ${case_db}.one_d d ON c.k = d.k
JOIN ${case_db}.one_e e ON d.k = e.k AND a.x = e.k;

INSERT INTO ${case_db}.candidates VALUES (1, 1);
SELECT count(*) FROM ${case_db}.one_a a
JOIN ${case_db}.candidates b ON a.x = b.p AND a.x = b.q
CROSS JOIN ${case_db}.one_c c
JOIN ${case_db}.one_d d ON c.k = d.k
JOIN ${case_db}.one_e e ON d.k = e.k AND a.x = e.k;
WITH SESSION novarocks_disable_optimizer_rules = 'MultiJoinReorder'
SELECT count(*) FROM ${case_db}.one_a a
JOIN ${case_db}.candidates b ON a.x = b.p AND a.x = b.q
CROSS JOIN ${case_db}.one_c c
JOIN ${case_db}.one_d d ON c.k = d.k
JOIN ${case_db}.one_e e ON d.k = e.k AND a.x = e.k;

-- Only one order starts and ends in the eastern city. It matches 100 riders.
CREATE TABLE ${case_db}.orders (id BIGINT, from_city VARCHAR, to_city VARCHAR, weight BIGINT);
INSERT INTO ${case_db}.orders VALUES
    (1, 'HZ', 'HZ', 5), (2, 'HZ', 'BJ', 0), (3, 'BJ', 'HZ', 4), (4, 'BJ', 'BJ', 8);
CREATE TABLE ${case_db}.riders (city VARCHAR);
INSERT INTO ${case_db}.riders SELECT IF(s % 2 = 0, 'HZ', 'BJ') FROM TABLE(sequence(1, 200)) t(s);
CREATE TABLE ${case_db}.cities (city VARCHAR, area VARCHAR);
INSERT INTO ${case_db}.cities VALUES ('HZ', 'East'), ('BJ', 'North');
CREATE TABLE ${case_db}.pickup (id BIGINT);
INSERT INTO ${case_db}.pickup VALUES (1), (2), (3), (4);
CREATE TABLE ${case_db}.delivery (id BIGINT);
INSERT INTO ${case_db}.delivery VALUES (1), (2), (3), (4);

SELECT count(*) FROM ${case_db}.orders o
JOIN ${case_db}.riders k ON o.from_city = k.city AND o.to_city = k.city
JOIN ${case_db}.cities c ON k.city = c.city
JOIN ${case_db}.pickup p ON o.id = p.id
JOIN ${case_db}.delivery d ON o.id = d.id
WHERE c.area = 'East';
WITH SESSION novarocks_disable_optimizer_rules = 'MultiJoinReorder'
SELECT count(*) FROM ${case_db}.orders o
JOIN ${case_db}.riders k ON o.from_city = k.city AND o.to_city = k.city
JOIN ${case_db}.cities c ON k.city = c.city
JOIN ${case_db}.pickup p ON o.id = p.id
JOIN ${case_db}.delivery d ON o.id = d.id
WHERE c.area = 'East';

DROP TABLE IF EXISTS ${case_db}.strict_eq_a;
DROP TABLE IF EXISTS ${case_db}.strict_eq_b;
DROP TABLE IF EXISTS ${case_db}.strict_eq_c;
SET SESSION novarocks_cbo_max_reorder_node_use_exhaustive = 2;
CREATE TABLE ${case_db}.strict_eq_a (a1 BIGINT, a2 BIGINT, payload BIGINT);
CREATE TABLE ${case_db}.strict_eq_b (b BIGINT, payload BIGINT);
CREATE TABLE ${case_db}.strict_eq_c (c BIGINT, payload BIGINT);
INSERT INTO ${case_db}.strict_eq_a
    SELECT generate_series, generate_series, generate_series * 10
    FROM TABLE(sequence(1, 10000)) AS generate_series(generate_series);
INSERT INTO ${case_db}.strict_eq_b VALUES ROW(1, 100), ROW(2, 200), ROW(NULL, 300);
INSERT INTO ${case_db}.strict_eq_c VALUES ROW(1, 1000), ROW(2, 2000), ROW(NULL, 3000);
ANALYZE ${case_db}.strict_eq_a;
ANALYZE ${case_db}.strict_eq_b;
ANALYZE ${case_db}.strict_eq_c;

EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT a.payload, b.payload, c.payload
FROM (
    SELECT *
    FROM ${case_db}.strict_eq_a
    WHERE a1 = a2
) a
JOIN ${case_db}.strict_eq_b b ON a.a1 = b.b
JOIN ${case_db}.strict_eq_c c ON a.a2 = c.c;

SET SESSION novarocks_cbo_max_reorder_node_use_exhaustive = 4;

EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT a.payload, b.payload, c.payload
FROM (
    SELECT *
    FROM ${case_db}.strict_eq_a
    WHERE a1  IS NOT DISTINCT FROM  a2
) a
JOIN ${case_db}.strict_eq_b b ON a.a1 = b.b
JOIN ${case_db}.strict_eq_c c ON a.a2 = c.c;
