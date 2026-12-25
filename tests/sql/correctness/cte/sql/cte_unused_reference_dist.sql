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
-- A CTE that only an unused CTE reads a second time is expanded in place, so its
-- product can be avoided. Four orders each have one city with 100 couriers.
CREATE TABLE ${case_db}.o (id BIGINT, from_city VARCHAR);
CREATE TABLE ${case_db}.k (city VARCHAR, id BIGINT);
CREATE TABLE ${case_db}.c (city VARCHAR);
INSERT INTO ${case_db}.o VALUES (1, 'HZ'), (2, 'HZ'), (3, 'BJ'), (4, 'BJ');
INSERT INTO ${case_db}.k SELECT CASE i % 2 WHEN 0 THEN 'HZ' ELSE 'BJ' END, i FROM TABLE(sequence(1, 200)) AS t(i);
INSERT INTO ${case_db}.c VALUES ('HZ'), ('BJ');
-- @explain_not_contains=NEST LOOP JOIN
WITH v AS (SELECT o.from_city AS a, c.city AS b FROM ${case_db}.o o CROSS JOIN ${case_db}.c c),
     unused AS (SELECT * FROM v)
SELECT count(*) FROM v JOIN ${case_db}.k k ON v.a = k.city AND v.b = k.city;
-- @explain_not_contains=NEST LOOP JOIN
WITH v AS (SELECT o.from_city AS a, c.city AS b FROM ${case_db}.o o CROSS JOIN ${case_db}.c c)
SELECT count(*) FROM v JOIN ${case_db}.k k ON v.a = k.city AND v.b = k.city;

-- The filter of the CTE decides which rows the average reads.
CREATE TABLE ${case_db}.t (k BIGINT, s BIGINT, x BIGINT);
CREATE TABLE ${case_db}.u (k BIGINT, name VARCHAR);
INSERT INTO ${case_db}.t VALUES (1, 1, 10), (1, 2, 20), (1, 3, 60), (2, 1, 5), (2, 2, 7);
INSERT INTO ${case_db}.u VALUES (1, 'a'), (2, 'a');
-- @explain_not_contains=WINDOW [
WITH z AS (SELECT k, x FROM ${case_db}.t WHERE s < 3)
SELECT t.k, t.s, t.x FROM ${case_db}.t t, ${case_db}.u u
WHERE t.k = u.k AND u.name = 'a' AND t.x < (SELECT avg(z.x) FROM z WHERE z.k = u.k)
ORDER BY t.k, t.s;
-- @explain_not_contains=WINDOW [
SELECT t.k, t.s, t.x FROM ${case_db}.t t, ${case_db}.u u
WHERE t.k = u.k AND u.name = 'a'
  AND t.x < (WITH z AS (SELECT k, x FROM ${case_db}.t WHERE s < 3) SELECT avg(z.x) FROM z WHERE z.k = u.k)
ORDER BY t.k, t.s;
