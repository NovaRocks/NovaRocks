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
-- 1. A LATERAL query reads the columns of the relations before it, and an inner name hides an outer one.
-- 2. Its projections, filters and joins are evaluated for every left row, repeated rows included.
-- 3. A derived table without LATERAL, and a RIGHT or FULL join, cannot read the left side.

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.t_orders (k INTEGER, tag VARCHAR) WITH (format_version = 3);
CREATE TABLE ${case_db}.t_lines (k INTEGER, label VARCHAR, v INTEGER) WITH (format_version = 3);
INSERT INTO ${case_db}.t_orders VALUES (1, 'x'), (2, 'y');
INSERT INTO ${case_db}.t_orders VALUES (1, 'x'), (NULL, 'z');
INSERT INTO ${case_db}.t_lines VALUES (1, 'a', 10), (3, 'c', 30);
INSERT INTO ${case_db}.t_lines VALUES (1, 'b', NULL), (2, 'd', 0);

-- query 2
SELECT o.k, u.label FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT r.label FROM ${case_db}.t_lines r WHERE r.k = o.k) u ORDER BY 1, 2;

-- query 3
-- The names of a LATERAL query need no alias.
SELECT k, next_k FROM ${case_db}.t_orders, LATERAL (SELECT k + 1 AS next_k) ORDER BY k NULLS LAST;

-- query 4
-- @non_trino=Trino does not support this correlated subquery.
SELECT o.k, u.s FROM ${case_db}.t_orders o, LATERAL (SELECT r.v + o.k AS s FROM ${case_db}.t_lines r WHERE r.k <= o.k) u WHERE u.s IS NOT NULL ORDER BY 1, 2;

-- query 5
-- @non_trino=Trino does not support this correlated subquery.
SELECT o.k, u.a, u.b FROM ${case_db}.t_orders o INNER JOIN LATERAL (VALUES (o.k * 2, o.tag)) u(a, b) ON u.a > 2 OR u.b = 'z' ORDER BY 1;

-- query 6
-- The inner k is nearer than the outer one, and tag is found outside.
SELECT o.k, u.k, u.tag FROM ${case_db}.t_orders o, LATERAL (SELECT k, tag FROM (VALUES 7) r(k)) u ORDER BY 1, 3;

-- query 7
SELECT o.k, u.* FROM ${case_db}.t_orders o, LATERAL (SELECT o.*, 5 AS five) u ORDER BY 1, 2;

-- query 8
-- The left columns pass through nested queries.
-- @non_trino=Trino does not support this correlated subquery.
SELECT o.k, u.label, u.p FROM ${case_db}.t_orders o, LATERAL (SELECT z.label, w.p FROM ${case_db}.t_lines z, LATERAL (SELECT z.label || o.tag AS p) w WHERE z.k = o.k) u ORDER BY 1, 2;

-- query 9
SELECT o.k, u.label FROM ${case_db}.t_orders o, LATERAL (SELECT * FROM (SELECT r.label FROM ${case_db}.t_lines r WHERE r.k = o.k) z) u ORDER BY 1, 2;

-- query 10
SELECT o.k, u.label, u.w FROM ${case_db}.t_orders o, LATERAL (SELECT a.label, b.w FROM ${case_db}.t_lines a JOIN (VALUES (1, 'p'), (2, 'q')) b(k, w) ON a.k = b.k AND b.k = o.k) u ORDER BY 1, 2;

-- query 11
SELECT o.k, u.label, u.w FROM ${case_db}.t_orders o, LATERAL (SELECT a.label, b.w FROM ${case_db}.t_lines a LEFT JOIN (VALUES (1, 'p'), (3, 'q')) b(k, w) ON a.k = b.k WHERE a.k = o.k) u ORDER BY 1, 2;

-- query 12
SELECT o.k, u.s FROM ${case_db}.t_orders o, LATERAL (SELECT (SELECT r.w FROM (VALUES (1, 'q')) r(k, w) WHERE r.k = o.k) AS s) u ORDER BY 1;

-- query 13
-- A WITH query of the LATERAL query may read the left side as well.
SELECT o.k, u.label FROM ${case_db}.t_orders o, LATERAL (WITH c AS (SELECT r.label FROM ${case_db}.t_lines r WHERE r.k = o.k) SELECT c.label FROM c) u ORDER BY 1, 2;

-- query 14
WITH c AS (SELECT * FROM ${case_db}.t_lines) SELECT o.k, u.label FROM ${case_db}.t_orders o, LATERAL (SELECT label FROM c WHERE c.k = o.k) u ORDER BY 1, 2;

-- query 15
-- A row that WHERE removes is not divided by.
SELECT o.k, u.d FROM ${case_db}.t_orders o, LATERAL (SELECT 100 / r.v AS d FROM ${case_db}.t_lines r WHERE r.k = o.k AND r.v > 0) u ORDER BY 1;

-- query 16
SELECT o.k, p.j, u.s FROM ${case_db}.t_orders o, (VALUES 100, 200) p(j), LATERAL (SELECT o.k + p.j AS s) u WHERE o.k = 1 ORDER BY 2;

-- query 17
-- ORDER BY without a limit selects no rows.
SELECT count(*), sum(u.v) FROM ${case_db}.t_orders o, LATERAL (SELECT r.v FROM ${case_db}.t_lines r WHERE r.k = o.k ORDER BY r.v) u;

-- query 18
-- Every left row has its own random value, and its readers see one value.
SELECT count(*), count(DISTINCT u.x) > 1, count_if(u.x = u.y) FROM ${case_db}.t_orders o, LATERAL (SELECT x, x AS y FROM (SELECT random() + r.k AS x FROM ${case_db}.t_lines r WHERE r.k = o.k)) u;

-- query 19
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
SELECT * FROM ${case_db}.t_orders o, (SELECT o.k + 1) u;

-- query 20
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
SELECT * FROM ${case_db}.t_orders o CROSS JOIN ((VALUES 1) p(j) CROSS JOIN LATERAL (SELECT o.k + p.j) u);

-- query 21
-- @expect_trino_error=INVALID_COLUMN_REFERENCE,USER_ERROR
SELECT * FROM ${case_db}.t_orders o RIGHT JOIN LATERAL (SELECT r.v FROM ${case_db}.t_lines r WHERE r.k = o.k) u ON TRUE;

-- query 22
-- @expect_trino_error=INVALID_COLUMN_REFERENCE,USER_ERROR
SELECT * FROM ${case_db}.t_orders o FULL JOIN LATERAL (SELECT o.k) u ON TRUE;

-- query 23
-- @expect_trino_error=MISMATCHED_COLUMN_ALIASES,USER_ERROR
SELECT * FROM ${case_db}.t_orders o, LATERAL (SELECT o.k, 2) u(a);

-- query 24
-- @expect_trino_error=AMBIGUOUS_NAME,USER_ERROR
SELECT * FROM ${case_db}.t_orders o, ${case_db}.t_lines l, LATERAL (SELECT k) u;

-- query 25
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT * FROM ${case_db}.t_orders o, LATERAL (SELECT r.v FROM ${case_db}.t_lines r WHERE r.k = o.k UNION ALL SELECT 5) u;
