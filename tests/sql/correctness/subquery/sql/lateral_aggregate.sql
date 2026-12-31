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
-- 1. A global aggregate in a LATERAL query has one result for every left row, and padding never enters it.
-- 2. A grouped one has the groups of each left row, and LEFT JOIN pads the rows that HAVING or ON leaves empty.
-- 3. Repeated left rows keep separate groups, whichever file holds their input.

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.t_orders (k INTEGER, tag VARCHAR) WITH (format_version = 3);
CREATE TABLE ${case_db}.t_lines (k INTEGER, v INTEGER) WITH (format_version = 3);
INSERT INTO ${case_db}.t_orders VALUES (1, 'x'), (2, 'y');
INSERT INTO ${case_db}.t_orders VALUES (1, 'x'), (4, 'z');
INSERT INTO ${case_db}.t_lines VALUES (1, 7), (2, 0), (5, 1);
INSERT INTO ${case_db}.t_lines VALUES (1, NULL), (2, 9);
INSERT INTO ${case_db}.t_lines VALUES (1, 7);

-- query 2
SELECT o.k, u.* FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT count(*) AS n, count(v) AS c, sum(v) AS s FROM ${case_db}.t_lines d WHERE d.k = o.k) u ORDER BY 1;

-- query 3
SELECT o.k, u.n FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT count(*) AS n FROM ${case_db}.t_lines d WHERE d.k = o.k GROUP BY d.k) u ORDER BY 1;

-- query 4
SELECT o.k, u.* FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT v, count(*) AS n FROM ${case_db}.t_lines d WHERE d.k = o.k GROUP BY v) u ORDER BY 1, 2;

-- query 5
SELECT o.k, u.* FROM ${case_db}.t_orders o LEFT JOIN LATERAL (SELECT v, count(*) AS n FROM ${case_db}.t_lines d WHERE d.k = o.k GROUP BY v) u ON TRUE ORDER BY 1, 2;

-- query 6
SELECT o.k, u.* FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT v, count(*) AS n FROM ${case_db}.t_lines d WHERE d.k = o.k GROUP BY v HAVING count(*) > 1) u ORDER BY 1, 2;

-- query 7
-- HAVING removes every group of 2.
SELECT o.k, u.* FROM ${case_db}.t_orders o LEFT JOIN LATERAL (SELECT v, count(*) AS n FROM ${case_db}.t_lines d WHERE d.k = o.k GROUP BY v HAVING count(*) > 1) u ON TRUE ORDER BY 1, 2;

-- query 8
SELECT o.k, u.* FROM ${case_db}.t_orders o LEFT JOIN LATERAL (SELECT v, count(*) AS n FROM ${case_db}.t_lines d WHERE d.k = o.k GROUP BY v) u ON u.v > 8 ORDER BY 1, 2;

-- query 9
SELECT o.k, u.v FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT DISTINCT v FROM ${case_db}.t_lines d WHERE d.k = o.k) u ORDER BY 1, 2;

-- query 10
SELECT o.k, u.v FROM ${case_db}.t_orders o LEFT JOIN LATERAL (SELECT DISTINCT v FROM ${case_db}.t_lines d WHERE d.k = o.k) u ON TRUE ORDER BY 1, 2;

-- query 11
SELECT o.k, u.* FROM ${case_db}.t_orders o LEFT JOIN LATERAL (SELECT count(*) AS n, 5 AS five FROM ${case_db}.t_lines d WHERE d.k = o.k) u ON TRUE ORDER BY 1;

-- query 12
SELECT o.k, u.* FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT sum(v) AS s, max(d.k) AS m FROM ${case_db}.t_lines d WHERE d.k < o.k) u ORDER BY 1;

-- query 13
-- Only the projection reads the left row.
SELECT o.k, u.s FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT sum(v) + o.k AS s FROM ${case_db}.t_lines d) u ORDER BY 1;

-- query 14
SELECT o.k, u.* FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT count(DISTINCT v) AS a, count(*) FILTER (WHERE v > 7) AS b, array_agg(v ORDER BY v DESC NULLS LAST) AS c FROM ${case_db}.t_lines d WHERE d.k = o.k) u ORDER BY 1;

-- query 15
-- A left row without lines has no argument to evaluate.
SELECT o.k, u.s FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT sum(10 / coalesce(v, 0)) AS s FROM ${case_db}.t_lines d WHERE d.k = o.k) u WHERE o.k = 4;

-- query 16
SELECT o.k, u.s FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT array_agg(coalesce(v, -1) ORDER BY v NULLS FIRST) AS s FROM ${case_db}.t_lines d WHERE d.k = o.k) u ORDER BY 1;

-- query 17
-- An aggregate over the groups of each left row.
SELECT o.k, u.* FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT count(*) AS n, max(c) AS m FROM (SELECT v, count(*) AS c FROM ${case_db}.t_lines d WHERE d.k = o.k GROUP BY v) z) u ORDER BY 1;

-- query 18
-- The second query reads the result of the first one.
SELECT o.k, u.n, w.m FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT count(*) AS n FROM ${case_db}.t_lines d WHERE d.k = o.k) u CROSS JOIN LATERAL (SELECT max(v) + u.n AS m FROM ${case_db}.t_lines e WHERE e.k <= o.k) w ORDER BY 1;

-- query 19
SELECT o.k, u.n FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT count(*) AS n WHERE o.k = 1) u ORDER BY 1;

-- query 20
SELECT o.k, u.n FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT count(*) AS n FROM UNNEST(sequence(1, o.k)) t(x)) u ORDER BY 1;

-- query 21
SELECT o.k, u.n FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT count(*) AS n FROM ${case_db}.t_lines d JOIN (VALUES 7, 8) e(v) ON d.v = e.v WHERE d.k = o.k) u ORDER BY 1;

-- query 22
-- The left values come back unchanged, though 0 and -0 are one group.
SELECT 1 / o.x AS i, u.n FROM (VALUES 0e0, -0e0, nan()) o(x) CROSS JOIN LATERAL (SELECT count(*) AS n FROM (VALUES 0e0, 1e0) d(x) WHERE d.x = o.x) u ORDER BY 1;

-- query 23
SELECT o.a, u.n FROM (VALUES ARRAY[1, NULL], ARRAY[], NULL) o(a) CROSS JOIN LATERAL (SELECT count(*) AS n FROM ${case_db}.t_lines d WHERE d.k = cardinality(o.a)) u ORDER BY 2, cardinality(o.a);

-- query 24
SELECT count(*) AS n, count(o.tag) AS t FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT count(*) AS n FROM ${case_db}.t_lines d WHERE d.k = o.k) u;

-- query 25
-- The calls read the left row themselves.
-- @non_trino=Trino does not support this correlated subquery.
SELECT o.k, u.* FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT sum(v + o.k) AS s, max(o.tag) AS t FROM ${case_db}.t_lines d WHERE d.k = o.k) u ORDER BY 1;

-- query 26
-- @non_trino=Trino does not support this correlated subquery.
SELECT o.k, u.n FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT count(*) AS n FROM ${case_db}.t_lines d WHERE d.k = o.k HAVING count(*) < 3) u ORDER BY 1;

-- query 27
-- ON clears the result of a left row and keeps the row.
-- @non_trino=Trino does not support this correlated subquery.
SELECT o.k, u.n FROM ${case_db}.t_orders o LEFT JOIN LATERAL (SELECT count(*) AS n FROM ${case_db}.t_lines d WHERE d.k = o.k) u ON u.n > 0 ORDER BY 1;

-- query 28
SELECT o.k, u.* FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT v, count(*) AS n FROM ${case_db}.t_lines d WHERE d.k < o.k GROUP BY v) u ORDER BY 1, 2;

-- query 29
-- @non_trino=Trino 484 rejects this correlated LATERAL. Each repeated order at key 1 gets one padding row. Key 2 sees two groups and key 4 sees four.
SELECT o.k, u.n FROM ${case_db}.t_orders o LEFT JOIN LATERAL (SELECT count(*) AS n FROM ${case_db}.t_lines d WHERE d.k < o.k GROUP BY v) u ON TRUE ORDER BY 1, 2;

-- query 30
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT o.k, u.n FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT count(*) AS n FROM ${case_db}.t_lines d WHERE d.k = o.k GROUP BY ROLLUP (v)) u;

-- query 31
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT o.k, u.s FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT sum(10 / v) AS s FROM ${case_db}.t_lines d WHERE d.k = o.k) u;

-- query 32
-- FILTER also guards the argument.
SELECT o.k, u.s FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT sum(10 / v) FILTER (WHERE v <> 0) AS s FROM ${case_db}.t_lines d WHERE d.k = o.k) u ORDER BY 1;
