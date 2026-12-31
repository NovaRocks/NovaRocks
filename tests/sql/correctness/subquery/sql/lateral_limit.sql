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
-- 1. ORDER BY with LIMIT, OFFSET and FETCH in a LATERAL query counts the rows of one left row, and WITH TIES keeps the rows equal to its last one.
-- 2. LEFT JOIN pads a left row without rows once, before ON can bring in a row that the limit dropped.
-- 3. LEFT JOIN with an expansion of a left array tells a NULL element from an empty array.

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.t_orders (k INTEGER, tag VARCHAR) WITH (format_version = 3);
CREATE TABLE ${case_db}.t_lines (k INTEGER, v INTEGER) WITH (format_version = 3);
CREATE TABLE ${case_db}.t_arrays (k INTEGER, a ARRAY(INTEGER)) WITH (format_version = 3);
INSERT INTO ${case_db}.t_orders VALUES (1, 'x'), (2, 'y');
INSERT INTO ${case_db}.t_orders VALUES (1, 'x'), (4, 'z');
INSERT INTO ${case_db}.t_lines VALUES (1, 7), (2, 0), (5, 1);
INSERT INTO ${case_db}.t_lines VALUES (1, NULL), (2, 9);
INSERT INTO ${case_db}.t_lines VALUES (1, 7), (1, 9);
INSERT INTO ${case_db}.t_arrays VALUES (1, ARRAY[2, 1, 1]), (2, ARRAY[3]), (3, ARRAY[]);
INSERT INTO ${case_db}.t_arrays VALUES (1, ARRAY[2, 1, 1]), (4, NULL), (5, ARRAY[NULL, 4]);

-- query 2
SELECT o.k, u.v FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT v FROM ${case_db}.t_lines d WHERE d.k = o.k ORDER BY v LIMIT 1) u ORDER BY 1, 2;

-- query 3
SELECT o.k, u.v FROM ${case_db}.t_orders o LEFT JOIN LATERAL (SELECT v FROM ${case_db}.t_lines d WHERE d.k = o.k ORDER BY v DESC NULLS LAST LIMIT 2) u ON TRUE ORDER BY 1, 2;

-- query 4
-- The row that ON rejects is not replaced by the next one.
SELECT o.k, u.v FROM ${case_db}.t_orders o LEFT JOIN LATERAL (SELECT v FROM ${case_db}.t_lines d WHERE d.k = o.k ORDER BY v LIMIT 1) u ON u.v > 6 ORDER BY 1, 2;

-- query 5
-- @non_trino=Trino does not support this correlated subquery.
SELECT o.k, u.v FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT v FROM ${case_db}.t_lines d WHERE d.k = o.k ORDER BY v FETCH FIRST ROW WITH TIES) u ORDER BY 1, 2;

-- query 6
-- @non_trino=Trino does not support this correlated subquery.
SELECT o.k, u.v FROM ${case_db}.t_orders o LEFT JOIN LATERAL (SELECT v FROM ${case_db}.t_lines d WHERE d.k = o.k ORDER BY v DESC NULLS LAST FETCH FIRST 2 ROWS WITH TIES) u ON TRUE ORDER BY 1, 2;

-- query 7
SELECT o.k, u.v FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT v FROM ${case_db}.t_lines d WHERE d.k = o.k ORDER BY v LIMIT 0) u ORDER BY 1, 2;

-- query 8
-- A limit of zero rows evaluates nothing.
SELECT o.k, u.v FROM ${case_db}.t_orders o LEFT JOIN LATERAL (SELECT 1 / (v - v) AS v FROM ${case_db}.t_lines d WHERE d.k = o.k LIMIT 0) u ON TRUE ORDER BY 1, 2;

-- query 9
SELECT o.k, u.v FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT 5 AS v FROM ${case_db}.t_lines d WHERE d.k = o.k LIMIT 2) u ORDER BY 1, 2;

-- query 10
SELECT o.k, u.v FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT DISTINCT v FROM ${case_db}.t_lines d WHERE d.k = o.k ORDER BY v LIMIT 2) u ORDER BY 1, 2;

-- query 11
SELECT o.k, u.* FROM ${case_db}.t_orders o LEFT JOIN LATERAL (SELECT v, count(*) AS n FROM ${case_db}.t_lines d WHERE d.k = o.k GROUP BY v ORDER BY n DESC, v LIMIT 1) u ON TRUE ORDER BY 1, 2;

-- query 12
SELECT o.k, u.* FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT count(*) AS n, sum(v) AS s FROM (SELECT v FROM ${case_db}.t_lines d WHERE d.k = o.k ORDER BY v DESC NULLS LAST LIMIT 2) z) u ORDER BY 1, 2;

-- query 13
SELECT o.k, u.v, w.y FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT v FROM ${case_db}.t_lines d WHERE d.k = o.k ORDER BY v DESC NULLS LAST LIMIT 1) u CROSS JOIN LATERAL (SELECT y FROM (VALUES (9, 20), (9, 21), (7, 30)) e(x, y) WHERE e.x = u.v ORDER BY y DESC LIMIT 1) w ORDER BY 1, 2;

-- query 14
SELECT o.k, u.v FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT o.k AS v LIMIT 1) u ORDER BY 1, 2;

-- query 15
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
-- The projection below the limit evaluates every row.
SELECT o.k, u.v FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT 100 / v AS v FROM ${case_db}.t_lines d WHERE d.k = o.k ORDER BY d.v DESC NULLS LAST LIMIT 1) u ORDER BY 1, 2;

-- query 16
SELECT o.k, 100 / u.v FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT v FROM ${case_db}.t_lines d WHERE d.k = o.k ORDER BY v DESC NULLS LAST LIMIT 1) u ORDER BY 1, 2;

-- query 17
SELECT o.k, u.* FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT d.v, b.w FROM ${case_db}.t_lines d JOIN (VALUES (7, 'p'), (7, 'q'), (9, 'r')) b(v, w) ON b.v = d.v WHERE d.k = o.k ORDER BY d.v, b.w LIMIT 3) u ORDER BY 1, 2, 3;

-- query 18
SELECT t.k, u.x FROM ${case_db}.t_arrays t CROSS JOIN LATERAL (SELECT x FROM UNNEST(a) e(x) ORDER BY x FETCH FIRST ROW WITH TIES) u ORDER BY 1, 2;

-- query 19
SELECT t.k, u.x FROM ${case_db}.t_arrays t LEFT JOIN LATERAL (SELECT x FROM UNNEST(a) e(x) ORDER BY x FETCH FIRST ROW WITH TIES) u ON TRUE ORDER BY 1, 2;

-- query 20
-- A NULL element is a row. The row of an empty array is not computed.
SELECT t.k, u.* FROM ${case_db}.t_arrays t LEFT JOIN LATERAL (SELECT x, 5 AS f, coalesce(x, 7) AS c, t.k + 1 AS z FROM UNNEST(a) e(x)) u ON TRUE ORDER BY 1, 2;

-- query 21
SELECT t.k, u.i, u.x FROM ${case_db}.t_arrays t LEFT JOIN LATERAL (SELECT * FROM UNNEST(a) WITH ORDINALITY e(x, i) ORDER BY i DESC LIMIT 2) u ON TRUE ORDER BY 1, 2;

-- query 22
SELECT t.k, u.y, u.x FROM ${case_db}.t_arrays t LEFT JOIN LATERAL (SELECT x, y FROM UNNEST(a, ARRAY[8, 9]) e(x, y)) u ON TRUE ORDER BY 1, 2, 3;

-- query 23
SELECT t.k, u.x FROM ${case_db}.t_arrays t LEFT JOIN LATERAL (SELECT max(x) AS x FROM UNNEST(a) e(x)) u ON TRUE ORDER BY 1, 2;

-- query 24
SELECT t.k, u.x FROM ${case_db}.t_arrays t LEFT JOIN LATERAL (SELECT x FROM UNNEST(a) e(x) LIMIT 0) u ON TRUE ORDER BY 1, 2;

-- query 25
-- @non_trino=Trino does not support this correlated subquery.
SELECT o.k, u.v FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT v FROM ${case_db}.t_lines d WHERE d.k <= o.k ORDER BY v DESC NULLS LAST LIMIT 1) u ORDER BY 1, 2;

-- query 26
-- @non_trino=Trino does not support this correlated subquery.
SELECT o.k, u.v FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT v FROM ${case_db}.t_lines d WHERE d.k = o.k ORDER BY v OFFSET 1) u ORDER BY 1, 2;

-- query 27
-- One 7 of 1 is skipped although it ties with the one that is kept.
-- @non_trino=Trino does not support this correlated subquery.
SELECT o.k, u.v FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT v FROM ${case_db}.t_lines d WHERE d.k = o.k ORDER BY v OFFSET 1 FETCH NEXT ROW WITH TIES) u ORDER BY 1, 2;

-- query 28
-- @non_trino=Trino does not support this correlated subquery.
SELECT o.k, u.v FROM ${case_db}.t_orders o LEFT JOIN LATERAL (SELECT v FROM ${case_db}.t_lines d WHERE d.k = o.k ORDER BY v OFFSET 2 ROWS FETCH NEXT ROW ONLY) u ON TRUE ORDER BY 1, 2;

-- query 29
-- @non_trino=Trino does not support this correlated subquery.
SELECT o.k, u.v FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT v FROM ${case_db}.t_lines d WHERE d.k = o.k ORDER BY abs(v - o.k * 9) LIMIT 1) u ORDER BY 1, 2;

-- query 30
-- @non_trino=Trino does not support this correlated subquery.
SELECT o.k, u.v FROM ${case_db}.t_orders o LEFT JOIN LATERAL (SELECT v + o.k AS v FROM ${case_db}.t_lines d WHERE d.k = o.k ORDER BY d.v LIMIT 1) u ON TRUE ORDER BY 1, 2;

-- query 31
-- @non_trino=Trino does not support this correlated subquery.
SELECT o.k, u.v FROM ${case_db}.t_orders o LEFT JOIN LATERAL (SELECT v + o.k AS v FROM ${case_db}.t_lines d ORDER BY d.v DESC NULLS LAST LIMIT 1) u ON TRUE ORDER BY 1, 2;

-- query 32
-- @non_trino=Trino does not support this correlated subquery.
SELECT t.k, u.x FROM ${case_db}.t_arrays t CROSS JOIN LATERAL (SELECT x FROM UNNEST(a) e(x) WHERE x > 1 ORDER BY x LIMIT 1) u ORDER BY 1, 2;

-- query 33
-- @non_trino=Trino does not support this correlated subquery.
SELECT o.k, u.* FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT z.v, w.y FROM (SELECT v FROM ${case_db}.t_lines d WHERE d.k = o.k ORDER BY v DESC NULLS LAST LIMIT 2) z CROSS JOIN LATERAL (SELECT y FROM (VALUES (9, 20), (9, 21), (7, 30)) e(x, y) WHERE e.x = z.v) w) u ORDER BY 1, 2, 3;

-- query 34
-- @non_trino=Trino 484 rejects this correlated LATERAL. The minimum non-null value through key 1 is 7. Through keys 2 and 4 it is 0.
SELECT o.k, u.v FROM ${case_db}.t_orders o LEFT JOIN LATERAL (SELECT v FROM ${case_db}.t_lines d WHERE d.k <= o.k ORDER BY v LIMIT 1) u ON TRUE ORDER BY 1, 2;

-- query 35
-- @non_trino=Trino 484 rejects this correlated LATERAL. The nearest values for keys 1 and 2 are 7 and 0. Key 4 has no candidate.
SELECT o.k, u.v FROM ${case_db}.t_orders o LEFT JOIN LATERAL (SELECT v FROM ${case_db}.t_lines d WHERE d.k = o.k ORDER BY abs(v - o.k) LIMIT 1) u ON TRUE ORDER BY 1, 2;

-- query 36
-- @non_trino=Trino 484 rejects this LATERAL. Filtering the elements retains 2, 3 and 4. Both copies of key 1 survive.
SELECT t.k, u.x FROM ${case_db}.t_arrays t LEFT JOIN LATERAL (SELECT x FROM UNNEST(a) e(x) WHERE x > 1) u ON TRUE ORDER BY 1, 2;

-- query 37
-- @non_trino=Trino 484 rejects this LATERAL. ON runs after LIMIT. It discards both copies of the minimum 1.
SELECT t.k, u.x FROM ${case_db}.t_arrays t LEFT JOIN LATERAL (SELECT x FROM UNNEST(a) e(x) ORDER BY x LIMIT 1) u ON u.x > 1 ORDER BY 1, 2;

-- query 38
-- @non_trino=Trino 484 rejects this LATERAL. Skipping one sorted element leaves 1 and 2 for each copy of key 1 and NULL for key 5.
SELECT t.k, u.x FROM ${case_db}.t_arrays t LEFT JOIN LATERAL (SELECT x FROM UNNEST(a) e(x) ORDER BY x OFFSET 1) u ON TRUE ORDER BY 1, 2;

-- query 39
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT o.k, u.v FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT row_number() OVER (ORDER BY v) AS v FROM ${case_db}.t_lines d WHERE d.k = o.k) u ORDER BY 1, 2;

-- query 40
-- @expect_trino_error=MISSING_ORDER_BY,USER_ERROR
SELECT o.k, u.v FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT v FROM ${case_db}.t_lines d WHERE d.k = o.k FETCH FIRST ROW WITH TIES) u ORDER BY 1, 2;

-- query 41
-- @non_trino=Trino 484 rejects this nested LATERAL. For each row of query 33 the ordered inner limit keeps only the first y for its v.
-- The inner limit counts the rows of a query that reads the outer row.
SELECT o.k, u.* FROM ${case_db}.t_orders o CROSS JOIN LATERAL (SELECT z.v, w.y FROM (SELECT v FROM ${case_db}.t_lines d WHERE d.k = o.k ORDER BY v DESC NULLS LAST LIMIT 2) z CROSS JOIN LATERAL (SELECT y FROM (VALUES (9, 20), (9, 21), (7, 30)) e(x, y) WHERE e.x = z.v ORDER BY y LIMIT 1) w) u ORDER BY 1, 2;
