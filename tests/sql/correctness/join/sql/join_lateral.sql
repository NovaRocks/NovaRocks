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
-- 1. LEFT JOIN LATERAL keeps every left row, with NULL in all right columns when no row matches.
-- 2. ON selects among the rows of the LATERAL query and does not change the left rows.
-- 3. An expression of the right side is evaluated for matched rows only.

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.t_orders (k INTEGER) WITH (format_version = 3);
CREATE TABLE ${case_db}.t_lines (k INTEGER, label VARCHAR, v INTEGER) WITH (format_version = 3);
INSERT INTO ${case_db}.t_orders VALUES 1, 2;
INSERT INTO ${case_db}.t_orders VALUES 1, NULL, 3;
INSERT INTO ${case_db}.t_lines VALUES (1, 'a', 10), (3, NULL, NULL);
INSERT INTO ${case_db}.t_lines VALUES (1, 'b', 20), (4, 'd', 0);

-- query 2
SELECT o.k, u.label FROM (VALUES 1, 1, 2, CAST(NULL AS INTEGER)) o(k) LEFT JOIN LATERAL (SELECT r.label FROM (VALUES (1, 'a'), (1, 'b')) r(k, label) WHERE r.k = o.k) u ON TRUE ORDER BY 1, 2;

-- query 3
-- A matched row of NULLs keeps the constant, an unmatched one does not.
SELECT o.k, u.* FROM ${case_db}.t_orders o LEFT JOIN LATERAL (SELECT 7 AS c, r.label, r.v FROM ${case_db}.t_lines r WHERE r.k = o.k) u ON TRUE ORDER BY 1, 3;

-- query 4
SELECT o.k, u.* FROM ${case_db}.t_orders o LEFT JOIN LATERAL (SELECT 7 AS c, r.v FROM ${case_db}.t_lines r WHERE r.k = o.k) u ON u.v > 15 ORDER BY 1, 3;

-- query 5
SELECT o.k, u.* FROM ${case_db}.t_orders o LEFT JOIN LATERAL (SELECT 7 AS c, r.v FROM ${case_db}.t_lines r WHERE r.k = o.k) u ON u.v > 25 ORDER BY 1;

-- query 6
-- @non_trino=Trino does not support this correlated subquery.
SELECT o.k, u.d FROM ${case_db}.t_orders o LEFT JOIN LATERAL (SELECT coalesce(r.v, 5) + o.k AS d FROM ${case_db}.t_lines r WHERE r.k = o.k) u ON TRUE ORDER BY 1, 2;

-- query 7
SELECT o.k, u.n FROM ${case_db}.t_orders o LEFT JOIN LATERAL (SELECT coalesce(o.k, 0) + 1 AS n) u ON TRUE ORDER BY 1;

-- query 8
-- Neither an unmatched row nor a row that WHERE removes is divided by.
-- @non_trino=Trino does not support this correlated subquery.
SELECT o.k, u.d FROM (VALUES 0, 2) o(k) LEFT JOIN LATERAL (SELECT 10 / o.k AS d FROM (VALUES 2) r(k) WHERE r.k = o.k) u ON TRUE ORDER BY 1;

-- query 9
SELECT o.k, u.d FROM (VALUES 1, 2) o(k) LEFT JOIN LATERAL (SELECT 1 / v AS d FROM (VALUES (1, 1), (3, 0)) r(k, v) WHERE r.k = o.k) u ON d > 0 ORDER BY 1;

-- query 10
SELECT o.k, u.label, u.w FROM ${case_db}.t_orders o LEFT JOIN LATERAL (SELECT a.label, b.w FROM ${case_db}.t_lines a JOIN (VALUES (1, 'p'), (2, 'q')) b(k, w) ON a.k = b.k WHERE a.k = o.k) u ON TRUE ORDER BY 1, 2;

-- query 11
SELECT o.k, u.v, u.p FROM ${case_db}.t_orders o, LATERAL (SELECT z.v, w.p FROM ${case_db}.t_lines z LEFT JOIN LATERAL (SELECT r.p FROM (VALUES (10, 'a')) r(v, p) WHERE r.v = z.v) w ON TRUE WHERE z.k = o.k) u ORDER BY 1, 2;

-- query 12
-- The volatile output of a matched row is one value.
SELECT o.k, u.c FROM (VALUES 1, 2) o(k) LEFT JOIN LATERAL (SELECT random() < 2 AS c FROM (VALUES 1) r(k) WHERE r.k = o.k) u ON u.c ORDER BY 1;

-- query 13
-- LATERAL without a left column is the ordinary RIGHT JOIN.
-- @non_trino=Trino joins each left row on its own and repeats the unmatched rows.
SELECT o.k, u.v FROM (VALUES 1, 2) o(k) RIGHT JOIN LATERAL (SELECT r.v FROM ${case_db}.t_lines r) u ON u.v = o.k * 10 ORDER BY 2, 1;

-- query 14
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT o.k, u.v FROM ${case_db}.t_orders o LEFT JOIN LATERAL (SELECT r.v FROM ${case_db}.t_lines r WHERE r.k = o.k UNION ALL SELECT 1) u ON TRUE;
