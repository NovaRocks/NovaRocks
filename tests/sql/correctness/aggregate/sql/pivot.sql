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
-- 1. PIVOT makes one output column per value, and each reads only its own rows.
-- 2. Column names come from the aliases or from the text of the value.
-- 3. The written shape is checked with the errors of Trino.

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.t_sales (region VARCHAR, item VARCHAR, day INTEGER, n INTEGER, price DECIMAL(10, 2)) WITH (format_version = 3);
INSERT INTO ${case_db}.t_sales VALUES ('A', 'x', 1, 2, DECIMAL '1.50'), ('A', 'x', 2, 3, DECIMAL '2.50');
INSERT INTO ${case_db}.t_sales VALUES ('A', 'y', 1, 7, DECIMAL '4.00'), ('B', 'x', 1, 4, NULL);
INSERT INTO ${case_db}.t_sales VALUES ('B', NULL, 1, 9, DECIMAL '9.00'), (NULL, 'y', 2, NULL, DECIMAL '5.00');

-- query 2
SELECT * FROM ${case_db}.t_sales PIVOT (sum(n) FOR item IN ('x', 'y') GROUP BY region) ORDER BY region;

-- query 3
SELECT * FROM (VALUES ('A',1,5), ('B',NULL,8)) AS t("r",m,v) PIVOT (sum(v) AS "total" FOR m IN (1 AS "jan", 2 AS "feb", NULL AS "miss") GROUP BY "r") ORDER BY "r";

-- query 4
-- An empty cell counts zero rows.
SELECT * FROM (VALUES ('A',1,5), ('B',NULL,8)) AS t(r,m,v) PIVOT (count(*) FOR m IN (1 AS jan, 2 AS feb, NULL AS miss) GROUP BY r) ORDER BY r;

-- query 5
-- Without GROUP BY there is always one row.
SELECT * FROM ${case_db}.t_sales PIVOT (count(n) FOR item IN ('x' AS x, 'y' AS y));

-- query 6
SELECT * FROM (SELECT * FROM ${case_db}.t_sales WHERE n > 100) PIVOT (count(n) FOR item IN ('x' AS x));

-- query 7
SELECT count(*) FROM (SELECT * FROM ${case_db}.t_sales WHERE n > 100) PIVOT (count(n) FOR item IN ('x' AS x) GROUP BY region);

-- query 8
-- The keys may be expressions, which have no name of their own.
SELECT * FROM ${case_db}.t_sales s PIVOT (sum(n) FOR s.item IN ('x' AS x, 'y' AS y) GROUP BY day % 2, coalesce(region, '-')) AS p(odd, region, x, y) ORDER BY odd, region;

-- query 9
-- Equal values make separate columns, and values may use another numeric type.
SELECT * FROM ${case_db}.t_sales PIVOT (max(price) FOR day IN (1 AS one, BIGINT '1' AS again, 2.0 AS two) GROUP BY region) ORDER BY region;

-- query 10
-- A name comes from the written value.
SELECT * FROM ${case_db}.t_sales PIVOT (sum(n) FOR day IN (1, -2, 1 + 1, CAST('2' AS INTEGER), abs(-1), 1.5, 1E0, NULL));

-- query 11
SELECT * FROM ${case_db}.t_sales PIVOT (count(*) FOR item IN ('x', upper('x'), 'a' || 'b', IF(true, 'y'), CASE WHEN 1 = 2 THEN 'x' ELSE 'y' END));

-- query 12
SELECT * FROM (VALUES (DATE '2024-01-01', 1), (DATE '2024-02-01', 2)) t(d, v) PIVOT (sum(v) FOR d IN (DATE '2024-01-01', DATE '2024-01-01' + INTERVAL '1' MONTH));

-- query 13
SELECT * FROM (VALUES (true, 1), (false, 2)) t(b, v) PIVOT (sum(v) AS s FOR b IN (true, false, NOT true));

-- query 14
SELECT * FROM (VALUES (ARRAY[1, 2], 1), (ARRAY[3], 2)) t(a, v) PIVOT (sum(v) FOR a IN (ARRAY[1, 2], ARRAY[3]));

-- query 15
-- An alias renames the relation, and a column list renames its columns.
SELECT p.k, p.x + 1 FROM ${case_db}.t_sales PIVOT (sum(n) FOR item IN ('x') GROUP BY region) AS p(k, x) ORDER BY k;

-- query 16
SELECT s.region, x, s.n FROM ${case_db}.t_sales s JOIN ${case_db}.t_sales PIVOT (sum(n) FOR item IN ('x' AS x) GROUP BY region) p ON s.region = p.region ORDER BY 1, 3;

-- query 17
-- Two pivots nest through a subquery.
SELECT * FROM (SELECT * FROM ${case_db}.t_sales PIVOT (sum(n) FOR item IN ('x' AS x) GROUP BY region)) PIVOT (max(x) FOR region IN ('A' AS a, 'B' AS b));

-- query 18
-- DISTINCT and ORDER BY apply inside each cell.
SELECT * FROM ${case_db}.t_sales PIVOT (array_agg(DISTINCT day ORDER BY day DESC) FOR item IN ('x' AS x, 'y' AS y));

-- query 19
WITH w AS (SELECT region, item, n FROM ${case_db}.t_sales) SELECT x FROM w PIVOT (min(n) FOR item IN ('x' AS x) GROUP BY region) WHERE x IS NOT NULL ORDER BY x;

-- query 20
-- A repeated key repeats its column.
SELECT * FROM ${case_db}.t_sales PIVOT (sum(n) FOR item IN ('x' AS x) GROUP BY region, region) ORDER BY 1;

-- query 21
-- A volatile input has one value per row, whichever columns read it.
SELECT a = b FROM (VALUES 1, 1, 1) t(k) PIVOT (sum(random()) FOR k IN (1 AS a, 1 AS b));

-- query 22
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
SELECT * FROM ${case_db}.t_sales PIVOT (sum(n) FOR item IN (('x', 'y')));

-- query 23
-- @expect_trino_error=MISSING_COLUMN_ALIASES,USER_ERROR
SELECT * FROM ${case_db}.t_sales PIVOT (sum(n) AS s, count(*) FOR item IN ('x'));

-- query 24
-- @expect_trino_error=EXPRESSION_NOT_CONSTANT,USER_ERROR
SELECT * FROM ${case_db}.t_sales PIVOT (sum(n) FOR item IN (region));

-- query 25
-- @expect_trino_error=EXPRESSION_NOT_CONSTANT,USER_ERROR
SELECT * FROM ${case_db}.t_sales PIVOT (sum(n) FOR item IN ((SELECT 'x')));

-- query 26
-- @expect_trino_error=EXPRESSION_NOT_CONSTANT,USER_ERROR
SELECT * FROM (VALUES 1E0) t(d) PIVOT (sum(d) FOR d IN (random()));

-- query 27
-- @expect_trino_error=EXPRESSION_NOT_SCALAR,USER_ERROR
SELECT * FROM ${case_db}.t_sales PIVOT (sum(n) FOR day IN (count(*)));

-- query 28
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT * FROM ${case_db}.t_sales PIVOT (sum(n) FOR day IN ('x'));

-- query 29
-- @expect_trino_error=EXPRESSION_NOT_AGGREGATE,USER_ERROR
SELECT * FROM ${case_db}.t_sales PIVOT (n FOR item IN ('x'));

-- query 30
-- @expect_trino_error=NESTED_WINDOW,USER_ERROR
SELECT * FROM ${case_db}.t_sales PIVOT (sum(sum(n) OVER ()) FOR item IN ('x'));

-- query 31
-- @expect_trino_error=INVALID_COLUMN_REFERENCE,USER_ERROR
SELECT * FROM ${case_db}.t_sales PIVOT (sum(n) FOR item IN ('x') GROUP BY 1);

-- query 32
-- @expect_trino_error=EXPRESSION_NOT_SCALAR,USER_ERROR
SELECT * FROM ${case_db}.t_sales PIVOT (sum(n) FOR item IN ('x') GROUP BY count(*));

-- query 33
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT * FROM ${case_db}.t_sales PIVOT (sum(n) FOR item IN ('x') GROUP BY AUTO);

-- query 34
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT * FROM ${case_db}.t_sales PIVOT (grouping(region) FOR item IN ('x') GROUP BY region);

-- query 35
-- The rows of the input are no longer visible.
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
SELECT n FROM ${case_db}.t_sales PIVOT (sum(n) FOR item IN ('x') GROUP BY region);

-- query 36
-- @expect_trino_error=AMBIGUOUS_NAME,USER_ERROR
SELECT x FROM ${case_db}.t_sales PIVOT (sum(n) FOR item IN ('x' AS x, 'y' AS x));

-- query 37
-- The clause names a column, not an expression.
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
SELECT * FROM ${case_db}.t_sales PIVOT (sum(n) FOR upper(item) IN ('X'));

-- query 38
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT * FROM ${case_db}.t_sales PIVOT (sum(n) FOR day IN (1 / 0));
