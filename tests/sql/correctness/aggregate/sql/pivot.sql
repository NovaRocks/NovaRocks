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
-- 4. Tuples, several aggregations and grouping sets keep every call apart.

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

-- query 39
-- Each call keeps its own FILTER, and a subtotal reads the original rows.
SELECT * FROM (VALUES ('A','N',1,5), ('A','N',1,-2), ('B','S',1,7)) AS t("shop",r,m,v) PIVOT (sum(v) - max(v) AS "rest", count(*) FILTER (WHERE v > 0) AS "pos" FOR (r,m) IN (('N',1) AS "n", ('S',1) AS "s") GROUP BY ROLLUP("shop")) ORDER BY "shop";

-- query 40
-- A tuple matches when every column does. NULL matches nothing.
SELECT * FROM ${case_db}.t_sales PIVOT (sum(n) FOR (item, day) IN (('x', 1), ('x', 2), ('y', 1) AS y1, (NULL, 1), ('x', NULL)) GROUP BY region) ORDER BY region;

-- query 41
SELECT * FROM ${case_db}.t_sales PIVOT (sum(n) AS s, max(price) AS p, count(*) AS c FOR item IN ('x' AS x, 'y' AS y) GROUP BY region) ORDER BY region;

-- query 42
-- A column that is both a key and a pivot column still selects its rows in a subtotal.
SELECT * FROM ${case_db}.t_sales PIVOT (count(*) AS c FOR (region, item) IN (('A', 'x') AS ax, ('B', 'x') AS bx) GROUP BY ROLLUP(region)) ORDER BY region, ax_c, bx_c;

-- query 43
SELECT * FROM ${case_db}.t_sales PIVOT (sum(n) FOR item IN ('x' AS x, 'y' AS y) GROUP BY CUBE(region, day)) ORDER BY 1, 2, 3, 4;

-- query 44
-- Every written set makes its groups, and a repeated one makes them again.
SELECT * FROM ${case_db}.t_sales PIVOT (sum(n) FOR item IN ('x' AS x) GROUP BY GROUPING SETS ((region), (), ())) ORDER BY 1, 2;

-- query 45
SELECT * FROM ${case_db}.t_sales PIVOT (sum(n) FOR item IN ('x' AS x) GROUP BY DISTINCT GROUPING SETS ((region), (), ())) ORDER BY 1, 2;

-- query 46
-- Plain keys combine with sets, and each written key is one column.
SELECT * FROM ${case_db}.t_sales PIVOT (sum(n) FOR item IN ('x' AS x) GROUP BY day % 2, GROUPING SETS ((region, day), (region))) AS p(odd, r1, day, r2, x) ORDER BY 1, 2, 3, 4, 5;

-- query 47
SELECT * FROM (SELECT * FROM ${case_db}.t_sales WHERE n > 100) PIVOT (sum(n) FOR item IN ('x' AS x) GROUP BY ());

-- query 48
-- An empty input still has the rows of its empty sets.
SELECT * FROM (SELECT * FROM ${case_db}.t_sales WHERE n > 100) PIVOT (array_agg(DISTINCT n) AS a, count(*) AS c FOR item IN ('x' AS x, 'y' AS y) GROUP BY GROUPING SETS ((region), (), ()));

-- query 49
-- DISTINCT collects a NULL input, which differs from an empty cell.
SELECT * FROM (SELECT * FROM ${case_db}.t_sales WHERE n IS NULL) PIVOT (array_agg(DISTINCT n) AS a, count(*) AS c FOR day IN (2 AS two, 1 AS one) GROUP BY GROUPING SETS ((item), (), ())) ORDER BY item;

-- query 50
SELECT * FROM ${case_db}.t_sales PIVOT (sum(DISTINCT n) FILTER (WHERE price > 2) AS s, array_agg(item ORDER BY item DESC) FILTER (WHERE n < 9) AS i FOR day IN (1 AS one, 2 AS two) GROUP BY ROLLUP(region)) ORDER BY region, one_s;

-- query 51
-- A slot may read a key.
SELECT * FROM (VALUES (1, 1, 10), (1, 2, 20), (2, 1, 30)) t(g, k, v) PIVOT (sum(v) + g AS s, count(*) * 2 AS c FOR k IN (1 AS a, 2 AS b) GROUP BY g) ORDER BY g;

-- query 52
SELECT * FROM (VALUES (1, 1, 10), (1, 2, 20), (2, 1, 30)) t(g, k, v) PIVOT (sum(v) + g AS s FOR k IN (1 AS a) GROUP BY ROLLUP(g)) ORDER BY g;

-- query 53
-- The outer pivot reads the columns of the inner one.
SELECT * FROM (SELECT * FROM ${case_db}.t_sales PIVOT (sum(n) AS s, count(*) AS c FOR item IN ('x' AS x) GROUP BY ROLLUP(region))) PIVOT (max(x_s) AS s, max(x_c) AS c FOR region IN ('A' AS a, 'B' AS b));

-- query 54
-- The copies of a call read one volatile input.
SELECT a_d, a_s = b_s FROM (VALUES 1, 1, 1) t(k) PIVOT (sum(k) - sum(k) AS d, sum(random()) AS s FOR (k, k) IN ((1, 1) AS a, (1, 1) AS b));

-- query 55
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
SELECT * FROM ${case_db}.t_sales PIVOT (sum(n) FOR (item, day) IN (('x', 1), ('x')));

-- query 56
-- @expect_trino_error=EXPRESSION_NOT_CONSTANT,USER_ERROR
SELECT * FROM (VALUES (1,2)) t(k,m) PIVOT (count(*) FOR (k,m) IN ((1,2),(1,m)) GROUP BY 1);

-- query 57
-- @expect_trino_error=INVALID_COLUMN_REFERENCE,USER_ERROR
SELECT * FROM (VALUES (1,2)) t(k,m) PIVOT (sum(missing) FOR (k,m) IN ((1,2),(1,3)) GROUP BY 1);

-- query 58
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT * FROM ${case_db}.t_sales PIVOT (sum(n) + grouping(region) FOR item IN ('x') GROUP BY ROLLUP(region));

-- query 59
-- @expect_trino_error=TOO_MANY_GROUPING_SETS,USER_ERROR
SELECT * FROM ${case_db}.t_sales PIVOT (sum(n) FOR item IN ('x') GROUP BY DISTINCT CUBE(day, day, day, day, day, day, day, day, day, day, day, day));

-- query 60
-- @expect_trino_error=AMBIGUOUS_NAME,USER_ERROR
SELECT region FROM ${case_db}.t_sales PIVOT (sum(n) FOR item IN ('x') GROUP BY GROUPING SETS ((region, day), (region)));
