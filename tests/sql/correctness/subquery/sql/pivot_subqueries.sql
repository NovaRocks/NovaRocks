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
-- 1. An aggregate of PIVOT may hold a subquery in its arguments, FILTER and ORDER BY.
-- 2. The subquery is evaluated on the input rows, once for all pivot values.
-- 3. A subquery beside the aggregate calls is rejected.

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.t_sales (shop VARCHAR, item VARCHAR, n INTEGER) WITH (format_version = 3);
CREATE TABLE ${case_db}.t_items (item VARCHAR, price INTEGER) WITH (format_version = 3);
INSERT INTO ${case_db}.t_sales VALUES ('A', 'x', 1), ('A', 'x', 3), ('A', 'y', 5);
INSERT INTO ${case_db}.t_sales VALUES ('B', 'x', 7), ('B', 'z', 9), ('B', 'y', NULL);
INSERT INTO ${case_db}.t_items VALUES ('x', 10), ('y', 20);

-- query 2
SELECT * FROM ${case_db}.t_sales PIVOT (sum(n * (SELECT max(price) FROM ${case_db}.t_items)) FOR item IN ('x' AS x, 'y' AS y) GROUP BY shop) ORDER BY shop;

-- query 3
-- The subquery reads the row of the input.
SELECT * FROM ${case_db}.t_sales s PIVOT (sum(n * (SELECT price FROM ${case_db}.t_items i WHERE i.item = s.item)) AS cost, count(*) AS c FOR shop IN ('A' AS a, 'B' AS b));

-- query 4
SELECT * FROM ${case_db}.t_sales PIVOT (count(*) FILTER (WHERE item IN (SELECT i.item AS sold FROM ${case_db}.t_items i)) AS known, count(*) FILTER (WHERE item NOT IN (SELECT i.item AS sold FROM ${case_db}.t_items i)) AS other, count(*) AS c FOR shop IN ('A' AS a, 'B' AS b));

-- query 5
SELECT * FROM ${case_db}.t_sales PIVOT (sum(n) FILTER (WHERE EXISTS (SELECT 1 FROM ${case_db}.t_items WHERE price > 15)) AS s, sum(n) FILTER (WHERE EXISTS (SELECT 1 FROM ${case_db}.t_items WHERE price > 25)) AS none FOR item IN ('x' AS x) GROUP BY ROLLUP(shop)) ORDER BY shop;

-- query 6
SELECT * FROM ${case_db}.t_sales PIVOT (array_agg(n ORDER BY n * (SELECT min(-price) FROM ${case_db}.t_items)) FILTER (WHERE n IS NOT NULL) FOR shop IN ('A' AS a, 'B' AS b));

-- query 7
-- The value of IN is NULL for a NULL row, and FILTER leaves such a row out.
SELECT * FROM ${case_db}.t_sales PIVOT (count(*) FILTER (WHERE n + 9 IN (SELECT price FROM ${case_db}.t_items)) AS hit, count(*) FILTER (WHERE n + 9 NOT IN (SELECT price FROM ${case_db}.t_items)) AS miss FOR shop IN ('A' AS a, 'B' AS b));

-- query 8
SELECT * FROM ${case_db}.t_sales PIVOT (sum(CASE WHEN item IN (SELECT item FROM ${case_db}.t_items) THEN n ELSE 0 END) - max(n) AS d FOR shop IN ('A' AS a, 'B' AS b) GROUP BY GROUPING SETS ((item), (), ())) ORDER BY item, a_d;

-- query 9
SELECT p.x, (SELECT count(*) FROM ${case_db}.t_items) AS items FROM ${case_db}.t_sales PIVOT (sum(n) FOR item IN ('x' AS x)) AS p;

-- query 10
-- @expect_error=[query.execution.invalid_data] Data failure (reason 7:316)
SELECT * FROM ${case_db}.t_sales PIVOT (sum(n * (SELECT price FROM ${case_db}.t_items)) FOR item IN ('x' AS x));

-- query 11
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT * FROM ${case_db}.t_sales PIVOT (sum(n) + (SELECT 1) FOR item IN ('x' AS x));

-- query 12
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT * FROM ${case_db}.t_sales PIVOT (sum(n) + IF(EXISTS (SELECT 1), 1) FOR item IN ('x' AS x));
