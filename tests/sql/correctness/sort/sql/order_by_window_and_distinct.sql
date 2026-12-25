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
-- A window in ORDER BY runs above the SELECT list and may read output columns.
-- SELECT DISTINCT sorts only by its items, compared by the columns they read.

-- query 1
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.t;
CREATE TABLE ${case_db}.t (a INT, k INT, v INT) WITH (format_version = 3);
INSERT INTO ${case_db}.t VALUES ROW(1, 1, 5), ROW(2, 1, 1), ROW(3, 2, 4), ROW(4, 3, 2);

-- query 2
SELECT -a AS a FROM ${case_db}.t t ORDER BY row_number() OVER (ORDER BY a);

-- query 3
SELECT -a AS b FROM ${case_db}.t t ORDER BY row_number() OVER (ORDER BY v);

-- query 4
-- The window sorts by an output column and partitions by a column of FROM.
SELECT -a AS b FROM ${case_db}.t t ORDER BY row_number() OVER (PARTITION BY k ORDER BY b), b;

-- query 5
-- Running sums over b are -4, -7, -9 and -10.
SELECT -a AS b FROM ${case_db}.t t ORDER BY sum(b) OVER (ORDER BY b);

-- query 6
SELECT k, sum(v) AS s FROM ${case_db}.t t GROUP BY k ORDER BY row_number() OVER (ORDER BY sum(v));

-- query 7
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
SELECT k, sum(v) AS v FROM ${case_db}.t t GROUP BY k ORDER BY row_number() OVER (ORDER BY sum(v));

-- query 8
-- Both windows read t.v.
SELECT a, row_number() OVER (ORDER BY v) AS n FROM ${case_db}.t t ORDER BY row_number() OVER (ORDER BY v) DESC;

-- query 9
-- The key orders its window by the output column.
SELECT -a AS a, row_number() OVER (ORDER BY a) AS n FROM ${case_db}.t t ORDER BY row_number() OVER (ORDER BY a);

-- query 10
SELECT DISTINCT a + 1 AS b FROM ${case_db}.t t ORDER BY a + 1 DESC;

-- query 11
SELECT DISTINCT k, k + 1 AS p FROM ${case_db}.t t ORDER BY p DESC;

-- query 12
-- @expect_trino_error=EXPRESSION_NOT_IN_DISTINCT,USER_ERROR
SELECT DISTINCT k, k + 1 AS p FROM ${case_db}.t t ORDER BY k + 1;

-- query 13
-- @expect_trino_error=EXPRESSION_NOT_IN_DISTINCT,USER_ERROR
SELECT DISTINCT k FROM ${case_db}.t t ORDER BY v;

-- query 14
SELECT DISTINCT CAST(k AS varchar) AS s FROM ${case_db}.t t ORDER BY CAST(k AS varchar) DESC;

-- query 15
SELECT DISTINCT transform(ARRAY[k], x -> x + 1) AS l FROM ${case_db}.t t ORDER BY transform(ARRAY[k], x -> x + 1) DESC;

-- query 16
SELECT DISTINCT (SELECT max(s.a) FROM ${case_db}.t s WHERE s.k = t.k) AS m FROM ${case_db}.t t ORDER BY (SELECT max(s.a) FROM ${case_db}.t s WHERE s.k = t.k) DESC;

-- query 17
-- @expect_trino_error=EXPRESSION_NOT_IN_DISTINCT,USER_ERROR
SELECT DISTINCT random() AS r FROM ${case_db}.t t ORDER BY random();
