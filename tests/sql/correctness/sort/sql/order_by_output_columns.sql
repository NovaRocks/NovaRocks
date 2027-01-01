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
-- A name in ORDER BY reads an output column first and a column of FROM second.
-- Aggregates and grouping() run before the SELECT list, so they cannot read an
-- output column. A name that several output columns share is ambiguous, unless
-- nothing in the sort key reads it.

-- query 1
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.t;
CREATE TABLE ${case_db}.t (a INT, k INT, v INT) WITH (format_version = 3);
INSERT INTO ${case_db}.t VALUES ROW(1, 1, 5), ROW(2, 1, 1), ROW(3, 2, 4), ROW(NULL, 3, 2);

-- query 2
-- The key is the negated output column.
SELECT -a AS a FROM ${case_db}.t t ORDER BY -a;

-- query 3
SELECT -a AS a, a + 1 AS k FROM ${case_db}.t t ORDER BY a + 1;

-- query 4
SELECT -a AS a FROM ${case_db}.t t ORDER BY -t.a;

-- query 5
SELECT a + 1 AS b FROM ${case_db}.t t ORDER BY b;

-- query 6
SELECT a + 1 AS b FROM ${case_db}.t t ORDER BY b * -2;

-- query 7
SELECT -a AS b, v FROM ${case_db}.t t ORDER BY 1;

-- query 8
-- One output column and one column of FROM.
SELECT -a AS b FROM ${case_db}.t t ORDER BY b + v * 3;

-- query 9
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
SELECT k, sum(v) AS v FROM ${case_db}.t t GROUP BY k ORDER BY sum(v);

-- query 10
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
SELECT k, max(k) AS m FROM ${case_db}.t t GROUP BY k ORDER BY max(k);

-- query 11
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
SELECT k, sum(v) AS s FROM ${case_db}.t t GROUP BY k ORDER BY sum(v) FILTER (WHERE k > 0);

-- query 12
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
SELECT k, count(*) AS n FROM ${case_db}.t t GROUP BY k ORDER BY array_agg(v ORDER BY k);

-- query 13
SELECT k, sum(v) AS v FROM ${case_db}.t t GROUP BY k ORDER BY v;

-- query 14
SELECT k, sum(v) AS v FROM ${case_db}.t t GROUP BY k ORDER BY 2 DESC;

-- query 15
SELECT k, sum(v) AS v FROM ${case_db}.t t GROUP BY k ORDER BY sum(t.v);

-- query 16
SELECT k, sum(v) AS s FROM ${case_db}.t t GROUP BY k ORDER BY sum(v) DESC;

-- query 17
-- An output column and an aggregate that is not in the SELECT list.
SELECT -k AS n FROM ${case_db}.t t GROUP BY k ORDER BY n + max(v) * 10;

-- query 18
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
SELECT k FROM ${case_db}.t t GROUP BY k ORDER BY grouping(k);

-- query 19
SELECT k, sum(v) AS s FROM ${case_db}.t t GROUP BY ROLLUP (k) ORDER BY grouping(t.k) DESC, k;

-- query 20
SELECT count(*) AS n, min(r) >= 0E0 AND max(r) < 1E0 AS in_range FROM (SELECT random() AS r FROM ${case_db}.t t ORDER BY random() LIMIT 3) s;

-- query 21
SELECT k FROM ${case_db}.t t UNION SELECT a FROM ${case_db}.t t ORDER BY -k NULLS FIRST;

-- query 22
-- @expect_trino_error=AMBIGUOUS_NAME,USER_ERROR
SELECT *, a FROM ${case_db}.t t ORDER BY a;

-- query 23
-- Names differ only in case.
-- @expect_trino_error=AMBIGUOUS_NAME,USER_ERROR
SELECT a AS x, k AS X FROM ${case_db}.t t ORDER BY x;

-- query 24
-- The names of a set operation come from its first input.
-- @expect_trino_error=AMBIGUOUS_NAME,USER_ERROR
SELECT 1 AS x, 2 AS x UNION ALL SELECT 3, 4 ORDER BY x;

-- query 25
-- @expect_trino_error=AMBIGUOUS_NAME,USER_ERROR
SELECT a, a FROM ${case_db}.t t ORDER BY a + 1;

-- query 26
-- @expect_trino_error=AMBIGUOUS_NAME,USER_ERROR
SELECT a, a FROM ${case_db}.t t ORDER BY abs(a);

-- query 27
-- A window in the ORDER BY clause reads output columns like the rest of the key.
-- @expect_trino_error=AMBIGUOUS_NAME,USER_ERROR
SELECT a, a FROM ${case_db}.t t ORDER BY rank() OVER (ORDER BY a);

-- query 28
-- @expect_trino_error=AMBIGUOUS_NAME,USER_ERROR
SELECT k, k FROM ${case_db}.t t GROUP BY k ORDER BY sum(k);

-- query 29
-- @expect_trino_error=AMBIGUOUS_NAME,USER_ERROR
SELECT k, k FROM ${case_db}.t t GROUP BY k ORDER BY grouping(k);

-- query 30
-- A subquery reads the names of the enclosing sort key.
-- @expect_trino_error=AMBIGUOUS_NAME,USER_ERROR
SELECT a, a FROM ${case_db}.t t ORDER BY (SELECT max(y) FROM (VALUES 1, 2) u(y) WHERE y <= a);

-- query 31
-- @expect_trino_error=AMBIGUOUS_NAME,USER_ERROR
SELECT DISTINCT a, a FROM ${case_db}.t t ORDER BY a;

-- query 32
-- Two relations of FROM, one output name.
-- @expect_trino_error=AMBIGUOUS_NAME,USER_ERROR
SELECT l.k, r.k FROM ${case_db}.t l JOIN ${case_db}.t r ON l.a = r.a ORDER BY k;

-- query 33
-- @expect_trino_error=AMBIGUOUS_NAME,USER_ERROR
(SELECT a, a FROM ${case_db}.t t) ORDER BY a;

-- query 34
-- A qualified name, a position and a name without a duplicate stay clear.
SELECT a, a FROM ${case_db}.t t ORDER BY t.a DESC;

-- query 35
SELECT a, a FROM ${case_db}.t t ORDER BY 2 DESC;

-- query 36
SELECT a, a, v FROM ${case_db}.t t ORDER BY v;

-- query 37
-- A window in the SELECT list and an ordered aggregate read the input only.
SELECT k, k, rank() OVER (ORDER BY k) AS r, array_agg(k ORDER BY k) AS l FROM ${case_db}.t t GROUP BY k ORDER BY 1;

-- query 38
-- A named window belongs to the SELECT, not to the ORDER BY clause.
SELECT a, a FROM ${case_db}.t t WINDOW w AS (ORDER BY a DESC) ORDER BY rank() OVER w;

-- query 39
-- The lambda parameter hides the output columns.
SELECT a, a FROM ${case_db}.t t ORDER BY transform(ARRAY[1], a -> a), 1 DESC;
