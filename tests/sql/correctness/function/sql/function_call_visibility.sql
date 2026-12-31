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

-- Hidden scalars stay private. Unknown calls check ordinary arguments before
-- reporting the missing function, without resolving an untyped lambda body.
-- A name keeps its function when it takes quotes, another case or the prefix
-- system.builtin. Quoted syntax words are ordinary names.

-- query 1
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
-- @statement_stats=nodes=0
SELECT assert_true(TRUE);

-- query 2
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
-- @statement_stats=nodes=0
SELECT assert_true(FALSE, 'internal check');

-- query 3
-- @non_trino=Trino refuses this with FUNCTION_NOT_FOUND.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
-- @statement_stats=nodes=0
SELECT assert_true(TRUE) OVER ();

-- query 4
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
-- @statement_stats=nodes=0
SELECT assert_true(missing_col, x -> x);

-- query 5
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
-- @statement_stats=nodes=0
SELECT not_registered(missing_col, x -> x);

-- query 6
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
-- @statement_stats=nodes=0
SELECT not_registered(ARRAY[1], x -> missing_body);

-- query 7
SELECT "substr"('abcd', 2, 2) AS a, "concat"('a', 'b') AS b,
       "date_trunc"('month', DATE '2024-05-17') AS c, "ABS"(-1) AS d,
       system.builtin.abs(-1) AS e, system.builtin."abs"(-1) AS f,
       "system"."builtin"."abs"(-1) AS g, "System"."Builtin"."Abs"(-1) AS h;

-- query 8
SELECT "trim"('  a ') AS a, "normalize"('a', 'NFC') AS b, NORMALIZE('a', NFC) AS c,
       "format"('%s', 1) AS d, "substring"('abc', 2) AS e, "map"() AS f,
       "current_date"() = current_date AS g, "now"() = now() AS h;

-- query 9
SELECT "if"(true, 1, 2) AS a, "nullif"(1, 1) AS b, "coalesce"(NULL, 3) AS c, "try"(1 / 0) AS d;

-- query 10
SELECT "Sum"("x") FROM (VALUES 1, 2) t(x);

-- query 11
SELECT "SUM"(x) AS a, system.builtin."sum"(x) AS b, "System"."Builtin"."Count"(*) AS c,
       "count"(DISTINCT x) AS d, "sum"(x) FILTER (WHERE x > 1) AS e,
       "array_agg"(x ORDER BY x DESC) AS f, "every"(x > 0) AS g, system.builtin.every(x > 1) AS h
FROM (VALUES 1, 2, 2) t(x);

-- query 12
SELECT x, "rank"() OVER (ORDER BY x) AS a, "Sum"(x) OVER (ORDER BY x) AS b,
       system.builtin.row_number() OVER (ORDER BY x) AS c, "lag"(x) OVER (ORDER BY x) AS d
FROM (VALUES 1, 2, 3) t(x);

-- query 13
SELECT LISTAGG(x, ',') WITHIN GROUP (ORDER BY x) AS a,
       "ListAgg"(x, ',', true, '...', false ORDER BY x DESC) AS b
FROM (VALUES 'a', 'b') t(x);

-- query 14
SELECT a.n, b.n AS m
FROM TABLE("sequence"(1, 2)) a(n)
JOIN TABLE("system"."builtin"."sequence"(1, 2)) b(n) ON a.n = b.n;

-- query 15
SELECT * FROM (VALUES 2, 3) t(x)
MATCH_RECOGNIZE (
  ORDER BY x
  MEASURES "Count"(A.*) AS n, FINAL "sum"(A.x) AS s, system.builtin.count(A.*) AS m
  ALL ROWS PER MATCH PATTERN (A+) DEFINE A AS "sum"(x) < 9
);

-- query 16
-- @skip_result_check=true
CREATE TABLE ${case_db}.quoted_values (id BIGINT, name VARCHAR, attrs MAP(VARCHAR, INTEGER));
INSERT INTO ${case_db}.quoted_values VALUES
  ROW("abs"(-1), "Upper"('a'), "map"(ARRAY['k'], ARRAY[1])),
  ROW(system.builtin.abs(-2), system.builtin."upper"('b'), system.builtin.map(ARRAY['k'], ARRAY[2]));

-- query 17
SELECT id, name, attrs FROM ${case_db}.quoted_values;

-- query 18
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
-- @statement_stats=nodes=0
SELECT "row"(1, 2);

-- query 19
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
-- @statement_stats=nodes=0
SELECT "grouping"(x) FROM (VALUES 1) t(x) GROUP BY ROLLUP (x);

-- query 20
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
-- @statement_stats=nodes=0
SELECT transform(ARRAY[1], v -> "grouping"(v));

-- query 21
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
-- @statement_stats=nodes=0
SELECT "extract"(1);

-- query 22
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
-- @statement_stats=nodes=0
SELECT "json_value"('{}', 'lax $');

-- query 23
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
-- @statement_stats=nodes=0
SELECT "json_exists"('{}', 'lax $');

-- query 24
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
-- @statement_stats=nodes=0
SELECT "json_query"('{}', 'lax $');

-- query 25
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
-- @statement_stats=nodes=0
SELECT "exists"(1);

-- query 26
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
-- @statement_stats=nodes=0
SELECT "position"('a', 'b');

-- query 27
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
-- @statement_stats=nodes=0
SELECT "array"(1);

-- query 28
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
-- @statement_stats=nodes=0
SELECT "listagg"(x, ',') FROM (VALUES 'a') t(x);

-- query 29
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
-- @statement_stats=nodes=0
SELECT "system.builtin.abs"(-1);

-- query 30
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
-- @statement_stats=nodes=0
SELECT nope.builtin.abs(-1);

-- query 31
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
-- @statement_stats=nodes=0
SELECT builtin.abs(-1);

-- query 32
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
-- @statement_stats=nodes=0
SELECT system.builtin.if(true, 1, 2);

-- query 33
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
-- @statement_stats=nodes=0
SELECT system.builtin.coalesce(1, 2);

-- query 34
-- @non_trino=Trino lets a statement call its internal functions.
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
-- @statement_stats=nodes=0
SELECT "$overlay"('abc', 'x', 2);

-- query 35
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
-- @statement_stats=nodes=0
SELECT * FROM (VALUES 1) t(x)
MATCH_RECOGNIZE (MEASURES "first"(A.x) AS n PATTERN (A) DEFINE A AS true);

-- query 36
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
SELECT "cast"('1' AS integer);

-- query 37
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
SELECT "listagg"(x, ',') WITHIN GROUP (ORDER BY x) FROM (VALUES 'a') t(x);

-- query 38
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.quoted_values;
