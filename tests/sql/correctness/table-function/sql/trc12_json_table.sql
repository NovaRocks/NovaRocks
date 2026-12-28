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


-- @order_sensitive=false
-- Test Objective: JSON_TABLE with regular and ordinality columns returns the rows, types and errors of Trino 484.

-- query 1
SELECT n, id, items FROM JSON_TABLE('[{"id":7,"a":[1,2],"b":[3,4,5]},{}]', 'lax $[*]' COLUMNS (n FOR ORDINALITY, id INTEGER PATH 'lax $.id' DEFAULT -1 ON EMPTY, items VARCHAR FORMAT JSON PATH 'lax $.a')) AS jt ORDER BY n;

-- query 2
-- @expect_trino_error=JSON_VALUE_RESULT_ERROR,USER_ERROR
SELECT * FROM JSON_TABLE('["x"]', 'lax $[*]' COLUMNS (a INTEGER PATH 'lax $') ERROR ON ERROR);

-- query 3
SELECT * FROM JSON_TABLE('["x"]', 'lax $[*]' COLUMNS (a INTEGER PATH 'lax $' NULL ON ERROR) ERROR ON ERROR);

-- query 4
SELECT * FROM JSON_TABLE('[1]', 'lax $[*]' COLUMNS (a INTEGER PATH 'lax $.x') ERROR ON ERROR);

-- query 5
SELECT * FROM JSON_TABLE('[1]', 'lax $[*]' COLUMNS (a VARCHAR FORMAT JSON PATH 'lax $.x') ERROR ON ERROR);

-- query 6
SELECT * FROM JSON_TABLE('[1', 'lax $[*]' COLUMNS (a INTEGER PATH 'lax $'));

-- query 7
-- @expect_trino_error=JSON_INPUT_CONVERSION_ERROR,USER_ERROR
SELECT * FROM JSON_TABLE('[1', 'lax $[*]' COLUMNS (a INTEGER PATH 'lax $') ERROR ON ERROR);

-- query 8
-- @expect_trino_error=PATH_EVALUATION_ERROR,USER_ERROR
SELECT * FROM JSON_TABLE('[1]', 'strict $[5]' COLUMNS (a INTEGER PATH 'lax $') ERROR ON ERROR);

-- query 9
SELECT * FROM JSON_TABLE('[1]', 'strict $[5]' COLUMNS (a INTEGER PATH 'lax $') EMPTY ON ERROR);

-- query 10
SELECT * FROM JSON_TABLE(CAST(NULL AS VARCHAR), 'lax $' COLUMNS (a INTEGER PATH 'lax $') ERROR ON ERROR);

-- query 11
SELECT * FROM JSON_TABLE('null', 'lax $' COLUMNS (n FOR ORDINALITY, a INTEGER PATH 'lax $' DEFAULT 5 ON EMPTY));

-- query 12
SELECT * FROM JSON_TABLE('[1,2]', 'lax $[*] ? (@ > $v)' PASSING 1 AS "v" COLUMNS (a INTEGER PATH 'lax $'));

-- query 13
SELECT * FROM JSON_TABLE('[1,2]', 'lax $v' PASSING DATE '2020-01-01' AS "v" COLUMNS (a DATE PATH 'lax $'));

-- query 14
SELECT * FROM JSON_TABLE('[1,2]', 'lax $v' PASSING DATE '2020-01-01' AS "v" COLUMNS (a DATE PATH 'lax $') ERROR ON ERROR);

-- query 15
SELECT * FROM JSON_TABLE('[1,2]', 'lax $v' PASSING DATE '2020-01-01' AS "v" COLUMNS (a VARCHAR PATH 'lax $.type()') ERROR ON ERROR);

-- query 16
SELECT * FROM JSON_TABLE('[1,2]', 'lax $v' PASSING CAST(1.5 AS DECIMAL(3,1)) AS "v" COLUMNS (a VARCHAR PATH 'lax $.type()', b VARCHAR FORMAT JSON PATH 'lax $') ERROR ON ERROR);

-- query 17
SELECT * FROM JSON_TABLE('[1,2]', 'lax $v' PASSING BIGINT '7' AS "v" COLUMNS (a VARCHAR PATH 'lax $.type()', b VARCHAR FORMAT JSON PATH 'lax $') ERROR ON ERROR);

-- query 18
SELECT * FROM JSON_TABLE('{"a":1,"b":[2]}', 'lax $.keyvalue()' COLUMNS (a VARCHAR FORMAT JSON PATH 'lax $', k VARCHAR PATH 'lax $.name'));

-- query 19
SELECT * FROM JSON_TABLE('{"A":1,"a":2,"b c":3}', 'lax $' COLUMNS (a INTEGER, "a" INTEGER, "b c" INTEGER));

-- query 20
-- @expect_trino_error=DUPLICATE_COLUMN_OR_PATH_NAME,USER_ERROR
SELECT * FROM JSON_TABLE('{"A":1,"a":2}', 'lax $' COLUMNS (a INTEGER, A INTEGER));

-- query 21
-- @expect_trino_error=DUPLICATE_COLUMN_OR_PATH_NAME,USER_ERROR
SELECT * FROM JSON_TABLE('{"A":1}', 'lax $' AS a COLUMNS (a INTEGER));

-- query 22
SELECT * FROM JSON_TABLE('{"A":1}', 'lax $' AS "r" COLUMNS (a INTEGER));

-- query 23
-- @expect_trino_error=INVALID_PATH,USER_ERROR
SELECT * FROM JSON_TABLE('[1]', 'lax $' COLUMNS (a INTEGER PATH 'lax $v'));

-- query 24
SELECT * FROM (VALUES 1) t(x) RIGHT JOIN JSON_TABLE('[1,2,3]', 'lax $[4]' COLUMNS(n FOR ORDINALITY, a INTEGER PATH 'lax $')) ON TRUE;

-- query 25
SELECT * FROM (VALUES 1) t(x) FULL JOIN JSON_TABLE('[1,2,3]', 'lax $[4]' COLUMNS(n FOR ORDINALITY, a INTEGER PATH 'lax $' DEFAULT 9 ON EMPTY)) ON TRUE;

-- query 26
SELECT * FROM (SELECT 1 WHERE FALSE) t(x) FULL JOIN JSON_TABLE('[1,2,3]', 'lax $[*]' COLUMNS(a INTEGER PATH 'lax $')) ON TRUE;

-- query 27
-- @expect_trino_error=INVALID_COLUMN_REFERENCE,USER_ERROR
SELECT * FROM (VALUES '[1]') t(x) FULL JOIN JSON_TABLE(x, 'lax $[*]' COLUMNS(a INTEGER PATH 'lax $')) ON TRUE;

-- query 28
-- @expect_trino_error=INVALID_COLUMN_REFERENCE,USER_ERROR
SELECT * FROM (VALUES '[1]') t(x) RIGHT JOIN JSON_TABLE((SELECT x), 'lax $[*]' COLUMNS(a INTEGER PATH 'lax $')) ON TRUE;

-- query 29
-- @expect_trino_error=INVALID_COLUMN_REFERENCE,USER_ERROR
SELECT * FROM (VALUES 1) t(x) RIGHT JOIN JSON_TABLE('[1]', 'lax $[*]' COLUMNS(a INTEGER PATH 'lax $.x' DEFAULT x ON EMPTY)) ON TRUE;

-- query 30
SELECT * FROM (VALUES 1,2) t(x) LEFT JOIN JSON_TABLE('[1]', 'lax $[*]' COLUMNS(a INTEGER PATH 'lax $.x' DEFAULT x ON EMPTY)) ON TRUE ORDER BY 1;

-- query 31
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT * FROM (VALUES 1) t(x) JOIN JSON_TABLE('[1]', 'lax $[*]' COLUMNS(a INTEGER PATH 'lax $')) ON x = a;

-- query 32
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT * FROM (VALUES 1) t(x) JOIN JSON_TABLE('[1]', 'lax $[*]' COLUMNS(a INTEGER PATH 'lax $')) USING (x);

-- query 33
SELECT a, b FROM (SELECT '[ [1,2,3], [4,5,6] ]') t(json_col), JSON_TABLE((SELECT json_col), 'lax $[$index]' PASSING (SELECT 0) AS "index" COLUMNS (a BIGINT PATH 'lax $[-42]' DEFAULT -42 ON EMPTY, b BIGINT PATH 'strict $[42]' DEFAULT 42 ON ERROR));

-- query 34
-- @expect_trino_error=UNSUPPORTED_SUBQUERY,USER_ERROR
SELECT * FROM JSON_TABLE('[1]', 'lax $' COLUMNS (a INTEGER PATH 'lax $.x' DEFAULT (SELECT 1) ON EMPTY));

-- query 35
SELECT * FROM JSON_TABLE((SELECT '[7]'), 'lax $[*]' COLUMNS (x INTEGER PATH 'lax $'));

-- query 36
SELECT * FROM JSON_TABLE((SELECT '[7]' WHERE FALSE), 'lax $[*]' COLUMNS (x INTEGER PATH 'lax $'));

-- query 37
-- The engine reports every scalar subquery with several rows this way.
-- @expect_sql_code=query.execution.invalid_data
-- @expect_error=Data failure (reason 7:316)
SELECT * FROM (VALUES 1) t(z) LEFT JOIN JSON_TABLE((VALUES '[7]','[8]'), 'lax $[*]' COLUMNS (x INTEGER PATH 'lax $')) ON TRUE;

-- query 38
SELECT * FROM JSON_TABLE('[1]', 'lax $[*]' COLUMNS (a INTEGER PATH 'lax $.x' DEFAULT 1/0 ON EMPTY));

-- query 39
SELECT * FROM JSON_TABLE('[1]', 'lax $[*]' COLUMNS (a INTEGER PATH 'lax $' DEFAULT 1/0 ON EMPTY));

-- query 40
SELECT * FROM JSON_TABLE('[1]', 'lax $[*]' COLUMNS (a INTEGER PATH 'lax $.x' DEFAULT 1/0 ON EMPTY DEFAULT 3 ON ERROR));

-- query 41
-- @expect_trino_error=EXPRESSION_NOT_SCALAR,USER_ERROR
SELECT * FROM JSON_TABLE(max('[1]'), 'lax $[*]' COLUMNS (a INTEGER PATH 'lax $'));

-- query 42
-- @expect_trino_error=EXPRESSION_NOT_SCALAR,USER_ERROR
SELECT * FROM JSON_TABLE('[1]', 'lax $[*]' COLUMNS (a INTEGER PATH 'lax $' DEFAULT max(1) ON EMPTY));

-- query 43
-- @expect_trino_error=MISMATCHED_COLUMN_ALIASES,USER_ERROR
SELECT * FROM JSON_TABLE('[1]', 'lax $[*]' COLUMNS (a INTEGER PATH 'lax $')) AS t(b, c);

-- query 44
SELECT t.b FROM JSON_TABLE('[1]', 'lax $[*]' COLUMNS (a INTEGER PATH 'lax $')) AS t(b);

-- query 45
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT * FROM JSON_TABLE('[1]', 'lax $[*]' COLUMNS (a INTEGER PATH 'lax $', b ARRAY(INTEGER) PATH 'lax $'));

-- query 46
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT * FROM JSON_TABLE('[1]', 'lax $[*]' COLUMNS (b INTEGER FORMAT JSON PATH 'lax $'));

-- query 47
SELECT * FROM JSON_TABLE('["a",[1,2],{"k":1}]', 'lax $[*]' COLUMNS (a VARCHAR FORMAT JSON PATH 'lax $' OMIT QUOTES ON SCALAR STRING, b VARCHAR FORMAT JSON PATH 'lax $[*]' WITH UNCONDITIONAL ARRAY WRAPPER, d VARCHAR FORMAT JSON PATH 'lax $.zz' EMPTY ARRAY ON EMPTY, e CHAR(3) FORMAT JSON PATH 'lax $'));

-- query 48
SELECT * FROM JSON_TABLE(X'5B315D' FORMAT JSON ENCODING UTF8, 'lax $[*]' COLUMNS (a INTEGER PATH 'lax $'));

-- query 49
SELECT * FROM JSON_TABLE(JSON '[1,"a"]' , 'lax $[*]' COLUMNS (a VARCHAR PATH 'lax $'));

-- query 50
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT * FROM JSON_TABLE(123, 'lax $[*]' COLUMNS (a VARCHAR PATH 'lax $'));

-- query 51
SELECT * FROM (VALUES 1) t(x), JSON_TABLE('[1,2]', 'lax $[*]' COLUMNS (a INTEGER PATH 'lax $')) WHERE a > 1;

-- query 52
SELECT to_hex(a) FROM JSON_TABLE('["a"]', 'lax $[*]' COLUMNS (a VARBINARY FORMAT JSON ENCODING UTF16 PATH 'lax $'));
