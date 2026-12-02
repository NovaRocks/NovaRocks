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

-- query 1
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
SELECT JSON_EXISTS('{}', '$' ERROR ON ERROR);

-- query 2
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
SELECT JSON_EXISTS('{}', 'StRiCt $' ERROR ON ERROR);

-- query 3
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
SELECT JSON_EXISTS('{}', 'lax $.' ERROR ON ERROR);

-- query 4
-- @expect_trino_error=INVALID_PATH,USER_ERROR
SELECT JSON_EXISTS('{}', 'lax $' AS path_name);

-- query 5
-- @expect_trino_error=INVALID_PATH,USER_ERROR
SELECT JSON_EXISTS('{}', 'lax $missing' ERROR ON ERROR);

-- query 6
-- @expect_trino_error=DUPLICATE_PARAMETER_NAME,USER_ERROR
SELECT JSON_EXISTS('{}', 'lax $X' PASSING 1 AS x, 2 AS X);

-- query 7
-- @expect_trino_error=INVALID_PATH,USER_ERROR
SELECT JSON_VALUE('{}', 'lax $lower' PASSING 9 AS lower);

-- query 8
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT JSON_VALUE('{}', 'lax 1' RETURNING ARRAY(BIGINT));

-- query 9
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT JSON_VALUE('{}', 'lax 1' RETURNING DATE);

-- query 10
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT JSON_VALUE('{}', 'lax 1' RETURNING INTERVAL DAY TO SECOND);

-- query 11
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT JSON_QUERY('{}', 'lax 1' RETURNING BIGINT);

-- query 12
-- @expect_trino_error=UNSUPPORTED_SUBQUERY,USER_ERROR
SELECT JSON_VALUE('[]', 'lax $[99]' RETURNING BIGINT DEFAULT (SELECT 42) ON EMPTY);

-- query 13
-- @expect_trino_error=UNSUPPORTED_SUBQUERY,USER_ERROR
SELECT JSON_VALUE('[]', 'strict $[99]' RETURNING BIGINT DEFAULT (SELECT 42) ON ERROR);

-- query 14
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT JSON_QUERY('{}', 'lax $' WITH CONDITIONAL ARRAY WRAPPER KEEP QUOTES ON SCALAR STRING);

-- query 15
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT JSON_QUERY('{}', 'lax $' WITH UNCONDITIONAL ARRAY WRAPPER OMIT QUOTES ON SCALAR STRING);

-- query 16
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT JSON_QUERY('{}', 'lax $' RETURNING JSON OMIT QUOTES ON SCALAR STRING);

-- query 17
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT JSON_EXISTS('{}' FORMAT JSON ENCODING UTF8, 'lax $');

-- query 18
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT JSON_EXISTS('{}', 'lax $P' PASSING X'7B7D' AS P);

-- query 19
-- @expect_trino_error=INVALID_PATH,USER_ERROR
SELECT JSON_EXISTS('{"s": "foo"}', 'lax $.s ? (@ like_regex "foo" flag "q")' ERROR ON ERROR) AS matched;

-- query 20
-- @expect_trino_error=INVALID_PATH,USER_ERROR
SELECT JSON_EXISTS('{"s": "foo"}', 'lax $.s ? (@ like_regex "foo" flag "ii")' ERROR ON ERROR) AS matched;

-- query 21
-- @expect_trino_error=INVALID_PATH,USER_ERROR
SELECT JSON_EXISTS('{"s": "foo"}', 'lax $.s ? (@ like_regex "foo" flag "z")' ERROR ON ERROR) AS matched;

-- query 22
-- @expect_trino_error=INVALID_PATH,USER_ERROR
SELECT JSON_EXISTS('{"s": "a"}', 'lax $.s ? (@ like_regex "a{100001}")' ERROR ON ERROR) AS matched;

-- query 23
-- @expect_trino_error=INVALID_PATH,USER_ERROR
SELECT JSON_EXISTS('{"s": "aaa"}', 'lax $.s ? (@ like_regex "a{3,2}")' ERROR ON ERROR) AS matched;

-- query 24
-- @expect_trino_error=INVALID_PATH,USER_ERROR
SELECT JSON_EXISTS('{"s": "Ω"}', 'lax $.s ? (@ like_regex "^\p{IsGreek}$")' ERROR ON ERROR) AS matched;

-- query 25
-- @expect_trino_error=INVALID_PATH,USER_ERROR
SELECT JSON_EXISTS('{"s": "a"}', 'lax $.s ? (@ like_regex "(?=a)a")' ERROR ON ERROR) AS matched;

-- query 26
-- @expect_trino_error=INVALID_PATH,USER_ERROR
SELECT JSON_EXISTS('{"s": "a"}', 'lax $.s ? (@ like_regex "a++")' ERROR ON ERROR) AS matched;
