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
SELECT JSON_EXISTS('{"a":1}', 'lax $.a');

-- query 2
SELECT JSON_VALUE('{"a":1}', 'lax $.a');

-- query 3
SELECT JSON_QUERY('{"a":1}', 'lax $.a' WITH UNCONDITIONAL ARRAY WRAPPER);

-- query 4
SELECT JSON_VALUE('{}', 'lax $lower' PASSING 9 AS "lower");

-- query 5
SELECT JSON_VALUE('{}', 'lax $LOWER' PASSING 9 AS lower);

-- query 6
SELECT JSON_QUERY('{"a":1,"x":0,"a":2}', 'lax $.a' WITH UNCONDITIONAL ARRAY WRAPPER ERROR ON ERROR);

-- query 7
SELECT JSON_QUERY('{"a":1,"x":0,"a":2}', 'lax $.*' WITH UNCONDITIONAL ARRAY WRAPPER ERROR ON ERROR);

-- query 8
SELECT JSON_QUERY('{"a":1,"x":0,"a":2}', 'strict $' ERROR ON ERROR);

-- query 9
SELECT JSON_QUERY('{"k":"outer","z":[{"k":"left"},{"more":{"k":"deep"}}],"k":"tail"}', 'strict $..k' WITH UNCONDITIONAL ARRAY WRAPPER ERROR ON ERROR);

-- query 10
SELECT JSON_QUERY('[{"a":1},[{"a":2}],{"a":3}]', 'lax $.a' WITH UNCONDITIONAL ARRAY WRAPPER ERROR ON ERROR);

-- query 11
-- @expect_trino_error=PATH_EVALUATION_ERROR,USER_ERROR
SELECT JSON_QUERY('{"a":[{"b":0},{}]}', 'strict $.a[*].b.c' ERROR ON ERROR);

-- query 12
-- @expect_trino_error=PATH_EVALUATION_ERROR,USER_ERROR
SELECT JSON_EXISTS('{"a":[{"b":0},7]}', 'strict $.a[*].b' ERROR ON ERROR);

-- query 13
SELECT JSON_QUERY('[1,2,3,4]', 'strict $[last,0,1 to last - 1,0]' WITH UNCONDITIONAL ARRAY WRAPPER ERROR ON ERROR);

-- query 14
SELECT JSON_QUERY('1', 'lax $[*]' WITH UNCONDITIONAL ARRAY WRAPPER ERROR ON ERROR);

-- query 15
SELECT JSON_QUERY('[0,1,2,3]', 'strict $[1.4,1.5,1.9,2e0]' WITH UNCONDITIONAL ARRAY WRAPPER ERROR ON ERROR);

-- query 16
SELECT JSON_QUERY('[1,2,3]', 'lax $[-2 to 4,99]' WITH UNCONDITIONAL ARRAY WRAPPER ERROR ON ERROR);

-- query 17
-- @expect_trino_error=PATH_EVALUATION_ERROR,USER_ERROR
SELECT JSON_QUERY('[0,1,2,3]', 'strict $[-0.5]' ERROR ON ERROR);

-- query 18
SELECT JSON_QUERY('{}', 'strict -(1 + 2) * +3 % 5' ERROR ON ERROR);

-- query 19
SELECT JSON_QUERY('{"a":7}', 'strict $.a + 1' ERROR ON ERROR);

-- query 20
SELECT JSON_QUERY('{"a":7.125}', 'strict $.a + 1' ERROR ON ERROR);

-- query 21
SELECT JSON_QUERY('{"a":10000000000000000000000000000000000000000}', 'strict $.a + 1' ERROR ON ERROR);

-- query 22
SELECT JSON_QUERY('{"a":10000000000000000000000000000000000000000}', 'strict $.a / 3' ERROR ON ERROR);

-- query 23
SELECT JSON_QUERY('[1,"x",null,[],{}]', 'lax $[*].type()' WITH UNCONDITIONAL ARRAY WRAPPER ERROR ON ERROR);

-- query 24
SELECT JSON_QUERY('[[0,0],[],1]', 'lax $[*].size()' WITH UNCONDITIONAL ARRAY WRAPPER ERROR ON ERROR);

-- query 25
SELECT JSON_QUERY('["1.25",10]', 'lax $.double()' WITH UNCONDITIONAL ARRAY WRAPPER ERROR ON ERROR);

-- query 26
SELECT JSON_QUERY('[-2.5,2.5]', 'lax $.ceiling()' WITH UNCONDITIONAL ARRAY WRAPPER ERROR ON ERROR);

-- query 27
SELECT JSON_QUERY('[-2.5,2.5]', 'lax $.floor()' WITH UNCONDITIONAL ARRAY WRAPPER ERROR ON ERROR);

-- query 28
SELECT JSON_QUERY('[-2.5,-2]', 'lax $.abs()' WITH UNCONDITIONAL ARRAY WRAPPER ERROR ON ERROR);

-- query 29
SELECT JSON_QUERY('["2024-01-02","12:34:56.789","12:34:56.789+05:30","2024-01-02 12:34:56.789","2024-01-02 12:34:56.789 +05:30"]', 'lax $.datetime()' WITH UNCONDITIONAL ARRAY WRAPPER ERROR ON ERROR);

-- query 30
SELECT JSON_VALUE('"12:34:56.789"', 'strict $.datetime("HH24:MI:SS.FF6")' RETURNING TIME(6) ERROR ON ERROR);

-- query 31
SELECT JSON_VALUE('"24-01-02"', 'strict $.datetime("RR-MM-DD")' RETURNING DATE ERROR ON ERROR);

-- query 32
-- @expect_trino_error=PATH_EVALUATION_ERROR,USER_ERROR
SELECT JSON_VALUE('"2024-01-02"', 'lax $.datetime("MM/DD/YYYY")' RETURNING DATE ERROR ON ERROR);

-- query 33
SELECT JSON_QUERY('[{},{"a":1},{},{"b":2,"b":3}]', 'strict $[0,1,2,3,1].keyvalue()' WITH UNCONDITIONAL ARRAY WRAPPER ERROR ON ERROR);

-- query 34
SELECT JSON_QUERY('[{"n":2},{"n":4},{"n":null},{}]', 'lax $[*]?(@.n >= 3).n' WITH UNCONDITIONAL ARRAY WRAPPER ERROR ON ERROR);

-- query 35
SELECT JSON_QUERY('[{"a":1},7,{"b":0}]', 'strict $[*]?((@.type() == "object" && exists(@.a)) is unknown)' WITH UNCONDITIONAL ARRAY WRAPPER EMPTY ARRAY ON EMPTY ERROR ON ERROR);

-- query 36
SELECT JSON_QUERY('[{"a":1},7]', 'strict $[*]?(@.type() == "number" || exists(@.a))' WITH UNCONDITIONAL ARRAY WRAPPER ERROR ON ERROR);

-- query 37
SELECT JSON_QUERY('[{"n":"str"}, {"n":3}, {"n":6}]', 'lax $[*]?((!(@.n > 4)) is unknown)' WITH UNCONDITIONAL ARRAY WRAPPER ERROR ON ERROR);

-- query 38
SELECT JSON_QUERY('{}', 'lax $?((($p[*] starts with "A")) is unknown)' PASSING '["Abc",null]' FORMAT JSON AS "p" WITH UNCONDITIONAL ARRAY WRAPPER ERROR ON ERROR);

-- query 39
SELECT JSON_QUERY('{}', 'lax $?((($P[*] == "test")) is unknown)' PASSING '["test",7]' FORMAT JSON AS P WITH UNCONDITIONAL ARRAY WRAPPER EMPTY ARRAY ON EMPTY ERROR ON ERROR);

-- query 40
SELECT JSON_QUERY('{}', 'strict $?((($P[*] == "test")) is unknown)' PASSING '["test",7]' FORMAT JSON AS P WITH UNCONDITIONAL ARRAY WRAPPER EMPTY ARRAY ON EMPTY ERROR ON ERROR);

-- query 41
SELECT JSON_EXISTS('{"s": "x\nAb\nc\nx"}', 'lax $.s ? (@ like_regex "^ a b . c $" flag "xsim")' ERROR ON ERROR) AS matched;

-- query 42
SELECT JSON_EXISTS('{"s": "foo"}', 'lax $.s ? (@ like_regex "foo" flag "")' ERROR ON ERROR) AS matched;

-- query 43
SELECT JSON_EXISTS('{"s": "aaa"}', 'lax $.s ? (@ like_regex "^a{2,3}$")' ERROR ON ERROR) AS matched;

-- query 44
SELECT JSON_EXISTS('{"s": "aaaa"}', 'lax $.s ? (@ like_regex "^a{2,3}$")' ERROR ON ERROR) AS matched;

-- query 45
SELECT JSON_EXISTS('{"s": "a{3,z}"}', 'lax $.s ? (@ like_regex "^a{3,z}$")' ERROR ON ERROR) AS matched;

-- query 46
SELECT JSON_EXISTS('{"s": "🐱"}', 'lax $.s ? (@ like_regex "^.$")' ERROR ON ERROR) AS matched;

-- query 47
SELECT JSON_EXISTS('{"s": "Ω"}', 'lax $.s ? (@ like_regex "^\p{Greek}$")' ERROR ON ERROR) AS matched;

-- query 48
SELECT JSON_EXISTS('{"s": "ss"}', 'lax $.s ? (@ like_regex "^[ß]$" flag "i")' ERROR ON ERROR) AS matched;

-- query 49
SELECT JSON_EXISTS('{"s": "ß"}', 'lax $.s ? (@ like_regex "^(s)(s)$" flag "i")' ERROR ON ERROR) AS matched;

-- query 50
SELECT JSON_EXISTS('{"s": "a"}', 'lax $.s ? (@ like_regex "^(?:a?){3}$")' ERROR ON ERROR) AS matched;

-- query 51
SELECT JSON_EXISTS('{"s": "abab"}', 'lax $.s ? (@ like_regex "^([ab]+?)[ab]*\1$")' ERROR ON ERROR) AS matched;

-- query 52
SELECT JSON_QUERY('{"k":9}', 'lax $.k'), JSON_QUERY(JSON '{"k":9}', 'lax $.k'), JSON_QUERY(X'7B226B223A397D', 'lax $.k');

-- query 53
SELECT JSON_VALUE(X'22F09F998222' FORMAT JSON ENCODING UTF8, 'strict $' ERROR ON ERROR),  JSON_VALUE(X'22003DD842DE2200' FORMAT JSON ENCODING UTF16, 'strict $' ERROR ON ERROR),  JSON_VALUE(X'2200000042F6010022000000' FORMAT JSON ENCODING UTF32, 'strict $' ERROR ON ERROR);

-- query 54
SELECT JSON_VALUE('{}', 'strict $P' PASSING X'22003DD842DE2200' FORMAT JSON ENCODING UTF16 AS P ERROR ON ERROR),  JSON_VALUE('{}', 'strict $P' PASSING X'2200000042F6010022000000' FORMAT JSON ENCODING UTF32 AS P ERROR ON ERROR);

-- query 55
SELECT JSON_EXISTS(CAST(NULL AS VARCHAR), 'lax $'), JSON_EXISTS(CAST(NULL AS JSON), 'lax $'), JSON_EXISTS(CAST(NULL AS VARBINARY), 'lax $'), JSON_EXISTS(JSON 'null', 'lax $');

-- query 56
SELECT JSON_EXISTS('{}', 'lax $P' PASSING NULL AS P), JSON_EXISTS('{}', 'lax $P' PASSING CAST(NULL AS VARCHAR) AS P),  JSON_EXISTS('{}', 'lax $P' PASSING NULL FORMAT JSON AS P), JSON_EXISTS('{}', 'lax $P' PASSING CAST(NULL AS JSON) AS P),  JSON_EXISTS('{}', 'lax $P' PASSING JSON 'null' AS P), JSON_EXISTS('{}', 'lax $P' PASSING CAST(NULL AS VARBINARY) FORMAT JSON AS P);

-- query 57
SELECT JSON_VALUE('{}', 'lax $P.a' PASSING JSON_OBJECT('a':1) AS P ERROR ON ERROR),  JSON_VALUE('{}', 'lax $P[0]' PASSING JSON_ARRAY(2 RETURNING VARBINARY) AS P ERROR ON ERROR),  JSON_VALUE('{}', 'lax $P.a' PASSING JSON_QUERY('{"a":3}', 'lax $') AS P ERROR ON ERROR);

-- query 58
-- @expect_trino_error=JSON_INPUT_CONVERSION_ERROR,USER_ERROR
SELECT JSON_EXISTS('{}', 'lax $' PASSING '{' FORMAT JSON AS P ERROR ON ERROR);

-- query 59
SELECT JSON_QUERY('"é🙂"', 'strict $' RETURNING VARBINARY),   to_hex(JSON_QUERY('"é🙂"', 'strict $' RETURNING VARBINARY FORMAT JSON ENCODING UTF8)),  to_hex(JSON_QUERY('"é🙂"', 'strict $' RETURNING VARBINARY FORMAT JSON ENCODING UTF16)),  to_hex(JSON_QUERY('"é🙂"', 'strict $' RETURNING VARBINARY FORMAT JSON ENCODING UTF32));

-- query 60
SELECT JSON_QUERY('["a"]', 'strict $[0]' RETURNING CHAR(5)),  JSON_QUERY('null', 'lax $X' PASSING CAST('é🙂' AS CHAR(4)) AS X ERROR ON ERROR),  JSON_VALUE('null', 'lax $X' PASSING CAST('é🙂' AS CHAR(4)) AS X ERROR ON ERROR);

-- query 61
SELECT JSON_QUERY('"é🙂\n\t"', 'strict $' KEEP QUOTES),  JSON_QUERY('"é🙂\n\t"', 'strict $' OMIT QUOTES),  to_hex(JSON_QUERY('"é🙂\n\t"', 'strict $' RETURNING VARBINARY FORMAT JSON ENCODING UTF16 OMIT QUOTES)),  JSON_QUERY('["é🙂"]', 'strict $' OMIT QUOTES);

-- query 62
SELECT JSON_VALUE('[1,true,3.14,"2024-01-02","12:34:56.789","a"]', 'strict $[0]'),  JSON_VALUE('[1,true,3.14,"2024-01-02","12:34:56.789","a"]', 'strict $[0]' RETURNING BIGINT),  JSON_VALUE('[1,true,3.14,"2024-01-02","12:34:56.789","a"]', 'strict $[1]' RETURNING BOOLEAN),  JSON_VALUE('[1,true,3.14,"2024-01-02","12:34:56.789","a"]', 'strict $[2]' RETURNING DECIMAL(5,2)),  JSON_VALUE('[1,true,3.14,"2024-01-02","12:34:56.789","a"]', 'strict $[3].datetime()' RETURNING DATE),  JSON_VALUE('[1,true,3.14,"2024-01-02","12:34:56.789","a"]', 'strict $[4].datetime()' RETURNING TIME(3)),  JSON_VALUE('[1,true,3.14,"2024-01-02","12:34:56.789","a"]', 'strict $[5]' RETURNING CHAR(3));

-- query 63
SELECT JSON_EXISTS('{', 'lax $'), JSON_EXISTS('{', 'lax $' TRUE ON ERROR),  JSON_EXISTS('{', 'lax $' FALSE ON ERROR), JSON_EXISTS('{', 'lax $' UNKNOWN ON ERROR);

-- query 64
-- @expect_trino_error=JSON_VALUE_RESULT_ERROR,USER_ERROR
SELECT JSON_VALUE('{}', 'lax $.missing' ERROR ON EMPTY DEFAULT 'error' ON ERROR);

-- query 65
-- @expect_trino_error=JSON_VALUE_RESULT_ERROR,USER_ERROR
SELECT JSON_VALUE('[1,2]', 'strict $[*]' ERROR ON ERROR);

-- query 66
-- @expect_trino_error=JSON_OUTPUT_CONVERSION_ERROR,USER_ERROR
SELECT JSON_QUERY('{}', 'lax $.missing' ERROR ON EMPTY EMPTY OBJECT ON ERROR);

-- query 67
-- @expect_trino_error=JSON_OUTPUT_CONVERSION_ERROR,USER_ERROR
SELECT JSON_QUERY('[1,2]', 'strict $[*]' ERROR ON ERROR);

-- query 68
SELECT  JSON_QUERY('{}', 'lax $.missing' WITH UNCONDITIONAL ARRAY WRAPPER EMPTY OBJECT ON EMPTY ERROR ON ERROR),  JSON_QUERY('[1,2]', 'strict $' WITH CONDITIONAL ARRAY WRAPPER ERROR ON ERROR),  JSON_QUERY('{"a":1}', 'strict $' WITH CONDITIONAL ARRAY WRAPPER ERROR ON ERROR),  JSON_QUERY('[1,2]', 'strict $[0]' WITH CONDITIONAL ARRAY WRAPPER ERROR ON ERROR),  JSON_QUERY('[1,2]', 'strict $[0,1]' WITH CONDITIONAL ARRAY WRAPPER ERROR ON ERROR),  JSON_QUERY('[1,2]', 'strict $' WITH UNCONDITIONAL ARRAY WRAPPER ERROR ON ERROR);

-- query 69
SELECT TRY(JSON_EXISTS('{', 'lax $' ERROR ON ERROR)),  TRY(JSON_EXISTS('{}', 'strict $.missing' ERROR ON ERROR)),  TRY(JSON_VALUE('[1,2]', 'strict $[*]' ERROR ON ERROR)),  TRY(JSON_QUERY('[1,2]', 'strict $[*]' ERROR ON ERROR));

-- query 70
SELECT JSON_VALUE('[1]', 'lax $[0]' RETURNING TINYINT DEFAULT 100/divisor ON EMPTY) FROM (VALUES (0, BIGINT '1'), (2, BIGINT '2')) AS t(divisor, id) ORDER BY id;

-- query 71
SELECT JSON_VALUE('[1]', 'lax $[0]' RETURNING TINYINT DEFAULT 100/divisor ON ERROR) FROM (VALUES (0, BIGINT '1'), (2, BIGINT '2')) AS t(divisor, id) ORDER BY id;

-- query 72
SELECT JSON_VALUE('[1]', 'lax $[100]' RETURNING TINYINT DEFAULT 100/divisor ON EMPTY DEFAULT TINYINT '9' ON ERROR) FROM (VALUES (0, BIGINT '1'), (2, BIGINT '2')) AS t(divisor, id) ORDER BY id;

-- query 73
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT JSON_VALUE('[1]', 'lax $[100]' RETURNING TINYINT DEFAULT 100/divisor ON EMPTY ERROR ON ERROR) FROM (VALUES (0, BIGINT '1'), (2, BIGINT '2')) AS t(divisor, id);

-- query 74
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT JSON_VALUE('[1000]', 'lax $[0]' RETURNING TINYINT DEFAULT 100/divisor ON ERROR) FROM (VALUES (0, BIGINT '1'), (2, BIGINT '2')) AS t(divisor, id);

-- query 75
SELECT JSON_VALUE('[1]', 'lax $[100]' RETURNING TINYINT DEFAULT divisor + 1000 ON EMPTY DEFAULT TINYINT '9' ON ERROR) FROM (VALUES (0, BIGINT '1'), (2, BIGINT '2')) AS t(divisor, id) ORDER BY id;

-- query 76
SELECT JSON_VALUE('[null]', 'lax $[0]' RETURNING TINYINT DEFAULT 100/divisor ON EMPTY DEFAULT 10/divisor ON ERROR) FROM (VALUES (0, BIGINT '1'), (2, BIGINT '2')) AS t(divisor, id) ORDER BY id;

-- query 77
-- @skip_result_check=true
CREATE TABLE ${case_db}.json_path_order_t (id BIGINT, null_doc VARCHAR, bad_doc VARCHAR, valid_doc VARCHAR, divisor INTEGER, safe_divisor INTEGER);

-- query 78
-- @skip_result_check=true
INSERT INTO ${case_db}.json_path_order_t VALUES
ROW (1, NULL, '{', '{"a":1}', 0, 5),
ROW (2, '{}', '{}', '{}', 2, 2);

-- query 79
SELECT id, JSON_EXISTS(null_doc, 'lax $' PASSING 10 / divisor AS p ERROR ON ERROR) AS is_present
FROM ${case_db}.json_path_order_t
ORDER BY id;

-- query 80
-- @expect_trino_error=JSON_INPUT_CONVERSION_ERROR,USER_ERROR
SELECT JSON_EXISTS('{}', 'lax $'
                   PASSING bad_doc FORMAT JSON AS p, 10 / divisor AS q ERROR ON ERROR)
FROM ${case_db}.json_path_order_t;

-- query 81
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT JSON_EXISTS('{}', 'lax $'
                   PASSING bad_doc FORMAT JSON AS p, 10 / divisor AS q FALSE ON ERROR)
FROM ${case_db}.json_path_order_t;

-- query 82
-- @expect_trino_error=JSON_INPUT_CONVERSION_ERROR,USER_ERROR
SELECT JSON_EXISTS(bad_doc, 'lax $' PASSING 10 / divisor AS p ERROR ON ERROR)
FROM ${case_db}.json_path_order_t;

-- query 83
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT JSON_EXISTS(bad_doc, 'lax $' PASSING 10 / divisor AS p FALSE ON ERROR)
FROM ${case_db}.json_path_order_t;

-- query 84
SELECT id, JSON_EXISTS('{}', 'lax $'
                   PASSING valid_doc FORMAT JSON AS p, 10 / safe_divisor AS q ERROR ON ERROR)
FROM ${case_db}.json_path_order_t
ORDER BY id;

-- query 85
SELECT id, JSON_EXISTS(valid_doc, 'lax $' PASSING 10 / safe_divisor AS p ERROR ON ERROR)
FROM ${case_db}.json_path_order_t
ORDER BY id;

-- query 86
SELECT id, JSON_EXISTS('{}', 'lax $'
                   PASSING bad_doc FORMAT JSON AS p, 10 / safe_divisor AS q FALSE ON ERROR)
FROM ${case_db}.json_path_order_t
ORDER BY id;

-- query 87
SELECT id, JSON_EXISTS(bad_doc, 'lax $' PASSING 10 / safe_divisor AS p FALSE ON ERROR)
FROM ${case_db}.json_path_order_t
ORDER BY id;

-- query 88
-- @skip_result_check=true
DROP TABLE ${case_db}.json_path_order_t;
