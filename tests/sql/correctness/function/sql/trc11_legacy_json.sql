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
SELECT is_json_scalar('[1,1.0,true,"x",null,[4,5],{"a":9}]'),json_array_length('[1,1.0,true,"x",null,[4,5],{"a":9}]'),
   json_array_contains('[1,1.0,true,"x",null,[4,5],{"a":9}]',true),json_array_contains('[1,1.0,true,"x",null,[4,5],{"a":9}]',BIGINT '1'),json_array_contains('[1,1.0,true,"x",null,[4,5],{"a":9}]',DOUBLE '1'),json_array_contains('[1,1.0,true,"x",null,[4,5],{"a":9}]','x'),
   json_format(json_array_get('[1,1.0,true,"x",null,[4,5],{"a":9}]',3)),json_extract_scalar('[1,1.0,true,"x",null,[4,5],{"a":9}]','$[6].a'),json_size('[1,1.0,true,"x",null,[4,5],{"a":9}]','$[5]');

-- query 2
SELECT is_json_scalar(json_parse('[1,1.0,true,"x",null,[4,5],{"a":9}]')),json_array_length(json_parse('[1,1.0,true,"x",null,[4,5],{"a":9}]')),
   json_array_contains(json_parse('[1,1.0,true,"x",null,[4,5],{"a":9}]'),true),json_array_contains(json_parse('[1,1.0,true,"x",null,[4,5],{"a":9}]'),BIGINT '1'),json_array_contains(json_parse('[1,1.0,true,"x",null,[4,5],{"a":9}]'),DOUBLE '1'),json_array_contains(json_parse('[1,1.0,true,"x",null,[4,5],{"a":9}]'),'x'),
   json_format(json_array_get(json_parse('[1,1.0,true,"x",null,[4,5],{"a":9}]'),3)),json_extract_scalar(json_parse('[1,1.0,true,"x",null,[4,5],{"a":9}]'),'$[6].a'),json_size(json_parse('[1,1.0,true,"x",null,[4,5],{"a":9}]'),'$[5]');

-- query 3
SELECT json_array_get('[1,1.0,true,"x",null,[4,5],{"a":9}]',4),json_extract_scalar('[1,1.0,true,"x",null,[4,5],{"a":9}]','$[4]'),json_size('[1,1.0,true,"x",null,[4,5],{"a":9}]','$[4]'),json_size('[1,1.0,true,"x",null,[4,5],{"a":9}]','$[8]'),json_array_get('[1,1.0,true,"x",null,[4,5],{"a":9}]',BIGINT '-9223372036854775808'),json_array_get('[1,1.0,true,"x",null,[4,5],{"a":9}]',-1);

-- query 4
SELECT json_array_get(json_parse('[1,1.0,true,"x",null,[4,5],{"a":9}]'),4),json_extract_scalar(json_parse('[1,1.0,true,"x",null,[4,5],{"a":9}]'),'$[4]'),json_size(json_parse('[1,1.0,true,"x",null,[4,5],{"a":9}]'),'$[4]'),json_size(json_parse('[1,1.0,true,"x",null,[4,5],{"a":9}]'),'$[8]'),json_array_get(json_parse('[1,1.0,true,"x",null,[4,5],{"a":9}]'),BIGINT '-9223372036854775808'),json_array_get(json_parse('[1,1.0,true,"x",null,[4,5],{"a":9}]'),-1);

-- query 5
SELECT json_extract_scalar('{"a":[1,2]}','$.a[1]'), json_size('{"a":[1,2]}','$.a'), json_format(json_array_get('["x"]',0));

-- query 6
SELECT json_array_contains('[1]', DOUBLE '1.0'), json_array_contains('[1.0]', DOUBLE '1.0'), json_size('{"x":null}','$.x'), json_size('{}','$.x');

-- query 7
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT is_json_scalar('not json');

-- query 8
SELECT json_extract_scalar('[9]', CAST('$[0]' AS JsonPath)), typeof(CAST('$' AS JsonPath));

-- query 9
SELECT json_size('[]',TRY_CAST('bad' AS JsonPath)), json_size(CAST(NULL AS varchar),'bad');

-- query 10
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT json_size('[1]', CAST('$' AS char(2)));

-- query 11
SELECT json_extract_scalar('[7]',element_at(ARRAY[CAST('$[0]' AS JsonPath)],1));

-- query 12
SELECT json_format(json_array_get('[1,',0)),json_array_get('[1,',-1),json_array_get('[17,33]',-1);

-- query 13
SELECT json_array_contains('[1.0]', BIGINT '1'),json_array_contains('["1"]',BIGINT '1'),json_array_contains('[null]', NULL), json_array_contains('bad', nan());

-- query 14
SELECT json_array_contains(json_array(1.0), DOUBLE '1.0'), json_array_contains(json_array(REAL '1.0'),DOUBLE '1.0'),json_array_contains(json_array(CAST(1 AS NUMBER)),BIGINT '1');

-- query 15
SELECT json_array_contains(json_array(date '2020-01-01'),'2020-01-01');

-- query 16
SELECT json_size('{"a":1,"a":2}','$'),json_extract_scalar('{"a":1,"a":2}','$.a');

-- query 17
SELECT json_size('{"12":false}','$.12'),json_size('{"a:b":[]}','$.a:b'),json_extract_scalar('{"空 格":3}','$["空 格"]');

-- query 18
SELECT json_extract_scalar('[7]', '$[2147483648]'), json_extract_scalar('[7]','$[00]'), json_extract_scalar('[7]', '$["+0"]');

-- query 19
SELECT IF(false,json_size('[]','bad'),9), TRY(json_size('[]','bad'));

-- query 20
SELECT typeof(CAST('$' as JsonPath)),typeof(TRY_CAST('X' AS JsonPath)),try_cast('X' as JsonPath) IS NULL;

-- query 21
SELECT json_size('[]','$.x'),json_extract_scalar('[[1]]','$[0][0]');

-- query 22
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT json_size('[9]',cast('bad' as JsonPath));

-- query 23
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT cast('$' as JsonPath)=cast('$' as JsonPath);

-- query 24
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT cast(cast('$.a' as JsonPath) as varchar);

-- query 25
SELECT json_size('{"a":[]}',CAST('$.a' AS CHAR(3)));

-- query 26
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT json_size('not-json','bad');

-- query 27
SELECT json_size('{"a":1,', '$.a');

-- query 28
SELECT json_array_length('[1,');

-- query 29
SELECT json_array_contains('[1,',1);

-- query 30
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT is_json_scalar('1 2');

-- query 31
SELECT json_extract_scalar('123','$');

-- query 32
SELECT json_size(cast(null as JSON), 'bad');

-- query 33
SELECT json_size(nullif('foo','foo'), cast('bad' as JsonPath));

-- query 34
SELECT json_size(doc, p) FROM (VALUES (CAST(NULL AS varchar),'bad'),('[]','$')) t(doc,p) ORDER BY doc NULLS FIRST;

-- query 35
SELECT json_size(doc, CAST(p AS JsonPath)) FROM (VALUES (CAST(NULL AS varchar),'bad'),('[]','$')) t(doc,p) ORDER BY doc NULLS FIRST;

-- query 36
SELECT json_array_contains('[1,',double 'Infinity');

-- query 37
SELECT json_array_length('[3] @');

-- query 38
SELECT json_format(json_array_get('[-0]',0)),json_extract_scalar(json_array_get('[-0]',0),'$'),json_format(json_parse('-0')),is_json_scalar(json_array_get('[-0]',0)),json_size(json_array_get('[-0]',0),'$'),json_array_get('[-0]',0)=json_parse('-0');

-- query 39
SELECT json_format(json_array_get('[1e+0099]',0)),json_extract_scalar(json_array_get('[1e+0099]',0),'$'),json_format(json_parse('1e+0099')),is_json_scalar(json_array_get('[1e+0099]',0)),json_size(json_array_get('[1e+0099]',0),'$'),json_array_get('[1e+0099]',0)=json_parse('1e+0099');

-- query 40
SELECT json_format(json_array_get('[1.00000000000000000000000000000000000000000000000000000000000000000000]',0)),json_extract_scalar(json_array_get('[1.00000000000000000000000000000000000000000000000000000000000000000000]',0),'$'),json_format(json_parse('1.00000000000000000000000000000000000000000000000000000000000000000000')),is_json_scalar(json_array_get('[1.00000000000000000000000000000000000000000000000000000000000000000000]',0)),json_size(json_array_get('[1.00000000000000000000000000000000000000000000000000000000000000000000]',0),'$'),json_array_get('[1.00000000000000000000000000000000000000000000000000000000000000000000]',0)=json_parse('1.00000000000000000000000000000000000000000000000000000000000000000000');

-- query 41
SELECT json_format(json_array_get('[1.00000000000000000000000000000000000000000000000000000000000000000001]',0));

-- query 42
SELECT json_format(json_array_get(json_parse('[1.00000000000000000000000000000000000000000000000000000000000000000001]'),0));

-- query 43
SELECT json_format(json_array_get('[[1e+0099]]',0));

-- query 44
SELECT json_format(x), json_extract_scalar(x,'$'), CAST(CAST(x AS NUMBER) AS VARCHAR), x = json_parse('999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999') FROM (VALUES json_array_get('[999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999]', 0)) t(x);

-- query 45
-- @skip_trino=The test client cannot decode a JsonPath column.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT CAST('$.a' AS JsonPath);

-- query 46
-- @skip_trino=The test client cannot decode a JsonPath column.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT ARRAY[CAST('$' AS JsonPath)];

-- query 47
-- @skip_trino=The test client cannot decode a JsonPath column.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT CAST(NULL AS JsonPath);

-- query 48
-- @skip_trino=The test client cannot decode a JsonPath column.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT TRY_CAST('bad' AS JsonPath);

-- query 49
-- @skip_trino=The test client cannot decode a JsonPath column.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT ROW(1, ARRAY[CAST(NULL AS JsonPath)]);

-- query 50
SELECT json_array_get('[17,33]', BIGINT '-9223372036854775808'),
       json_array_contains(json_array(json_scalar(NUMBER '42')), BIGINT '42');

-- query 51
SELECT length(json_format(json_array_get(doc, 0))) AS direct_length,
       length(json_extract_scalar(doc, '$[0]')) AS scalar_length,
       length(json_format(json_array_get(json_parse(doc), 0))) AS parsed_length,
       json_array_length(doc) AS elements, json_size(doc, '$') AS size_at_root
FROM (SELECT n, '[' || rpad('', n, '9') || ']' AS doc
      FROM (VALUES 200, 201, 210, 1000, 1001) AS lengths(n)) AS inputs
ORDER BY n;

-- query 52
SELECT json_size(NULL,'bad');

-- query 53
-- @expect_trino_error=AMBIGUOUS_FUNCTION_CALL,USER_ERROR
SELECT json_extract_scalar(null, '$');

-- query 54
SELECT json_array_contains(null,null);

-- query 55
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT json_size(doc, p) FROM (VALUES ('[2]', '$[0]'), ('[3]','bad')) AS t(doc,p);

-- query 56
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT count(*) FROM (VALUES CAST('$' AS JsonPath)) AS t(p) GROUP BY p;

-- query 57
SELECT json_extract_scalar('[7]', JsonPath '$[0]');

-- query 58
SELECT json_extract_scalar(JSON '{"a":1,"a":2}', '$.a'), json_size(JSON '{"a":1,"a":2}', '$');

-- query 59
SELECT json_array_contains(json_array(DECIMAL '1.000'),BIGINT '1'),json_array_contains(json_array(DECIMAL '1'), DOUBLE '1'),json_array_contains(json_array(NUMBER '1.0'),BIGINT '1');

-- query 60
SELECT json_extract_scalar('[9]', '$["-0"]'),json_extract_scalar('[9]', '$["٠"]');

-- query 61
SELECT json_extract_scalar(CAST('[1]' AS CHAR(6)), '$[0]');

-- query 62
SELECT is_json_scalar(NULL),json_array_length(NULL),json_array_get(NULL,0);

-- query 63
SELECT json_extract_scalar('truex', '$'), json_size('falseb', '$'), json_extract_scalar('1x','$');

-- query 64
SELECT json_array_contains('[truex]',true), json_array_contains('[1x]',1), json_array_get('[truex]',0);

-- query 65
SELECT json_extract_scalar('1 2','$'),json_size('1 2','$'),json_size('[not-json]','$');

-- query 66
SELECT json_extract_scalar(json_array_get('[1.000]',0),'$');

-- query 67
SELECT json_size('[1]', CAST('$' as CHAR(1)));

-- query 68
SELECT json_array_contains('[1.23]', DOUBLE '1.23');

-- query 69
SELECT json_extract_scalar('[0]', '$[000]');

-- query 70
SELECT CAST(CAST(JSON 'null' AS NUMBER) AS VARCHAR), CAST(CAST(JSON 'true' AS NUMBER) AS VARCHAR), CAST(CAST(JSON 'false' AS NUMBER) AS VARCHAR),
       CAST(CAST(JSON '" 42.0 "' AS NUMBER) AS VARCHAR), CAST(CAST(JSON '1.50' AS NUMBER) AS VARCHAR), CAST(TRY_CAST(JSON '{}' AS NUMBER) AS VARCHAR);

-- query 71
-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT CAST(JSON '[]' AS NUMBER);

-- query 72
-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT CAST(JSON '"abc"' AS NUMBER);

-- query 73
SELECT CAST(CAST(json_array_get(json_array(REAL '1.2'), 0) AS NUMBER) AS VARCHAR), CAST(CAST(json_array_get(json_array(DOUBLE '1.2'), 0) AS NUMBER) AS VARCHAR);

-- query 74
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT count(*) FROM (VALUES CAST('$' AS JsonPath)) t(p) GROUP BY ARRAY[p];

-- query 75
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT 1 FROM (VALUES CAST('$' AS JsonPath)) t(p) ORDER BY p;

-- query 76
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT count(*) OVER (PARTITION BY p) FROM (VALUES CAST('$' AS JsonPath)) t(p);

-- query 77
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT row_number() OVER (ORDER BY p) FROM (VALUES CAST('$' AS JsonPath)) t(p);

-- query 78
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT count(*) FROM (SELECT DISTINCT CAST('$' AS JsonPath)) t(p);

-- query 79
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT count(*) FROM (SELECT CAST('$' AS JsonPath) UNION SELECT CAST('$' AS JsonPath)) t(p);

-- query 80
SELECT json_extract_scalar('[42]', p) FROM (SELECT CAST('$[0]' AS JsonPath) UNION ALL SELECT CAST('$[0]' AS JsonPath)) t(p);

-- query 81
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT CAST('$' AS JsonPath) = CAST('$' AS JsonPath);

-- query 82
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT CAST(CAST('$' AS JsonPath) AS VARCHAR);

-- query 83
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT json_extract_scalar('[1]',CAST('bad' AS JsonPath));

-- query 84
SELECT json_size(json_parse(doc), CAST(p AS JsonPath)) FROM (VALUES (CAST(NULL AS varchar), 'bad'), ('[]', '$')) AS t(doc,p) ORDER BY doc NULLS FIRST;

-- query 85
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT COUNT(DISTINCT p) FROM (VALUES CAST('$' AS JsonPath)) t(p);

-- query 86
WITH t(d) AS (VALUES '{"items":["A",null],"coupon":null}')
SELECT json_format(json_extract(d, '$.items')) AS items,
       json_format(json_extract(json_parse(d), '$.items[0]')) AS first_item,
       json_extract(d, '$.coupon') IS NULL AS coupon_missing,
       json_extract(d, '$.missing') IS NULL AS absent
FROM t;

-- query 87
SELECT json_format(json_extract('{"a.b":1,"a.b":2}', '$["a.b"]')) AS first_key,
       json_format(json_extract('{"x":[1],', '$.x')) AS complete,
       json_extract('{"x":[1', '$.x') IS NULL AS truncated,
       json_format(json_extract('10.0100', '$')) AS original,
       json_format(json_extract(json_parse('10.0100'), CAST('$' AS JsonPath))) AS parsed;

-- query 88
SELECT json_extract(CAST(NULL AS varchar), 'bad') IS NULL AS skipped,
       TRY(json_extract('[]', 'bad')) IS NULL AS caught,
       json_extract('null', '$') IS NULL AS missing;

-- query 89
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT json_extract('[]', '$[');

-- query 90
-- @skip_result_check=true
-- @result_contains=json_extract	json	json, jsonpath	scalar	true
-- @result_contains=json_extract	json	varchar(x), jsonpath	scalar	true
SHOW FUNCTIONS LIKE 'json_extract';
