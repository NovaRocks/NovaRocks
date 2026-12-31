-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements.  See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership.  The ASF licenses this file
-- to you under the Apache License, Version 2.0 (the
-- "License"); you may not use this file except in compliance
-- with the License.  You may obtain a copy of the License at
-- SQLP-7 analyzer diagnostics and query capability refusals use the Trino wire.

-- query 1
-- @non_trino=Trino refuses this with MISSING_SCHEMA_NAME.
-- @expect_trino_error=TABLE_NOT_FOUND,USER_ERROR
SELECT * FROM sqlp7_missing_table;

-- query 2
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
WITH t AS (SELECT 1 AS c) SELECT missing FROM t;

-- query 3
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT sqlp7_not_a_function(1);

-- query 4
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT substring('x', 1, 2, 3);

-- query 5
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
SELECT 1 GROUP BY 9999999999999999999999999999999999999999;

-- query 6
-- @expect_trino_error=GENERIC_USER_ERROR,USER_ERROR
SELECT count_if(DISTINCT true);

-- query 7
-- @non_trino=Trino refuses this with TYPE_MISMATCH.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT (x) -> x;

-- query 8
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
WITH a AS (SELECT 1 AS x), b AS (SELECT 2 AS x) SELECT * FROM a NATURAL JOIN b;

-- query 9
-- @expect_trino_error=TABLE_HAS_NO_COLUMNS,USER_ERROR
SELECT * FROM (VALUES 1) t(x) MATCH_RECOGNIZE (ORDER BY x PATTERN (A) DEFINE A AS TRUE);

-- query 10
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT * FROM (VALUES (1, 2)) t(a, b) PIVOT (sum(a) FOR b IN (2) GROUP BY AUTO);

-- query 11
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT * FROM NEAREST (FROM (VALUES 1) t(x) WHERE x > 0 MATCH x <= 1);

-- query 12
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT * FROM (VALUES 1) t(x) TABLESAMPLE SYSTEM (10);

-- query 13
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT 1 AS x UNION CORRESPONDING SELECT 2 AS x;

-- query 14
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT 1 AS x UNION CORRESPONDING BY (x) SELECT 2 AS x;

-- query 15
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
WITH FUNCTION f() RETURNS bigint RETURN 1 SELECT f();

-- query 16
SELECT INTERVAL '1' DAY;

-- query 17
SELECT CAST(NULL AS INTERVAL DAY TO SECOND);

-- query 18
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT ((1 - 1) DAY TO SECOND);

-- query 19
-- @non_trino=Trino refuses this with GENERIC_INTERNAL_ERROR.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT CAST(NULL AS integer ARRAY[3]);

-- query 20
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT 1 MATCH (SELECT 1);

-- query 21
-- @non_trino=Trino refuses this with TYPE_MISMATCH.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT ROW(1, 2) OVERLAPS ROW(3, 4);

-- query 22
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT 1 = ALL (SELECT 1);

-- query 23
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT 'text' IS UNKNOWN;

-- query 24
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT 1 BETWEEN SYMMETRIC 0 AND 2;

-- query 25
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT UNIQUE (SELECT 1);

-- query 26
-- @non_trino=Trino refuses this with FUNCTION_NOT_FOUND.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT (1).f();

-- query 27
-- @non_trino=Trino refuses this with FUNCTION_NOT_FOUND.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT bigint::f();

-- query 28
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT ARRAY[1][*];

-- query 29
-- @non_trino=Trino refuses this with INVALID_WINDOW_REFERENCE.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT measure_name OVER w;

-- query 30
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT sum(1) OVER (ORDER BY 1 ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING PATTERN (A) DEFINE A AS TRUE);

-- query 31
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT * FROM TABLE (p14_other_function());

-- query 32
-- @non_trino=Trino refuses this with FUNCTION_NOT_FOUND.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT * FROM TABLE (p14_other_function(TABLE (SELECT 1 AS id)));

-- query 33
-- @non_trino=Trino refuses this with FUNCTION_NOT_FOUND.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT * FROM TABLE (p14_other_function(DESCRIPTOR(id bigint)));

-- query 34
-- @non_trino=Trino refuses this with FUNCTION_NOT_FOUND.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT * FROM TABLE (p14_other_function(1 COPARTITION (t, u)));

-- query 35
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
SELECT JSON_EXISTS('{"a":1}', '$.a');

-- query 36
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT JSON_VALUE('{"a":1}', 'lax 1' RETURNING DATE);

-- query 37
SELECT JSON_SERIALIZE('[]') AS document;

-- query 38
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT JSON_QUERY('{}', 'lax $' WITH CONDITIONAL ARRAY WRAPPER KEEP QUOTES ON SCALAR STRING);

-- query 39
SELECT JSON_OBJECT('a' : NULL ABSENT ON NULL) AS document;

-- query 40
SELECT JSON_OBJECT('a' : 1 WITH UNIQUE KEYS) AS document;

-- query 41
SELECT JSON_OBJECT('a' : 1 RETURNING varchar) AS document;

-- query 42
SELECT JSON_OBJECT('a' : 'null' FORMAT JSON) AS document;

-- query 43
SELECT JSON_ARRAY(1 RETURNING varchar) AS document;

-- query 44
SELECT TIMESTAMP '2020-01-01 00:00:00' AT TIME ZONE 'UTC';

-- query 45
SELECT TIMESTAMP '2020-01-01 00:00:00' AT LOCAL;

-- query 46
SELECT CAST(NULL AS TIMESTAMP(3) WITH TIME ZONE);

-- query 47
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
SELECT 1 <=> 1;

-- query 48
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
SELECT ARRAY<INTEGER>[1];

-- query 49
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
SELECT JSON_OBJECT('a', 1, 'b');

-- query 50
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT TRIM(BOTH 'x' FROM 'xxokxx');

-- query 51
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT OVERLAY('abc' PLACING 'x' FROM 2);

-- query 52
-- @non_trino=Trino refuses this with INVALID_FUNCTION_ARGUMENT.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT substring(a => 'x', b => 1);

-- query 53
-- @non_trino=Trino refuses this with INVALID_PROCESSING_MODE.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT FINAL count(*);

-- query 54
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT format(7, 'x');

-- query 55
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT overlay('abc' PLACING 'x' FROM '1');

-- query 56
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT ltrim('abc', 1);

-- query 57
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT char_length('abc');

-- query 58
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT initcap('abc');

-- query 59
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT lower(1);

-- query 60
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT translate('abc', 'a');

-- query 61
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT concat('abc', 1);

-- query 62
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT reduce_agg(DISTINCT x, 0, (s, v) -> s + v, (a, b) -> a + b) FROM (VALUES 1, 1) t(x);

-- query 63
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT merge(DISTINCT d) FROM (SELECT approx_set(1) AS d) t;

-- query 64
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT merge(DISTINCT d) FROM (SELECT tdigest_agg(1e0) AS d) t;

-- query 65
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT merge(DISTINCT d) FROM (SELECT qdigest_agg(1) AS d) t;

-- query 66
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT merge_set_digest(DISTINCT d) FROM (SELECT make_set_digest(1) AS d) t;
