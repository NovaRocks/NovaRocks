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

-- Migrated from dev/test/sql/test_array/R/test_array
-- Test Objective:
-- Preserve array test coverage migrated from dev/test.
-- query 1
-- @skip_result_check=true
USE ${case_db};

-- name: test_array_test01
-- query 2
USE ${case_db};
select CAST([] AS ARRAY<INT>), [], CAST(['abc'] AS ARRAY<VARCHAR>), [123, NULL, 1.0], ['abc', NULL];

-- name: testArrayPredicate
-- query 3
-- @skip_result_check=true
USE ${case_db};
CREATE TABLE array_data_type
    (c1 int,
    c2  array<bigint>, 
    c3  array<bigint>,
    c4  array<bigint> not null, 
    c5  array<bigint> not null) WITH (format_version = 3);

-- query 4
-- @skip_result_check=true
USE ${case_db};
insert into array_data_type (c1, c2, c3, c4,c5) values 
    ROW(1,NULL,NULL,[22, 11, 33],[22, 11, 33]);

-- query 5
USE ${case_db};
select c2 = c3 from array_data_type;   

insert into array_data_type (c1, c2, c3, c4,c5) values 
    ROW(2,NULL,[22, 11, 33],[22, 11, 33],[22, 11, 33]),
    ROW(3,[22, 11, 33],[22, 11, 33],[22, 11, 33],[22, 11, 33]),
    ROW(4,[22, 11, 33],NULL,[22, 11, 33],[22, 11, 33]);

-- query 6
USE ${case_db};
select c2  IS NOT DISTINCT FROM  c3 from array_data_type;

-- query 7
USE ${case_db};
select c2 = c3 from array_data_type;

-- query 8
USE ${case_db};
select c3 = c4 from array_data_type;

-- query 9
USE ${case_db};
select c4 = c5 from array_data_type;

-- query 10
-- @skip_result_check=true
USE ${case_db};
insert into array_data_type (c1, c2, c3, c4,c5) values 
    ROW(5,[22, 11, 33],[22, 11, 33],[22, 11, 44],[22, 11, 33]);

-- query 11
USE ${case_db};
select c4 = c5 from array_data_type;

-- query 12
-- @order_sensitive=true
USE ${case_db};
select c4 > c5 from array_data_type order by c1;

-- query 13
USE ${case_db};
select * from (select transform([1,3], x -> x*2 + x*2) col1) t1 CROSS JOIN (select transform(c3, x -> x*2 + x*2) col2 from  array_data_type) t2;

-- name: testArrayVarchar
-- query 14
-- @skip_result_check=true
USE ${case_db};
CREATE TABLE array_data_type_1
    (c1 int,
    c2  array<TIMESTAMP(6)>,
    c3  array<REAL>,
    c4  array<varchar(10)>,
    c5  array<varchar(20)>,
    c6  array<array<varchar(10)>>) WITH (format_version = 3);

-- query 15
-- @skip_result_check=true
USE ${case_db};
insert into array_data_type_1 values
ROW(1, [TIMESTAMP '2020-11-11 00:00:00', TIMESTAMP '2021-11-11 00:00:00', TIMESTAMP '2022-01-01 00:00:00'], [1.23, 1.35, 2.7894], ['a', 'b'], ['sss', 'eee', 'fff'], [['a', 'b']]),
ROW(2, [TIMESTAMP '2020-01-11 00:00:00', null, TIMESTAMP '2022-11-01 00:00:00'], [2.23, 2.35, 3.7894], ['aa', null], ['ssss', 'eeee', null], [['a', null], null]),
ROW(3, null, null, null, null, null);

-- query 16
USE ${case_db};
select * from array_data_type_1 where c4 != ['a'] or c6 = [['a', 'b']];

-- query 17
USE ${case_db};
select * from array_data_type_1 where c4 = ['a'] or c6 != [['a', 'b']];

-- query 18
USE ${case_db};
select * from array_data_type_1 where c4 = cast(c4 as array<char(10)>);

-- query 19
-- @skip_result_check=true
USE ${case_db};
select * from array_data_type_1 where c5 = c4 or c6 = [['a']];

-- query 20
-- @skip_result_check=true
USE ${case_db};
select * from array_data_type_1 where transform(c5, (x) -> concat(x, 'a')) = c4;

-- query 21
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR,2
USE ${case_db};
select c6[0] = ['a'] from array_data_type_1;

-- query 22
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR,2
USE ${case_db};
select c6[0] > transform(c5, (x) -> concat(x, 'a')) from array_data_type_1;

-- name: testArrayTopN
-- query 23
-- @skip_result_check=true
USE ${case_db};
CREATE TABLE array_top_n
    (c1 int,
    c2 array<int>) WITH (format_version = 3);

-- query 24
-- @skip_result_check=true
USE ${case_db};
insert into array_top_n values
ROW(1, [1]),
ROW(2, [5, 6]),
ROW(3, [2, 3, 4]),
ROW(4, [12, 13, 14, 15]),
ROW(5, [7, 8, 9, 10, 11]);

-- query 25
USE ${case_db};
select * from array_top_n order by c2[1];

-- query 26
USE ${case_db};
select * from array_top_n order by c2[1] OFFSET 1
LIMIT 10;

-- query 27
USE ${case_db};
select * from array_top_n order by c2[1] OFFSET 2
LIMIT 10;

-- query 28
USE ${case_db};
select * from array_top_n order by c2[1] OFFSET 3
LIMIT 10;

-- query 29
USE ${case_db};
select * from array_top_n order by c2[1] OFFSET 4
LIMIT 10;

-- query 30
-- @skip_result_check=true
USE ${case_db};
select * from array_top_n order by c2[1] OFFSET 5
LIMIT 10;

-- name: testArrayExpr
-- query 31
-- @skip_result_check=true
USE ${case_db};
CREATE TABLE array_exprr
    (
    c1 int not null,
    c2 int not null
    ) WITH (format_version = 3);

-- query 32
-- @skip_result_check=true
USE ${case_db};
insert into array_exprr SELECT generate_series, generate_series FROM TABLE(sequence(1,  13336)) AS generate_series(generate_series);

-- query 33
USE ${case_db};
select count([CAST(if(c2 is null, c1 + c2, 0) as DECIMAL(38,0)) + if(c1 is null, c2 ,0)] is null) from array_exprr;

-- name: testEmptyArray
-- query 34
-- @expect_trino_error=AMBIGUOUS_FUNCTION_CALL,USER_ERROR,2
USE ${case_db};
with t0 as (
    select c1 from (values ROW([])) as t(c1)
)
select 
concat(c1, [1])
from t0;

-- query 35
-- @expect_trino_error=AMBIGUOUS_FUNCTION_CALL,USER_ERROR,2
USE ${case_db};
with t0 as (
    select c1 from (values ROW([])) as t(c1)
)
select 
concat([1], c1)
from t0;

-- query 36
USE ${case_db};
select concat(c1, [[]])
from (select c1 from (values ROW([])) as t(c1)) t;

-- query 37
-- @expect_trino_error=AMBIGUOUS_FUNCTION_CALL,USER_ERROR,2
USE ${case_db};
select concat(c1, [[1]])
from (select c1 from (values ROW([])) as t(c1)) t;

-- query 38
-- @expect_trino_error=AMBIGUOUS_FUNCTION_CALL,USER_ERROR,2
USE ${case_db};
select concat(c1, [[1]])
from (select c1 from (values ROW([[]])) as t(c1)) t;

-- query 39
USE ${case_db};
select concat(c1, [MAP(ARRAY['a'], ARRAY[1])])
from (select c1 from (values ROW([map()])) as t(c1)) t;

-- query 40
-- @expect_trino_error=AMBIGUOUS_FUNCTION_CALL,USER_ERROR,2
USE ${case_db};
select concat(c1, [MAP(ARRAY['a'], ARRAY[1])])
from (select c1 from (values ROW([])) as t(c1)) t;

-- query 41
-- @expect_trino_error=AMBIGUOUS_FUNCTION_CALL,USER_ERROR,2
USE ${case_db};
select concat(c1, [CAST(ROW(1,2,3) AS ROW(a INTEGER,b INTEGER,c INTEGER))])
from (select c1 from (values ROW([])) as t(c1)) t;

-- query 42
-- @skip_result_check=true
USE ${case_db};
CREATE TABLE "t2" (
  "pk" BIGINT NOT NULL,
  "aas_1" array<array<array<varchar(65533)>>>,
  "aad_1" array<array<array<DECIMAL(26,2)>>>
) WITH (format_version = 3);

-- query 43
-- @skip_result_check=true
USE ${case_db};
insert into t2 VALUES ROW(1, ARRAY[ARRAY[ARRAY['10'], ARRAY['20'], ARRAY['30']], ARRAY[ARRAY['60'], ARRAY['5'], ARRAY['4']], ARRAY[ARRAY['-100', '-2'], ARRAY['-20', '10'], ARRAY['100', '23']]], ARRAY[ARRAY[ARRAY[DECIMAL '1.00'], ARRAY[DECIMAL '2.00'], ARRAY[DECIMAL '3.00']], ARRAY[ARRAY[DECIMAL '6.00'], ARRAY[DECIMAL '5.00'], ARRAY[DECIMAL '4.00']], ARRAY[ARRAY[(- (DECIMAL '1.00')), (- (DECIMAL '2.00'))], ARRAY[(- (DECIMAL '2.00')), DECIMAL '10.00'], ARRAY[DECIMAL '100.00', DECIMAL '23.00']]]);

-- query 44
USE ${case_db};
SELECT aad_1 <> CAST(aas_1 AS ARRAY(ARRAY(ARRAY(DECIMAL(26,2))))) FROM t2;

-- name: test_array_generate
-- query 45
USE ${case_db};
select sequence(1, cardinality([1,2,3]),1);

-- query 46
USE ${case_db};
select sequence(1, NULL,1);

-- query 47
USE ${case_db};
select sequence(NULL,1,1);

-- query 48
USE ${case_db};
select sequence(1,1,NULL);

-- query 49
USE ${case_db};
select sequence(1,9);

-- query 50
USE ${case_db};
select sequence(9,1);

-- query 51
USE ${case_db};
select sequence(1, 9);

-- query 52
USE ${case_db};
select sequence(3,3);

-- query 53
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR,2
USE ${case_db};
SELECT sequence(3, 2, 1);

-- query 54
USE ${case_db};
SELECT sequence(DATE '2025-10-01', DATE '2025-10-05');

-- query 55
USE ${case_db};
SELECT sequence(DATE '2025-10-01', DATE '2025-10-05', INTERVAL '1' DAY);

-- query 56
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR,2
USE ${case_db};
SELECT sequence(DATE '2025-10-01', DATE '2025-10-05', INTERVAL '0' DAY);

-- query 57
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR,2
USE ${case_db};
SELECT sequence(DATE '2025-10-01', BIGINT '10000', INTERVAL '0' DAY);

-- query 58
USE ${case_db};
SELECT sequence(DATE '2025-10-01', TRY_CAST('abc' AS DATE), INTERVAL '1' DAY);

-- query 59
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR,2
USE ${case_db};
SELECT sequence(DATE '2025-10-01', DATE '2025-10-05', INTERVAL '-1' DAY);

-- query 60
USE ${case_db};
SELECT sequence(DATE '2025-10-01', DATE '2025-10-05', INTERVAL '1' DAY);

-- query 61
USE ${case_db};
SELECT sequence(TIMESTAMP '2025-10-01 00:00:00', TIMESTAMP '2025-10-05 00:00:00', INTERVAL '1' DAY);

-- query 62
USE ${case_db};
SELECT sequence(DATE '2025-10-01', DATE '2027-10-05', INTERVAL '1' YEAR);

-- query 63
USE ${case_db};
SELECT sequence(DATE '2025-10-01', DATE '2027-10-05', INTERVAL '3' MONTH);

-- query 64
USE ${case_db};
SELECT sequence(DATE '2025-10-01', DATE '2026-10-05', INTERVAL '2' MONTH);

-- query 65
USE ${case_db};
SELECT sequence(DATE '2025-10-01', DATE '2025-12-05', INTERVAL '14' DAY);

-- query 66
USE ${case_db};
SELECT sequence(DATE '2025-10-01', DATE '2025-10-05', INTERVAL '2' DAY);

-- query 67
USE ${case_db};
SELECT sequence(TIMESTAMP '2025-10-01 14:28:31', TIMESTAMP '2025-10-01 23:12:36', INTERVAL '3' HOUR);

-- query 68
USE ${case_db};
SELECT sequence(TIMESTAMP '2025-10-01 14:28:31', TIMESTAMP '2025-10-01 15:12:36', INTERVAL '8' MINUTE);

-- query 69
USE ${case_db};
SELECT sequence(TIMESTAMP '2025-10-01 14:28:31', TIMESTAMP '2025-10-01 14:29:36', INTERVAL '10' SECOND);

-- query 70
USE ${case_db};
SELECT sequence(TIMESTAMP '2025-10-01 14:28:31', TIMESTAMP '2025-10-01 14:28:34', INTERVAL '0.500' SECOND);

-- query 71
USE ${case_db};
SELECT sequence(TIMESTAMP '2025-10-01 14:28:31', TIMESTAMP '2025-10-01 14:28:32.800000', INTERVAL '0.500' SECOND);

-- query 72
USE ${case_db};
SELECT sequence(DATE '2027-10-05', DATE '2025-10-01', INTERVAL '-1' YEAR);

-- query 73
USE ${case_db};
SELECT sequence(DATE '2027-10-05', DATE '2025-10-01', INTERVAL '-3' MONTH);

-- query 74
USE ${case_db};
SELECT sequence(DATE '2026-10-05', DATE '2025-10-01', INTERVAL '-2' MONTH);

-- query 75
USE ${case_db};
SELECT sequence(DATE '2025-12-05', DATE '2025-10-01', INTERVAL '-14' DAY);

-- query 76
USE ${case_db};
SELECT sequence(DATE '2025-10-05', DATE '2025-10-01', INTERVAL '-2' DAY);

-- query 77
USE ${case_db};
SELECT sequence(TIMESTAMP '2025-10-01 23:12:36', TIMESTAMP '2025-10-01 14:28:31', INTERVAL '-3' HOUR);

-- query 78
USE ${case_db};
SELECT sequence(TIMESTAMP '2025-10-01 15:12:36', TIMESTAMP '2025-10-01 14:28:31', INTERVAL '-8' MINUTE);

-- query 79
USE ${case_db};
SELECT sequence(TIMESTAMP '2025-10-01 14:29:36', TIMESTAMP '2025-10-01 14:28:31', INTERVAL '-10' SECOND);

-- query 80
USE ${case_db};
SELECT sequence(TIMESTAMP '2025-10-01 14:28:34', TIMESTAMP '2025-10-01 14:28:31', INTERVAL '-0.500' SECOND);

-- query 81
USE ${case_db};
SELECT sequence(TIMESTAMP '2025-10-01 14:28:32.800000', TIMESTAMP '2025-10-01 14:28:31', INTERVAL '-0.500' SECOND);

-- query 82
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR,2
USE ${case_db};
SELECT sequence(DATE '2025-10-05', DATE '2025-10-01', INTERVAL '1' DAY);

-- query 83
USE ${case_db};
SELECT sequence(TIMESTAMP '2025-10-01 14:28:32.800000', TIMESTAMP '2025-10-01 14:28:31', CAST(NULL AS INTERVAL DAY TO SECOND));

-- name: test_array_repeat
-- query 84
USE ${case_db};
select repeat(1,5);

-- query 85
USE ${case_db};
select repeat([1,2],3);

-- query 86
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR,2
USE ${case_db};
SELECT repeat(1, -1);

-- query 87
-- @skip_result_check=true
USE ${case_db};
CREATE TABLE IF NOT EXISTS repeat_test (COLA INT, COLB INT) WITH (format_version = 3);

-- query 88
-- @skip_result_check=true
USE ${case_db};
INSERT INTO repeat_test (COLA, COLB) VALUES ROW(1, 3), ROW(NULL, 3), ROW(2, NULL);

-- query 89
USE ${case_db};
SELECT repeat(COLA, COLB) FROM repeat_test ORDER BY COLA;

-- name: test_array_flatten
-- query 90
USE ${case_db};
select flatten([[1, 2], [1, 4]]);

-- query 91
USE ${case_db};
select flatten([[[1],[2]],[[3],[4]]]);

-- query 92
-- @skip_result_check=true
USE ${case_db};
CREATE TABLE IF NOT EXISTS flatten_test (COLA INT, COLB ARRAY<ARRAY<INT>>) WITH (format_version = 3);

-- query 93
-- @skip_result_check=true
USE ${case_db};
INSERT INTO flatten_test (COLA, COLB) VALUES ROW(1, [[1, 2], [1, 4]]), ROW(2, NULL), ROW(3, [[5], [6, 7, 8], [9]]), ROW(4, [[2, 3], [4, 5, 6], NULL]);

-- query 94
USE ${case_db};
SELECT flatten(COLB) FROM flatten_test ORDER BY COLA;

-- query 95
USE ${case_db};
SELECT slice(flatten(COLB), 1, 2) FROM flatten_test ORDER BY COLA;

-- query 96
USE ${case_db};
SELECT flatten(slice(COLB, 1, 2)) FROM flatten_test ORDER BY COLA;

-- query 97
-- @skip_result_check=true
USE ${case_db};
CREATE TABLE IF NOT EXISTS flatten_one_layer_arr_test (COLA INT, COLB ARRAY<INT>) WITH (format_version = 3);

-- query 98
-- @skip_result_check=true
USE ${case_db};
INSERT INTO flatten_one_layer_arr_test (COLA, COLB) VALUES ROW(1, [1, 2, 3]);

-- query 99
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR,2
USE ${case_db};
SELECT flatten(COLB) FROM flatten_one_layer_arr_test ORDER BY COLA;

-- query 100
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR,2
USE ${case_db};
SELECT slice(flatten(COLB), 1, 2) FROM flatten_one_layer_arr_test ORDER BY COLA;

-- query 101
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR,2
USE ${case_db};
SELECT flatten(slice(COLB, 1, 2)) FROM flatten_one_layer_arr_test ORDER BY COLA;

-- name: null_or_empty
-- query 102
-- @skip_result_check=true
USE ${case_db};
CREATE TABLE IF NOT EXISTS null_or_empty_test (COLA INT, COLB ARRAY<INT>) WITH (format_version = 3);

-- query 103
-- @skip_result_check=true
USE ${case_db};
INSERT INTO null_or_empty_test (COLA, COLB) VALUES ROW(1, []), ROW(2, NULL), ROW(3, [1,2]);

-- query 104
-- @skip_result_check=true
-- A catalog that cannot hold views cannot answer view enumeration, so
-- DROP DATABASE ... FORCE is refused here rather than silently assuming
-- the namespace holds none. Drop the tables explicitly instead.
USE ${case_db};
DROP TABLE IF EXISTS array_data_type;
DROP TABLE IF EXISTS array_data_type_1;
DROP TABLE IF EXISTS array_top_n;
DROP TABLE IF EXISTS array_exprr;
DROP TABLE IF EXISTS t2;
DROP TABLE IF EXISTS repeat_test;
DROP TABLE IF EXISTS flatten_test;
DROP TABLE IF EXISTS flatten_one_layer_arr_test;
DROP TABLE IF EXISTS null_or_empty_test;
