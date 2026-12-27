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

-- Test Objective:
-- 1. Validate any_value() aggregate with complex types: ARRAY, MAP, STRUCT (nested).
-- 2. Cover group-by any_value, literal any_value, and error paths:
--    any_value(distinct ...) syntax error, any_value() as window function not supported.

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.sc3 (
  "v1" BIGINT,
  "a1" ARRAY<INT> ,
  "a2" ARRAY<ROW(a INT, b INT)> ,
  "m1" MAP<INT, INT> ,
  "m2" MAP<INT, ROW(c INT, b ARRAY<INT>)> ,
  "s1" ROW(s1 int, s2 ARRAY<ROW(a int, b int)>, s3 MAP<INT, INT>, s4 ROW(e INT, f INT))
) WITH (format_version = 3);

CREATE TABLE ${case_db}.t0 (
  "v1" BIGINT,
  "v2" BIGINT NOT NULL,
  "v3" VARCHAR,
  "v4" VARCHAR NOT NULL
) WITH (format_version = 3);

insert into ${case_db}.sc3 values ROW(1, [1,2,3],[row(1,11),row(2,21),row(3,31)], MAP(ARRAY[1, 2], ARRAY[11, 21]), MAP(ARRAY[1, 2], ARRAY[row(11, [111, 221, 331]), row(22, [221, 221, 331])]), row(1, [row(1,1), row(2,1)], MAP(ARRAY[1, 2], ARRAY[11, 21]), row(1,1)));
insert into ${case_db}.sc3 values ROW(2, [2,2,3],[row(1,12),row(2,22),row(3,32)], MAP(ARRAY[1, 2], ARRAY[12, 22]), MAP(ARRAY[1, 2], ARRAY[row(12, [112, 222, 332]), row(22, [222, 222, 332])]), row(1, [row(1,2), row(2,2)], MAP(ARRAY[1, 2], ARRAY[12, 22]), row(1,2)));
insert into ${case_db}.sc3 values ROW(3, [3,2,3],[row(1,13),row(2,23),row(3,33)], MAP(ARRAY[1, 2], ARRAY[13, 23]), MAP(ARRAY[1, 2], ARRAY[row(13, [113, 223, 333]), row(22, [223, 223, 333])]), row(1, [row(1,3), row(2,3)], MAP(ARRAY[1, 2], ARRAY[13, 23]), row(1,3)));
insert into ${case_db}.sc3 values ROW(1, [4,2,3],[row(1,14),row(2,24),row(3,34)], MAP(ARRAY[1, 2], ARRAY[14, 24]), MAP(ARRAY[1, 2], ARRAY[row(14, [114, 224, 334]), row(22, [224, 224, 334])]), row(1, [row(1,4), row(2,4)], MAP(ARRAY[1, 2], ARRAY[14, 24]), row(1,4)));
insert into ${case_db}.sc3 values ROW(2, [5,2,3],[row(1,15),row(2,25),row(3,35)], MAP(ARRAY[1, 2], ARRAY[15, 25]), MAP(ARRAY[1, 2], ARRAY[row(15, [115, 225, 335]), row(22, [225, 225, 335])]), row(1, [row(1,5), row(2,5)], MAP(ARRAY[1, 2], ARRAY[15, 25]), row(1,5)));
insert into ${case_db}.sc3 values ROW(3, [6,2,3],[row(1,16),row(2,26),row(3,36)], MAP(ARRAY[1, 2], ARRAY[16, 26]), MAP(ARRAY[1, 2], ARRAY[row(16, [116, 226, 336]), row(22, [226, 226, 336])]), row(1, [row(1,6), row(2,6)], MAP(ARRAY[1, 2], ARRAY[16, 26]), row(1,6)));
insert into ${case_db}.sc3 values ROW(1, [7,2,3],[row(1,17),row(2,27),row(3,37)], MAP(ARRAY[1, 2], ARRAY[17, 27]), MAP(ARRAY[1, 2], ARRAY[row(17, [117, 227, 337]), row(22, [227, 227, 337])]), row(1, [row(1,7), row(2,7)], MAP(ARRAY[1, 2], ARRAY[17, 27]), row(1,7)));
insert into ${case_db}.sc3 values ROW(2, [8,2,3],[row(1,18),row(2,28),row(3,38)], MAP(ARRAY[1, 2], ARRAY[18, 28]), MAP(ARRAY[1, 2], ARRAY[row(18, [118, 228, 338]), row(22, [228, 228, 338])]), row(1, [row(1,8), row(2,8)], MAP(ARRAY[1, 2], ARRAY[18, 28]), row(1,8)));
insert into ${case_db}.sc3 values ROW(3, [9,2,3],[row(1,19),row(2,29),row(3,39)], MAP(ARRAY[1, 2], ARRAY[19, 29]), MAP(ARRAY[1, 2], ARRAY[row(19, [119, 229, 339]), row(22, [229, 229, 339])]), row(1, [row(1,9), row(2,9)], MAP(ARRAY[1, 2], ARRAY[19, 29]), row(1,9)));
insert into ${case_db}.sc3 values ROW(4, [9,2,3],NULL, NULL, NULL, NULL);
insert into ${case_db}.sc3 values ROW(4, [9,2,3],NULL, NULL, NULL, NULL);
insert into ${case_db}.sc3 values ROW(4, [9,2,3],NULL, NULL, NULL, NULL);
insert into ${case_db}.sc3 values ROW(4, [9,2,3],NULL, NULL, NULL, NULL);
insert into ${case_db}.sc3 values ROW(4, [9,2,3],NULL, NULL, NULL, NULL);

insert into ${case_db}.t0 values ROW(1, 1, '1', '1');
insert into ${case_db}.t0 values ROW(2, 2, '2', '2');
insert into ${case_db}.t0 values ROW(3, 3, '3', '3');
insert into ${case_db}.t0 values ROW(1, 1, '1', '1');
insert into ${case_db}.t0 values ROW(2, 2, '2', '2');
insert into ${case_db}.t0 values ROW(3, 3, '3', '3');
insert into ${case_db}.t0 values ROW(1, 1, '1', '1');
insert into ${case_db}.t0 values ROW(2, 2, '2', '2');
insert into ${case_db}.t0 values ROW(3, 3, '3', '3');
insert into ${case_db}.t0 values ROW(11, 11, '1', '11');
insert into ${case_db}.t0 values ROW(22, 22, '1', '22');
insert into ${case_db}.t0 values ROW(33, 33, '1', '33');
insert into ${case_db}.t0 values ROW(11, 11, NULL, '11');
insert into ${case_db}.t0 values ROW(22, 22, NULL, '22');
insert into ${case_db}.t0 values ROW(33, 33, NULL, '33');

-- query 2
-- any_value of all complex columns from sc3: result is non-deterministic
-- @skip_result_check=true
select any_value(v1), any_value(a1), any_value(a2), any_value(m1), any_value(m2), any_value(s1) from ${case_db}.sc3;

-- query 3
-- any_value with group by: result depends on which row is picked
-- @skip_result_check=true
select any_value(a1), any_value(a2), any_value(m1), any_value(m2), any_value(s1) from ${case_db}.sc3 where v1 = 2 group by v1;

-- query 4
-- any_value where v1=4 always has NULL complex columns; a1=[9,2,3]
select any_value(a1), any_value(a2), any_value(m1), any_value(m2), any_value(s1) from ${case_db}.sc3 where v1 = 4;

-- query 5
-- any_value on scalar columns from t0: non-deterministic
-- @skip_result_check=true
select any_value(v1), any_value(v2), any_value(v3), any_value(v4) from ${case_db}.t0;

-- query 6
-- any_value of literal constants: deterministic
select any_value(12), any_value(123), any_value('a') from ${case_db}.t0;

-- query 7
-- any_value of literal complex values: always same result
SELECT any_value(ARRAY[9, 2, 3]),
       any_value(CAST(MAP(ARRAY[1, 2], ARRAY[ROW(19, ARRAY[119, 229, 339]), ROW(22, ARRAY[229, 229, 339])])
                      AS MAP(INTEGER, ROW(col1 INTEGER, col2 ARRAY(INTEGER))))),
       any_value(CAST(ROW(1, ARRAY[ROW(1, 9), ROW(2, 9)], MAP(ARRAY[1, 2], ARRAY[19, 29]), ROW(1, 9))
                      AS ROW(col1 INTEGER, col2 ARRAY(ROW(col1 INTEGER, col2 INTEGER)),
                             col3 MAP(INTEGER, INTEGER), col4 ROW(col1 INTEGER, col2 INTEGER))))
FROM ${case_db}.sc3;

-- query 8
-- any_value(distinct ...) is a syntax error
-- @expect_error=Getting syntax error
select any_value(distinct v1) from ${case_db}.t0;

-- query 9
-- The BIGINT any_value window overload has no installed implementation.
-- @expect_sql_code=sql.analyze.unavailable_implementation
-- @expect_error=builtin.aggregate/any_value/(any)->derived
select v1, v3, any_value(v2) over (partition by v3) from ${case_db}.t0;
