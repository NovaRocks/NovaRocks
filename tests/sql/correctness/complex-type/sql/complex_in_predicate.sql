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
-- 1. Validate IN/NOT IN predicate with complex types: JSON, ARRAY, MAP, STRUCT.
-- 2. Cover NULL handling, empty arrays/maps, nested complex types in IN lists.
-- 3. Cover JSON subquery predicates and type mismatch error paths for each type.

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.sc2 (
  "v1" BIGINT,
  "js" VARCHAR ,
  "array1" ARRAY<INT> ,
  "array2" ARRAY<MAP<INT, INT>> ,
  "array3" ARRAY<ROW(a INT, b INT)> ,
  "map1" MAP<INT, INT> ,
  "map2" MAP<INT, ARRAY<INT>> ,
  "map3" MAP<INT, ROW(c INT, b INT)> ,
  "st1" ROW(s1 int, s2 ARRAY<INT>, s3 MAP<INT, INT>, s4 ROW(e INT, f INT))
) WITH (format_version = 3);

insert into ${case_db}.sc2 values ROW(0, null, null, null, null, null, null, null, null);
insert into ${case_db}.sc2 values (2, json_object('a': null), [1,3,2], [MAP(ARRAY[-1], ARRAY[null])], [row(1, 2)], MAP(ARRAY[2], ARRAY[null]), MAP(ARRAY[2, 1], ARRAY[[2,3,4], [1,2,3]]), MAP(ARRAY[2, 1], ARRAY[row(2,4), row(1,2)]), row(1, [2,1,3], MAP(ARRAY[2, 1], ARRAY[2, 1]), null));
insert into ${case_db}.sc2 values (3, json_object('a': 1,'b':2), [1,2,3], [],               [row(1, 2)], MAP(ARRAY[2, 1, 3], ARRAY[20, null, 30]), MAP(ARRAY[2, 1], ARRAY[[3,2,4], [1,2,3]]), MAP(ARRAY[2, 1], ARRAY[row(2,4), row(1,2)]), row(1, [2,1,3], MAP(ARRAY[1, 2], ARRAY[1, 2]), row(3, 2)));
insert into ${case_db}.sc2 values (4, json_object('a' VALUE 1), [1,2,3], [MAP(ARRAY[2, -1], ARRAY[20, 10])],       [row(1, 3)], map(), MAP(ARRAY[2, 1], ARRAY[[3,2,4], [1,2,3]]), MAP(ARRAY[2, 1], ARRAY[row(2,4), row(1,null)]), row(1, null, MAP(ARRAY[1, 2], ARRAY[1, 2]), row(1, 2)));
insert into ${case_db}.sc2 values (5, json_object('a': 1,'b':null), [1,2,3], [null],       [row(1, 2)], MAP(ARRAY[1, 2, -1], ARRAY[10, 20, 40]), MAP(ARRAY[1, 2], ARRAY[[1,2,3], [2,3,4]]), map(), row(1, [], MAP(ARRAY[1, 2], ARRAY[1, null]), row(null, 2)));
insert into ${case_db}.sc2 values (6, json_object('a': 1,'b':3), [1,3,2], [map()],       [row(1, 2)], MAP(ARRAY[1, 2, 4], ARRAY[10, 20, 40]), MAP(ARRAY[1, 2], ARRAY[[2,1,3], [2,3,4]]), MAP(ARRAY[1, 2], ARRAY[row(2,3), row(2,3)]), row(1, [null], map(), row(1, 2)));
insert into ${case_db}.sc2 values (7, json_object('a': 1, 'b':4), [2,1,3], [MAP(ARRAY[1, 3, 2], ARRAY[10, 30, 20])], [], map(), MAP(ARRAY[1, 2], ARRAY[[2,1,3], [2,4,3]]), MAP(ARRAY[1, 2], ARRAY[row(2,3), row(2,4)]), row(1, [1,2,3], MAP(ARRAY[2], ARRAY[null]), row(1, 2)));
insert into ${case_db}.sc2 values (8, json_object('a': 1, 'c': null), [2,1,3], [MAP(ARRAY[1, 3, 2], ARRAY[10, 30, 20])], [null], MAP(ARRAY[2, 1, 3], ARRAY[20, 10, 30]), MAP(ARRAY[1, -1], ARRAY[[1,2,3], [2,4,3]]), MAP(ARRAY[-1], ARRAY[row(2,4)]), row(1, null, MAP(ARRAY[2, 3, 1], ARRAY[2, 3, 1]), row(1, 2)));
insert into ${case_db}.sc2 values (9, json_object('a': 1), [],      [MAP(ARRAY[1, 3, 2], ARRAY[10, 30, 20])], [row(1, 2),null], MAP(ARRAY[1, 2, 3], ARRAY[10, 20, 30]), MAP(ARRAY[1, 2], ARRAY[[1,2,3], [2,4,3]]), MAP(ARRAY[1, 2], ARRAY[row(1,3), row(2,4)]), row(1, [1,2,3], MAP(ARRAY[2, 3, 1], ARRAY[2, 3, 1]), null));
insert into ${case_db}.sc2 values (10, json_object('a': NULL), [1,2,null], [MAP(ARRAY[2, 1, -1], ARRAY[20, 10, 30])], [row(1, 2)], MAP(ARRAY[1, 4], ARRAY[10, 40]), MAP(ARRAY[2, 1], ARRAY[[2,null,4], [1,2,null]]), MAP(ARRAY[-1], ARRAY[null]), row(1, [2,1,null], MAP(ARRAY[2, 1], ARRAY[2, 1]), row(null, 2)));
insert into ${case_db}.sc2 values (11, json_object('': 2), [2,1,null], [MAP(ARRAY[2, 1, -1], ARRAY[20, 10, 30])], [row(1, null)], map(), MAP(ARRAY[2, 1], ARRAY[[2,null,4], [1,2,null]]), MAP(ARRAY[2, 1], ARRAY[row(2,4), row(1,2)]), row(1, [2,1,null], null, row(null, 2)));
insert into ${case_db}.sc2 values ROW(12, json_format(json_parse('{}')), [1,2],  [MAP(ARRAY[2, 1, -1], ARRAY[20, 10, 30])], [row(1, 2)], MAP(ARRAY[2, 1, -1], ARRAY[20, 10, 30]), MAP(ARRAY[2, 1], ARRAY[[2,null,4], [1,2,null]]), MAP(ARRAY[2, 1], ARRAY[row(2,4), row(1,2)]), row(1, [null], MAP(ARRAY[-1, 1], ARRAY[2, 1]), row(null, 2)));
insert into ${case_db}.sc2 values ROW(13, null, [],     [MAP(ARRAY[2, 1], ARRAY[20, 10])],       [row(1, 2)], MAP(ARRAY[2, 1, -1], ARRAY[20, 10, 30]), MAP(ARRAY[2, 1], ARRAY[[null,2,4], [1,2,null]]), MAP(ARRAY[2, 1], ARRAY[row(2,4), row(1,2)]), row(1, [2,1,null], MAP(ARRAY[1, 2], ARRAY[1, 2]), row(null, 2)));

-- query 2
-- JSON IN predicate
select json_parse(js) in (json_parse('{}'),json_object('a':1 RETURNING JSON)) from ${case_db}.sc2 order by 1;

-- query 3
select json_parse(js) not in (json_parse('{}'),json_object('a':1 RETURNING JSON)) from ${case_db}.sc2 order by 1;

-- query 4
select json_parse('{}') in (json_parse(js),json_object('a':1 RETURNING JSON)) from ${case_db}.sc2 order by 1;

-- query 5
select json_parse('{}') not in (json_parse(js),json_object('a':1 RETURNING JSON)) from ${case_db}.sc2 order by 1;

-- query 6
select json_parse(js) in (null,json_object('a':1 RETURNING JSON)) from ${case_db}.sc2 order by 1;

-- query 7
select json_parse(js) not in (null) from ${case_db}.sc2 order by 1;

-- query 8
select null in (json_parse(js),json_object('a':1 RETURNING JSON)) from ${case_db}.sc2 order by 1;

-- query 9
select null not in (json_parse(js), json_object('a':3 RETURNING JSON)) from ${case_db}.sc2 order by 1;

-- query 10
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR,1
select json_parse(js) in (1,3,json_object('a':2 RETURNING JSON)) from ${case_db}.sc2 order by 1;

-- query 11
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR,1
select json_parse(js) not in (2,3) from ${case_db}.sc2 order by 1;

-- query 12
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR,1
select json_parse(js) in (1,3,v1,json_object('a':11 RETURNING JSON)) from ${case_db}.sc2 order by 1;

-- query 13
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR,1
select json_parse(js) not in (2,3,v1) from ${case_db}.sc2 order by 1;

-- query 14
select json_parse(js) in (json_object('a': 1 RETURNING JSON),json_object('ab': 12, 'bc':4 RETURNING JSON),json_object('ab': 14 RETURNING JSON),json_object('ac': 15, '6b':46 RETURNING JSON)) from ${case_db}.sc2 order by 1;

-- query 15
select json_parse(js) not in (json_object('a': 1 RETURNING JSON),json_object('ab': 13, 'b':4 RETURNING JSON) ) from ${case_db}.sc2 order by 1;

-- query 16
-- JSON subquery predicate.
select json_parse(js) not in (select json_parse(js) from ${case_db}.sc2 where v1>3) from ${case_db}.sc2;

-- query 17
-- JSON subquery predicate.
select json_parse(js) in (select json_parse(js) from ${case_db}.sc2 where v1>3) from ${case_db}.sc2;

-- query 18
-- @non_trino=Trino treats a NULL inside the compared value as unequal; NovaRocks keeps the NULL result of =.
-- ARRAY IN predicates
select array1 in ([],[1]) from ${case_db}.sc2 order by v1;

-- query 19
-- @non_trino=Trino treats a NULL inside the compared value as unequal; NovaRocks keeps the NULL result of =.
select array1 not in ([],[1]) from ${case_db}.sc2 order by v1;

-- query 20
select array1 in ([null],[]) from ${case_db}.sc2 order by v1;

-- query 21
select array1 not in ([null],[3]) from ${case_db}.sc2 order by v1;

-- query 22
select array1 in ([1,null,2],[]) from ${case_db}.sc2 order by v1;

-- query 23
select array1 not in ([1,null,2],[]) from ${case_db}.sc2 order by v1;

-- query 24
select [] in (array1), [] not in (array1), [null] in (array1), [null] not in (array1),[] in (array2), [] not in (array2), [null] in (array2), [null] not in (array2),[] in (array3), [] not in (array3), [null] in (array3), [null] not in (array3) from ${case_db}.sc2 order by 1, v1;

-- query 25
-- @non_trino=Trino treats a NULL inside the compared value as unequal; NovaRocks keeps the NULL result of =.
select array2 in ([],[map()]),  array2 in ([null],[MAP(ARRAY[1], ARRAY[3])]), array2 in ([MAP(ARRAY[1, 3, 2], ARRAY[10, 30, 20])], [map()])  from ${case_db}.sc2 order by 1, v1;

-- query 26
-- @non_trino=Trino treats a NULL inside the compared value as unequal; NovaRocks keeps the NULL result of =.
select array2 not in ([],[map()]),  array2 not in ([null],[MAP(ARRAY[1], ARRAY[3])]), array2 not in ([MAP(ARRAY[1, 3, 2], ARRAY[10, 30, 20])], [MAP(ARRAY[3], ARRAY[3])])  from ${case_db}.sc2 order by 1, v1;

-- query 27
select array3 in ([]), array3 not in ([]), array3 in ([null]), array3 not in ([null]), array3 in ([row(1, 2)], [null]), array3 not in ([row(1, 2)], [null]) from ${case_db}.sc2 order by 1,2,3,4,5,6;

-- query 28
select array1 in (null), array1 not in (null), array2 in (null), array2 not in (null), array3 in (null), array3 not in (null) from ${case_db}.sc2 order by 1;

-- query 29
select null in (array1), null not in (array1), null in (array2), null not in (array2), null in (array3), null not in (array3) from ${case_db}.sc2 order by 1;

-- query 30
-- Type mismatch: ARRAY<INT> vs type from array<map>
-- @expect_error=of in predict are not compatible
select array2 in (map()) from ${case_db}.sc2 order by 1;

-- query 31
-- Type mismatch: ARRAY<STRUCT> vs INT
-- @expect_error=in predicate type
select array3 in (33,1) from ${case_db}.sc2 order by 1;

-- query 32
-- MAP IN predicates
select map1 in (map()), map1 not in (map()), map2 in (map()), map2 not in (map()), map3 in (map()), map3 not in (map()) from ${case_db}.sc2 order by 1, v1;

-- query 33
select map1 in (null), map1 not in (null), map2 in (null), map2 not in (null), map3 in (null), map3 not in (null) from ${case_db}.sc2 order by 1;

-- query 34
select null in (map1), null not in (map1), null in (map2), null not in (map2), null in (map3), null not in (map3) from ${case_db}.sc2 order by 1;

-- query 35
select map() in (map1), map() not in (map1), map() in (map2), map() not in (map2), map() in (map3), map() not in (map3) from ${case_db}.sc2 order by 1, v1;

-- query 36
-- @non_trino=Trino treats a NULL inside the compared value as unequal; NovaRocks keeps the NULL result of =.
select map1 in (MAP(ARRAY[1, 2, 4], ARRAY[10, 20, 40]), map()), map2 in (MAP(ARRAY[2, 1], ARRAY[[2,3,4], [1,2,3]]), MAP(ARRAY[2, 1], ARRAY[[2,3,4], [1,22,3]])), map3 not in (MAP(ARRAY[2, 1], ARRAY[row(2,4), row(1,2)]),MAP(ARRAY[2, 1], ARRAY[row(2,4), row(1,22)])) from ${case_db}.sc2 order by 1, v1;

-- query 37
select map2 not in (MAP(ARRAY[2, 1], ARRAY[[2,3,4], [1,2,3]]),null), map3 in (MAP(ARRAY[2, 1], ARRAY[row(2,4), row(1,2)]), null) from ${case_db}.sc2 order by 1, v1;

-- query 38
select map2 in (MAP(ARRAY[1, 2], ARRAY[[1,2,null], [2,4,null]]),MAP(ARRAY[2, 1], ARRAY[[2,3,4], [1,2,3]])) from ${case_db}.sc2 order by 1;

-- query 39
select map2 not in (MAP(ARRAY[1, 2], ARRAY[[1,2,null], [2,4,null]]),MAP(ARRAY[2, 1], ARRAY[[2,3,4], [1,2,3]])) from ${case_db}.sc2 order by 1;

-- query 40
-- Compare the original keys and values as text explicitly.
select CAST(map1 AS MAP(VARCHAR, VARCHAR)) in (MAP(ARRAY['a'], ARRAY['b'])) from ${case_db}.sc2 order by 1;

-- query 41
-- Compare text keys while preserving the integer ARRAY values.
select CAST(map2 AS MAP(VARCHAR, ARRAY(INTEGER))) in (MAP(ARRAY['2'], ARRAY[[3]])) from ${case_db}.sc2 order by 1;

-- query 42
-- Type mismatch: MAP<INT,INT> vs double
-- @expect_error=in predicate type
select map1 in (2,3) from ${case_db}.sc2 order by 1;

-- query 43
-- STRUCT IN predicates
select st1 in (null), st1 not in (null) from ${case_db}.sc2 order by 1;

-- query 44
select null in (st1), null not in (st1) from ${case_db}.sc2 order by 1;

-- query 45
-- row(null,null) inferred as struct<col1 bool, col2 bool> (2 fields), incompatible with st1 (4 fields)
-- @expect_error=of in predict are not compatible
select st1 in (row(null, null)), st1 not in (row(null,null)) from ${case_db}.sc2 order by 1;

-- query 46
-- row(null,null) inferred as struct<col1 bool, col2 bool> (2 fields), incompatible with st1 (4 fields)
-- @expect_error=of in predict are not compatible
select row(null,null) in (st1), row(null,null) not in (st1) from ${case_db}.sc2 order by 1;

-- query 47
-- @non_trino=Trino treats a NULL inside the compared value as unequal; NovaRocks keeps the NULL result of =.
select st1 in (row(1, [2,1,3], MAP(ARRAY[1, 2], ARRAY[1, 2]), row(3, 2)), row(12, [2,null,3], MAP(ARRAY[11, 2], ARRAY[1, 2]), row(31, 2))) from ${case_db}.sc2 order by 1;

-- query 48
-- @non_trino=Trino treats a NULL inside the compared value as unequal; NovaRocks keeps the NULL result of =.
select st1 not in (row(1, [2,1,3], MAP(ARRAY[1, 2], ARRAY[1, 2]), row(3, 2)), row(12, [2,null,3], MAP(ARRAY[11, 2], ARRAY[1, 2]), row(31, 2))) from ${case_db}.sc2 order by 1;

-- query 49
select st1 in (row(1, [2,1,null], MAP(ARRAY[1, 2], ARRAY[1, 2]), row(1, 2)),row(1, [2,1,3], MAP(ARRAY[1, 2], ARRAY[1, 2]), row(3, 2))) from ${case_db}.sc2 order by 1;

-- query 50
-- @non_trino=Trino treats a NULL inside the compared value as unequal; NovaRocks keeps the NULL result of =.
select st1 not in (row(1, [2,1,3], MAP(ARRAY[1, 2], ARRAY[1, 2]), row(1, 2)),row(1, [2,1,3], MAP(ARRAY[1, 2], ARRAY[1, 2]), row(3, 2))) from ${case_db}.sc2 order by 1;

-- query 51
-- Type mismatch: STRUCT vs MAP
-- @expect_error=of in predict are not compatible
select st1 in (map()) from ${case_db}.sc2 order by 1;

-- query 52
-- Type mismatch: STRUCT vs MAP (not in)
-- @expect_error=of in predict are not compatible
select st1 not in (map()) from ${case_db}.sc2 order by 1;
