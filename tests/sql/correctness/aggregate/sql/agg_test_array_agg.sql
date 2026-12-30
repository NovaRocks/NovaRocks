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

-- Migrated from dev/test/sql/test_agg_function/R/test_array_agg
-- Test Objective:
-- Preserve legacy aggregate coverage in a self-contained SQL test case.
-- query 1
-- @skip_result_check=true
USE ${case_db};

-- name: testArrayAgg
-- query 2
-- @skip_result_check=true
USE ${case_db};
CREATE TABLE "ss" (
  "id" INTEGER,
  "name" varchar(255),
  "subject" varchar(255),
  "score" INTEGER,
   arr array<int>,
   mmap map<int,varchar(20)>
) WITH (format_version = 3);

-- query 3
-- @skip_result_check=true
USE ${case_db};
insert into ss values ROW(1,'Tom','English',90, [1,2],MAP(ARRAY[2], ARRAY['name']));

-- query 4
-- @skip_result_check=true
USE ${case_db};
insert into ss values ROW(1,'Tom','Math',80, [1,2], MAP(ARRAY[2], ARRAY['name']));

-- query 5
-- @skip_result_check=true
USE ${case_db};
insert into ss values ROW(2,'Tom','English',NULL,[], map());

-- query 6
-- @skip_result_check=true
USE ${case_db};
insert into ss values ROW(2,'Tom',NULL,NULL,null,null);

-- query 7
-- @skip_result_check=true
USE ${case_db};
insert into ss values ROW(3,'May',NULL,NULL,[2],MAP(ARRAY[3, 4], ARRAY['3', '4']));

-- query 8
-- @skip_result_check=true
USE ${case_db};
insert into ss values ROW(3,'Ti','English',98, [null],MAP(ARRAY[5], ARRAY[null]));

-- query 9
-- @skip_result_check=true
USE ${case_db};
insert into ss values ROW(4,NULL,NULL,NULL,null,null);

-- query 10
-- @skip_result_check=true
USE ${case_db};
insert into ss values ROW(NULL,NULL,NULL,NULL,null,null);

-- query 11
-- @skip_result_check=true
USE ${case_db};
insert into ss values ROW(NULL,'Ti','物理Phy',99,[3,4],MAP(ARRAY[9], ARRAY['']));

-- query 12
-- @skip_result_check=true
USE ${case_db};
insert into ss values ROW(11,'张三此地无银三百两','英文English',98,[0,2], map());

-- query 13
-- @skip_result_check=true
USE ${case_db};
insert into ss values ROW(11,'张三掩耳盗铃','Math数学欧拉方程',78,[],MAP(ARRAY[7], ARRAY['y']));

-- query 14
-- @skip_result_check=true
USE ${case_db};
insert into ss values ROW(12,'李四大闹天空','英语外语美誉',NULL,[89], MAP(ARRAY[6], ARRAY['6']));

-- query 15
-- @skip_result_check=true
USE ${case_db};
insert into ss values ROW(2,'王武程咬金','语文北京上海',22,[23],MAP(ARRAY[8], ARRAY['']));

-- query 16
-- @skip_result_check=true
USE ${case_db};
insert into ss values ROW(3,'欧阳诸葛方程','数学大不列颠',NULL,[],null);

-- query 17
USE ${case_db};
select max(id), array_agg(distinct name), count(distinct id), array_agg(name) from ss where id < 2  order by 1;

-- query 18
USE ${case_db};
select max(id), array_agg(distinct name) from ss where id < 2  order by 1;

-- query 19
USE ${case_db};
select max(id), array_agg(distinct name), array_agg(distinct (score > 0)) from ss where id < 2 order by 1;

-- query 20
USE ${case_db};
select max(id),array_agg(distinct name), count(distinct id), array_agg(name) from ss where id < 2  order by 1;

-- query 21
USE ${case_db};
select max(id),array_agg(distinct name) from ss where id < 2  order by 1;

-- query 22
-- @expect_error=Unexpected input 'order', the most similar input is {',', ')'}.
USE ${case_db};
select max(id),array_agg(name), array_agg(name,score ORDER BY name,score, 2) from ss where id < 2  order by 1;

-- query 23
USE ${case_db};
select max(id),array_agg(name), array_agg(distinct name) from ss where id < 2 order by 1;

-- query 24
USE ${case_db};
select max(id),array_agg(distinct name), array_agg(distinct (score > 0)) from ss where id < 2 order by 1;

-- query 25
USE ${case_db};
select id, array_agg(distinct name), count(distinct score), array_agg(name) from ss where id < 2 group by id order by 1;

-- query 26
USE ${case_db};
select id, array_agg(distinct name) from ss where id < 2 group by id order by id;

-- query 27
-- @expect_error=Unexpected input 'order', the most similar input is {',', ')'}.
USE ${case_db};
select id, array_agg(name), array_agg(name,score ORDER BY name,score, 2) from ss where id < 2 group by id order by 1;

-- query 28
USE ${case_db};
select id, array_agg(name), array_agg(distinct name) from ss where id < 2 group by id order by 1;

-- query 29
USE ${case_db};
select id, array_agg(distinct name), array_agg(distinct (score > 1)) from ss where id < 2 group by id order by 1;

-- query 30
USE ${case_db};
select score, array_agg(distinct name), count(distinct id), array_agg(name) from ss where id < 2 group by score order by 1;

-- query 31
USE ${case_db};
select score, array_agg(distinct name) from ss where id < 2 group by score order by score;

-- query 32
-- @expect_error=Unexpected input 'order', the most similar input is {',', ')'}.
USE ${case_db};
select score, array_agg(name), array_agg(name,score ORDER BY name,score, 2) from ss where id < 2 group by score order by 1;

-- query 33
USE ${case_db};
select score, array_agg(name), array_agg(distinct name) from ss where id < 2 group by score order by 1;

-- query 34
USE ${case_db};
select score, array_agg(distinct name), array_agg(distinct (score > 1)) from ss where id < 2 group by score order by 1;

-- query 35
USE ${case_db};
select id, array_agg(distinct name), count(distinct score), array_agg(name) from ss where id < 2 group by rollup(id) order by 1;

-- query 36
USE ${case_db};
select id, array_agg(distinct name) from ss where id < 2 group by rollup(id) order by id;

-- query 37
USE ${case_db};
select id, array_agg(name), array_agg(name ORDER BY name) from ss where id < 2 group by rollup(id) order by 1;

-- ORDER BY keys following the DISTINCT value cannot affect its output order.
-- query 38
USE ${case_db};
select array_agg(distinct name ORDER BY name), count(distinct id), array_agg(name ORDER BY name) from ss group by rollup(id) order by 1, id, grouping(id);

-- query 39
USE ${case_db};
select array_agg(distinct subject ORDER BY subject) from ss group by rollup(id) order by id, grouping(id);

-- query 40
USE ${case_db};
select array_agg(distinct name ORDER BY name), cardinality(array_agg(distinct arr)) from ss group by rollup(id) order by 1, id, grouping(id);

-- query 41
USE ${case_db};
select array_agg(distinct name ORDER BY name), array_agg(distinct subject ORDER BY subject) from ss group by rollup(score) order by 1, score, grouping(score);

-- query 42
USE ${case_db};
select array_agg(distinct name ORDER BY name), count(distinct id), array_agg(name ORDER BY name) from ss group by id order by 1;

-- query 43
USE ${case_db};
select array_agg(distinct name ORDER BY name asc), array_agg(name ORDER BY name desc) from ss group by id order by 1;

-- query 44
USE ${case_db};
select array_agg(distinct name ORDER BY name asc), array_agg(distinct name ORDER BY name desc) from ss group by id order by 1;

-- query 45
USE ${case_db};
select array_agg(name ORDER BY name asc), array_agg(name ORDER BY name desc) from ss group by id order by id;

-- query 46
USE ${case_db};
select array_agg(name ORDER BY name desc nulls first), array_agg(name ORDER BY name desc nulls last) from ss group by id order by id;

-- query 47
USE ${case_db};
select array_agg(name ORDER BY name desc nulls first), array_agg(name ORDER BY name desc nulls last) from ss group by id order by id;

-- query 48
USE ${case_db};
select array_agg(name ORDER BY name nulls first), array_agg(name ORDER BY name nulls last) from ss group by id order by id;

-- query 49
USE ${case_db};
select array_agg(distinct name ORDER BY name asc), array_agg(name ORDER BY name desc) from ss order by 1;

-- query 50
USE ${case_db};
select array_agg(distinct name ORDER BY name asc), array_agg(distinct name ORDER BY name desc) from ss order by 1;

-- query 51
USE ${case_db};
select array_agg(name ORDER BY name asc), array_agg(name ORDER BY name desc) from ss order by 1;

-- query 52
USE ${case_db};
select array_agg(name ORDER BY name desc nulls first), array_agg(name ORDER BY name desc nulls last) from ss order by 1;

-- query 53
USE ${case_db};
select array_agg(name ORDER BY name desc nulls first), array_agg(name ORDER BY name desc nulls last) from ss order by 1;

-- query 54
USE ${case_db};
select array_agg(name ORDER BY name nulls first), array_agg(name ORDER BY name nulls last) from ss order by 1;

-- query 55
USE ${case_db};
select array_agg(distinct subject ORDER BY subject) from ss group by id order by id;

-- query 56
USE ${case_db};
select array_agg(distinct name ORDER BY name), cardinality(array_agg(distinct arr)) from ss group by id order by 1,2;

-- query 57
USE ${case_db};
select array_agg(name ORDER BY name), array_agg(distinct name ORDER BY name) from ss group by id order by 1,2;

-- query 58
USE ${case_db};
select array_agg(distinct name ORDER BY name), array_agg(distinct score ORDER BY score) from ss group by id order by 1,2;

-- query 59
USE ${case_db};
select array_agg(distinct name ORDER BY name) from ss group by id order by 1;

-- query 60
USE ${case_db};
select cardinality(array_agg(distinct arr)) from ss group by id order by 1;

-- query 61
USE ${case_db};
select array_agg(distinct name ORDER BY name), count(distinct id), max(score)  from ss group by id order by 1,2;

-- query 62
USE ${case_db};
select cardinality(array_agg(distinct mmap)) from ss group by id order by id;

-- query 63
USE ${case_db};
select array_agg(distinct null),array_agg(null ORDER BY score, null, 4.00) from ss group by id order by 1, 2;

-- query 64
USE ${case_db};
select array_agg(distinct subject ORDER BY subject) from ss group by id order by 1;

-- query 65
USE ${case_db};
select cardinality(array_agg(distinct arr)), cardinality(array_agg(distinct mmap)) from ss group by id order by 1,2;

-- query 66
USE ${case_db};
select array_agg(distinct score ORDER BY score),array_agg(subject ORDER BY score, 4.00, subject),array_agg(subject ORDER BY score, 4.00, subject)  from ss group by id order by 1,2;

-- query 67
USE ${case_db};
select array_agg(distinct score ORDER BY score) from ss group by id order by 1;

-- query 68
USE ${case_db};
select array_agg(distinct score ORDER BY score) from ss group by id order by 1;

-- query 69
USE ${case_db};
select array_agg(distinct 1 ORDER BY 1) from ss group by id order by 1;

-- query 70
USE ${case_db};
select array_agg(distinct 12) from ss group by id order by 1;

-- query 71
USE ${case_db};
select array_agg(distinct subject ORDER BY subject) from ss group by id order by 1;

-- query 72
USE ${case_db};
select LISTAGG(concat(CAST(name AS VARCHAR), CAST(subject AS VARCHAR)), ',') WITHIN GROUP (ORDER BY name, subject), array_agg(distinct id ORDER BY id), max(score) from ss group by id order by 1,2,3;

-- query 73
USE ${case_db};
select array_agg(name ORDER BY name, score), count(distinct id), max(score)  from ss group by id order by 1,2,3;

-- query 74
USE ${case_db};
select array_agg(subject ORDER BY score, subject), count(distinct id), max(score)  from ss group by id order by 1,2,3;

-- query 75
-- @expect_sql_code=sql.analyze.invalid_column_reference
-- @expect_error=ORDER BY position 4 is out of range
USE ${case_db};
select array_agg(name ORDER BY score, name), count(distinct id), max(score)  from ss group by id ORDER BY 4;

-- query 76
USE ${case_db};
select cardinality(array_agg(name ORDER BY score, 4.00)), cardinality(array_agg(distinct name)) from ss group by id order by 1, 2;

-- query 77
USE ${case_db};
select array_agg(null ORDER BY score, 4.00) from ss group by id order by 1;

-- query 78
USE ${case_db};
select array_agg(score ORDER BY score) from ss group by id order by 1;

-- query 79
USE ${case_db};
select array_agg(score ORDER BY score, name) from ss group by id order by 1;

-- query 80
USE ${case_db};
select array_agg(distinct 1 ORDER BY 1) from ss group by id order by 1;

-- query 81
USE ${case_db};
select array_agg(distinct name ORDER BY name), count(distinct id), array_agg(name ORDER BY name) from ss order by 1;

-- query 82
USE ${case_db};
select array_agg(distinct subject ORDER BY subject) from ss order by 1;

-- query 83
USE ${case_db};
select array_agg(distinct name ORDER BY name), cardinality(array_agg(distinct arr)) from ss order by 1;

-- query 84
USE ${case_db};
select array_agg(name ORDER BY name), array_agg(distinct name ORDER BY name) from ss order by 1;

-- query 85
USE ${case_db};
select array_agg(distinct name ORDER BY name), array_agg(distinct score ORDER BY score) from ss order by 1;

-- query 86
USE ${case_db};
select array_agg(distinct name ORDER BY name) from ss order by 1;

-- query 87
USE ${case_db};
select cardinality(array_agg(distinct arr)) from ss order by 1;

-- query 88
USE ${case_db};
select array_agg(distinct name ORDER BY name), count(distinct id), max(score)  from ss order by 1;

-- query 89
USE ${case_db};
select cardinality(array_agg(distinct mmap)),max(id) as a from ss order by a;

-- query 90
USE ${case_db};
select array_agg(distinct null),array_agg(null ORDER BY score, null, 4.00) from ss order by 1;

-- query 91
USE ${case_db};
select array_agg(distinct subject ORDER BY subject) from ss order by 1;

-- query 92
USE ${case_db};
select cardinality(array_agg(distinct arr)), cardinality(array_agg(distinct mmap)) from ss order by 1;

-- query 93
USE ${case_db};
select array_agg(distinct score ORDER BY score),array_agg(subject ORDER BY score, 4.00, subject),array_agg(subject ORDER BY score, 4.00, subject)  from ss order by 1;

-- query 94
USE ${case_db};
select array_agg(distinct score ORDER BY score) from ss order by 1;

-- query 95
USE ${case_db};
select array_agg(distinct score ORDER BY score) from ss order by 1;

-- query 96
USE ${case_db};
select array_agg(distinct 1 ORDER BY 1) from ss order by 1;

-- query 97
USE ${case_db};
select array_agg(distinct 12) from ss order by 1;

-- query 98
USE ${case_db};
select array_agg(distinct subject ORDER BY subject) from ss order by 1;

-- query 99
USE ${case_db};
select LISTAGG(concat(CAST(name AS VARCHAR), CAST(subject AS VARCHAR)), ',') WITHIN GROUP (ORDER BY name, subject), array_agg(distinct id ORDER BY id), max(score) from ss order by 1;

-- query 100
USE ${case_db};
select array_agg(name ORDER BY name, score), count(distinct id), max(score)  from ss order by 1;

-- query 101
USE ${case_db};
select array_agg(subject ORDER BY score, subject), count(distinct id), max(score)  from ss order by 1;

-- query 102
-- @expect_sql_code=sql.analyze.invalid_column_reference
-- @expect_error=ORDER BY position 4 is out of range
USE ${case_db};
select array_agg(name ORDER BY score, name), count(distinct id), max(score)  from ss ORDER BY 4;

-- query 103
USE ${case_db};
select array_agg(name ORDER BY name, score, 4.00),array_agg(distinct name ORDER BY name) from ss order by 1;

-- query 104
USE ${case_db};
select array_agg(null ORDER BY score, 4.00) from ss order by 1;

-- query 105
USE ${case_db};
select array_agg(score ORDER BY score) from ss order by 1;

-- query 106
USE ${case_db};
select array_agg(score ORDER BY score, name) from ss order by 1;

-- query 107
USE ${case_db};
select array_agg(distinct 1 ORDER BY 1) from ss order by 1;

-- query 108
-- @skip_result_check=true
USE ${case_db};

-- query 109
USE ${case_db};
select array_agg(distinct name ORDER BY name), count(distinct id), array_agg(name ORDER BY name) from ss group by id order by 1;

-- query 110
USE ${case_db};
select array_agg(distinct subject ORDER BY subject) from ss group by id order by id;

-- query 111
USE ${case_db};
select array_agg(distinct name ORDER BY name), cardinality(array_agg(distinct arr)) from ss group by id order by 1,2;

-- query 112
USE ${case_db};
select array_agg(name ORDER BY name), array_agg(distinct name ORDER BY name) from ss group by id order by 1,2;

-- query 113
USE ${case_db};
select array_agg(distinct name ORDER BY name), array_agg(distinct score ORDER BY score) from ss group by id order by 1,2;

-- query 114
USE ${case_db};
select array_agg(distinct name ORDER BY name) from ss group by id order by 1;

-- query 115
USE ${case_db};
select cardinality(array_agg(distinct arr)) from ss group by id order by 1;

-- query 116
USE ${case_db};
select array_agg(distinct name ORDER BY name), count(distinct id), max(score)  from ss group by id order by 1,2;

-- query 117
USE ${case_db};
select cardinality(array_agg(distinct mmap)) from ss group by id order by id;

-- query 118
USE ${case_db};
select array_agg(distinct null),array_agg(null ORDER BY score, null, 4.00) from ss group by id order by 1, 2;

-- query 119
USE ${case_db};
select array_agg(distinct subject ORDER BY subject) from ss group by id order by 1;

-- query 120
USE ${case_db};
select cardinality(array_agg(distinct arr)), cardinality(array_agg(distinct mmap)) from ss group by id order by 1, 2;

-- query 121
USE ${case_db};
select array_agg(distinct score ORDER BY score),array_agg(subject ORDER BY score, 4.00, subject),array_agg(subject ORDER BY score, 4.00, subject)  from ss group by id order by 1,2;

-- query 122
USE ${case_db};
select array_agg(distinct score ORDER BY score) from ss group by id order by 1;

-- query 123
USE ${case_db};
select array_agg(distinct score ORDER BY score) from ss group by id order by 1;

-- query 124
USE ${case_db};
select array_agg(distinct 1 ORDER BY 1) from ss group by id order by 1;

-- query 125
USE ${case_db};
select array_agg(distinct 12) from ss group by id order by 1;

-- query 126
USE ${case_db};
select array_agg(distinct subject ORDER BY subject) from ss group by id order by 1;

-- query 127
USE ${case_db};
select LISTAGG(concat(CAST(name AS VARCHAR), CAST(subject AS VARCHAR)), ',') WITHIN GROUP (ORDER BY name, subject), array_agg(distinct id ORDER BY id), max(score) from ss group by id order by 1,2,3;

-- query 128
USE ${case_db};
select array_agg(name ORDER BY name, score), count(distinct id), max(score)  from ss group by id order by 1,2,3;

-- query 129
USE ${case_db};
select array_agg(subject ORDER BY score, subject), count(distinct id), max(score)  from ss group by id order by 1,2,3;

-- query 130
-- @expect_sql_code=sql.analyze.invalid_column_reference
-- @expect_error=ORDER BY position 4 is out of range
USE ${case_db};
select array_agg(name ORDER BY score, name), count(distinct id), max(score)  from ss group by id ORDER BY 4;

-- query 131
USE ${case_db};
select cardinality(array_agg(name ORDER BY score, 4.00)), cardinality(array_agg(distinct name)) from ss group by id order by 1, 2;

-- query 132
USE ${case_db};
select array_agg(null ORDER BY score, 4.00) from ss group by id order by 1;

-- query 133
USE ${case_db};
select array_agg(score ORDER BY score) from ss group by id order by 1;

-- query 134
USE ${case_db};
select array_agg(score ORDER BY score, name) from ss group by id order by 1;

-- query 135
USE ${case_db};
select array_agg(distinct 1 ORDER BY 1) from ss group by id order by 1;

-- query 136
USE ${case_db};
select array_agg(distinct name ORDER BY name), count(distinct id), array_agg(name ORDER BY name) from ss order by 1;

-- query 137
USE ${case_db};
select array_agg(distinct subject ORDER BY subject) from ss order by 1;

-- query 138
USE ${case_db};
select array_agg(distinct name ORDER BY name), cardinality(array_agg(distinct arr)) from ss order by 1;

-- query 139
USE ${case_db};
select array_agg(name ORDER BY name), array_agg(distinct name ORDER BY name) from ss order by 1;

-- query 140
USE ${case_db};
select array_agg(distinct name ORDER BY name), array_agg(distinct score ORDER BY score) from ss order by 1;

-- query 141
USE ${case_db};
select array_agg(distinct name ORDER BY name) from ss order by 1;

-- query 142
USE ${case_db};
select cardinality(array_agg(distinct arr)) from ss order by 1;

-- query 143
USE ${case_db};
select array_agg(distinct name ORDER BY name), count(distinct id), max(score)  from ss order by 1;

-- query 144
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR,2
USE ${case_db};
SELECT cardinality(array_agg(DISTINCT mmap), name), max(id) AS a FROM ss ORDER BY a;

-- query 145
USE ${case_db};
select array_agg(distinct null),array_agg(null ORDER BY score, null, 4.00) from ss order by 1;

-- query 146
USE ${case_db};
select array_agg(distinct subject ORDER BY subject) from ss order by 1;

-- query 147
USE ${case_db};
select cardinality(array_agg(distinct arr)), cardinality(array_agg(distinct mmap)) from ss order by 1;

-- query 148
USE ${case_db};
select array_agg(distinct score ORDER BY score),array_agg(subject ORDER BY score, 4.00, subject),array_agg(subject ORDER BY score, 4.00, subject)  from ss order by 1;

-- query 149
USE ${case_db};
select array_agg(distinct score ORDER BY score) from ss order by 1;

-- query 150
USE ${case_db};
select array_agg(distinct score ORDER BY score) from ss order by 1;

-- query 151
USE ${case_db};
select array_agg(distinct 1 ORDER BY 1) from ss order by 1;

-- query 152
USE ${case_db};
select array_agg(distinct 12) from ss order by 1;

-- query 153
USE ${case_db};
select array_agg(distinct subject ORDER BY subject) from ss order by 1;

-- query 154
USE ${case_db};
select LISTAGG(concat(CAST(name AS VARCHAR), CAST(subject AS VARCHAR)), ',') WITHIN GROUP (ORDER BY name, subject), array_agg(distinct id ORDER BY id), max(score) from ss order by 1;

-- query 155
USE ${case_db};
select array_agg(name ORDER BY name, score), count(distinct id), max(score)  from ss order by 1;

-- query 156
USE ${case_db};
select array_agg(subject ORDER BY score, subject), count(distinct id), max(score)  from ss order by 1;

-- query 157
-- @expect_sql_code=sql.analyze.invalid_column_reference
-- @expect_error=ORDER BY position 4 is out of range
USE ${case_db};
select array_agg(name ORDER BY score, name), count(distinct id), max(score)  from ss ORDER BY 4;

-- query 158
USE ${case_db};
select array_agg(name ORDER BY name, score, 4.00),array_agg(distinct name ORDER BY name) from ss order by 1;

-- query 159
USE ${case_db};
select array_agg(null ORDER BY score, 4.00) from ss order by 1;

-- query 160
USE ${case_db};
select array_agg(score ORDER BY score) from ss order by 1;

-- query 161
USE ${case_db};
select array_agg(score ORDER BY score, name) from ss order by 1;

-- query 162
USE ${case_db};
select array_agg(distinct 1 ORDER BY 1) from ss order by 1;

-- query 163
USE ${case_db};
select array_agg(distinct name ORDER BY name asc), array_agg(name ORDER BY name desc) from ss group by id order by 1;

-- query 164
USE ${case_db};
select array_agg(distinct name ORDER BY name asc), array_agg(distinct name ORDER BY name desc) from ss group by id order by 1;

-- query 165
USE ${case_db};
select array_agg(name ORDER BY name asc), array_agg(name ORDER BY name desc) from ss group by id order by id;

-- query 166
USE ${case_db};
select array_agg(name ORDER BY name desc nulls first), array_agg(name ORDER BY name desc nulls last) from ss group by id order by id;

-- query 167
USE ${case_db};
select array_agg(name ORDER BY name desc nulls first), array_agg(name ORDER BY name asc nulls last) from ss group by id order by id;

-- query 168
USE ${case_db};
select array_agg(name ORDER BY name nulls first), array_agg(name ORDER BY name nulls last) from ss group by id order by id;

-- query 169
USE ${case_db};
select array_agg(distinct name ORDER BY name asc), array_agg(name ORDER BY name desc) from ss order by 1;

-- query 170
USE ${case_db};
select array_agg(distinct name ORDER BY name asc), array_agg(distinct name ORDER BY name desc) from ss order by 1;

-- query 171
USE ${case_db};
select array_agg(name ORDER BY name asc), array_agg(name ORDER BY name desc) from ss order by 1;

-- query 172
USE ${case_db};
select array_agg(name ORDER BY name desc nulls first), array_agg(name ORDER BY name desc nulls last) from ss order by 1;

-- query 173
USE ${case_db};
select array_agg(name ORDER BY name desc nulls first), array_agg(name ORDER BY name desc nulls last) from ss order by 1;

-- query 174
USE ${case_db};
select array_agg(name ORDER BY name nulls first), array_agg(name ORDER BY name nulls last) from ss order by 1;

-- query 175
-- @skip_result_check=true
USE ${case_db};

-- query 176
-- @skip_result_check=true
USE ${case_db};

-- query 177
USE ${case_db};
select array_agg(distinct name ORDER BY name), count(distinct id), array_agg(name ORDER BY name) from ss group by id order by 1,2;

-- query 178
USE ${case_db};
select array_agg(distinct subject ORDER BY subject) from ss group by id order by id;

-- query 179
USE ${case_db};
select array_agg(distinct name ORDER BY name), cardinality(array_agg(distinct arr)) from ss group by id order by 1,2;

-- query 180
USE ${case_db};
select array_agg(name ORDER BY name), array_agg(distinct name ORDER BY name) from ss group by id order by 1,2;

-- query 181
USE ${case_db};
select array_agg(distinct name ORDER BY name), array_agg(distinct score ORDER BY score) from ss group by id order by 1,2;

-- query 182
USE ${case_db};
select array_agg(distinct name ORDER BY name) from ss group by id order by 1;

-- query 183
USE ${case_db};
select cardinality(array_agg(distinct arr)) from ss group by id order by 1;

-- query 184
USE ${case_db};
select array_agg(distinct name ORDER BY name), count(distinct id), max(score)  from ss group by id order by 1,2,3;

-- query 185
USE ${case_db};
select cardinality(array_agg(distinct mmap)) from ss group by id order by id;

-- query 186
USE ${case_db};
select array_agg(distinct null),array_agg(null ORDER BY score, null, 4.00) from ss group by id order by 1, 2;

-- query 187
USE ${case_db};
select array_agg(distinct subject ORDER BY subject) from ss group by id order by 1;

-- query 188
USE ${case_db};
select cardinality(array_agg(distinct arr)), cardinality(array_agg(distinct mmap)) from ss group by id order by 1, 2;

-- query 189
USE ${case_db};
select array_agg(distinct score ORDER BY score),array_agg(subject ORDER BY score, 4.00, subject),array_agg(subject ORDER BY score, 4.00, subject)  from ss group by id order by 1, 2;

-- query 190
USE ${case_db};
select array_agg(distinct score ORDER BY score) from ss group by id order by 1;

-- query 191
USE ${case_db};
select array_agg(distinct score ORDER BY score) from ss group by id order by 1;

-- query 192
USE ${case_db};
select array_agg(distinct 1 ORDER BY 1) from ss group by id order by 1;

-- query 193
USE ${case_db};
select array_agg(distinct 12) from ss group by id order by 1;

-- query 194
USE ${case_db};
select array_agg(distinct subject ORDER BY subject) from ss group by id order by 1;

-- query 195
USE ${case_db};
select LISTAGG(concat(CAST(name AS VARCHAR), CAST(subject AS VARCHAR)), ',') WITHIN GROUP (ORDER BY name, subject), array_agg(distinct id ORDER BY id), max(score) from ss group by id order by 1, 2, 3;

-- query 196
USE ${case_db};
select array_agg(name ORDER BY name, score), count(distinct id), max(score)  from ss group by id order by 1, 2, 3;

-- query 197
USE ${case_db};
select array_agg(subject ORDER BY score, subject), count(distinct id), max(score)  from ss group by id order by 1, 2, 3;

-- query 198
-- @expect_sql_code=sql.analyze.invalid_column_reference
-- @expect_error=ORDER BY position 4 is out of range
USE ${case_db};
select array_agg(name ORDER BY score, name), count(distinct id), max(score)  from ss group by id ORDER BY 4;

-- query 199
USE ${case_db};
select cardinality(array_agg(name ORDER BY score, 4.00)), cardinality(array_agg(distinct name)) from ss group by id order by 1, 2;

-- query 200
USE ${case_db};
select array_agg(null ORDER BY score, 4.00) from ss group by id order by 1;

-- query 201
USE ${case_db};
select array_agg(score ORDER BY score) from ss group by id order by 1;

-- query 202
USE ${case_db};
select array_agg(score ORDER BY score, name) from ss group by id order by 1;

-- query 203
USE ${case_db};
select array_agg(distinct 1 ORDER BY 1) from ss group by id order by 1;

-- query 204
USE ${case_db};
select array_agg(distinct name ORDER BY name), count(distinct id), array_agg(name ORDER BY name) from ss order by 1;

-- query 205
USE ${case_db};
select array_agg(distinct subject ORDER BY subject) from ss order by 1;

-- query 206
USE ${case_db};
select array_agg(distinct name ORDER BY name), cardinality(array_agg(distinct arr)) from ss order by 1;

-- query 207
USE ${case_db};
select array_agg(name ORDER BY name), array_agg(distinct name ORDER BY name) from ss order by 1;

-- query 208
USE ${case_db};
select array_agg(distinct name ORDER BY name), array_agg(distinct score ORDER BY score) from ss order by 1;

-- query 209
USE ${case_db};
select array_agg(distinct name ORDER BY name) from ss order by 1;

-- query 210
USE ${case_db};
select cardinality(array_agg(distinct arr)) from ss order by 1;

-- query 211
USE ${case_db};
select array_agg(distinct name ORDER BY name), count(distinct id), max(score)  from ss order by 1;

-- query 212
USE ${case_db};
select cardinality(array_agg(distinct mmap)),max(id) as a from ss order by a;

-- query 213
USE ${case_db};
select array_agg(distinct null),array_agg(null ORDER BY score, null, 4.00) from ss order by 1;

-- query 214
USE ${case_db};
select array_agg(distinct subject ORDER BY subject) from ss order by 1;

-- query 215
USE ${case_db};
select cardinality(array_agg(distinct arr)), cardinality(array_agg(distinct mmap)) from ss order by 1;

-- query 216
USE ${case_db};
select array_agg(distinct score ORDER BY score),array_agg(subject ORDER BY score, 4.00, subject),array_agg(subject ORDER BY score, 4.00, subject)  from ss order by 1;

-- query 217
USE ${case_db};
select array_agg(distinct score ORDER BY score) from ss order by 1;

-- query 218
USE ${case_db};
select array_agg(distinct score ORDER BY score) from ss order by 1;

-- query 219
USE ${case_db};
select array_agg(distinct 1 ORDER BY 1) from ss order by 1;

-- query 220
USE ${case_db};
select array_agg(distinct 12) from ss order by 1;

-- query 221
USE ${case_db};
select array_agg(distinct subject ORDER BY subject) from ss order by 1;

-- query 222
USE ${case_db};
select LISTAGG(concat(CAST(name AS VARCHAR), CAST(subject AS VARCHAR)), ',') WITHIN GROUP (ORDER BY name, subject), array_agg(distinct id ORDER BY id), max(score) from ss order by 1;

-- query 223
USE ${case_db};
select array_agg(name ORDER BY name, score), count(distinct id), max(score)  from ss order by 1;

-- query 224
USE ${case_db};
select array_agg(subject ORDER BY score, subject), count(distinct id), max(score)  from ss order by 1;

-- query 225
-- @expect_sql_code=sql.analyze.invalid_column_reference
-- @expect_error=ORDER BY position 4 is out of range
USE ${case_db};
select array_agg(name ORDER BY score, name), count(distinct id), max(score)  from ss ORDER BY 4;

-- query 226
USE ${case_db};
select array_agg(name ORDER BY name, score, 4.00),array_agg(distinct name ORDER BY name) from ss order by 1;

-- query 227
USE ${case_db};
select array_agg(null ORDER BY score, 4.00) from ss order by 1;

-- query 228
USE ${case_db};
select array_agg(score ORDER BY score) from ss order by 1;

-- query 229
USE ${case_db};
select array_agg(score ORDER BY score, name) from ss order by 1;

-- query 230
USE ${case_db};
select array_agg(distinct 1 ORDER BY 1) from ss order by 1;

-- query 231
USE ${case_db};
select array_agg(distinct name ORDER BY name asc), array_agg(name ORDER BY name desc) from ss group by id order by 1;

-- query 232
USE ${case_db};
select array_agg(distinct name ORDER BY name asc), array_agg(distinct name ORDER BY name desc) from ss group by id order by 1;

-- query 233
USE ${case_db};
select array_agg(name ORDER BY name asc), array_agg(name ORDER BY name desc) from ss group by id order by id;

-- query 234
USE ${case_db};
select array_agg(name ORDER BY name desc nulls first), array_agg(name ORDER BY name desc nulls last) from ss group by id order by id;

-- query 235
USE ${case_db};
select array_agg(name ORDER BY name desc nulls first), array_agg(name ORDER BY name desc nulls last) from ss group by id order by id;

-- query 236
USE ${case_db};
select array_agg(name ORDER BY name nulls first), array_agg(name ORDER BY name nulls last) from ss group by id order by id;

-- query 237
USE ${case_db};
select array_agg(distinct name ORDER BY name asc), array_agg(name ORDER BY name desc) from ss order by 1;

-- query 238
USE ${case_db};
select array_agg(distinct name ORDER BY name asc), array_agg(distinct name ORDER BY name desc) from ss order by 1;

-- query 239
USE ${case_db};
select array_agg(name ORDER BY name asc), array_agg(name ORDER BY name desc) from ss order by 1;

-- query 240
USE ${case_db};
select array_agg(name ORDER BY name desc nulls first), array_agg(name ORDER BY name desc nulls last) from ss order by 1;

-- query 241
USE ${case_db};
select array_agg(name ORDER BY name desc nulls first), array_agg(name ORDER BY name desc nulls last) from ss order by 1;

-- query 242
USE ${case_db};
select array_agg(name ORDER BY name nulls first), array_agg(name ORDER BY name nulls last) from ss order by 1;

-- query 243
-- @skip_result_check=true
USE ${case_db};

-- query 244
USE ${case_db};
select array_agg(distinct subject ORDER BY subject), count(distinct score), array_agg(name ORDER BY name) from ss order by 1;

-- query 245
USE ${case_db};
select count(distinct score), array_agg(name ORDER BY name) from ss order by 1;

-- query 246
USE ${case_db};
select array_agg(distinct name ORDER BY name), count(distinct id), array_agg(name ORDER BY name) from ss group by id order by 1;

-- query 247
USE ${case_db};
select array_agg(distinct subject ORDER BY subject) from ss group by id order by id;

-- query 248
USE ${case_db};
select array_agg(distinct name ORDER BY name), cardinality(array_agg(distinct arr)) from ss group by id order by 1;

-- query 249
USE ${case_db};
select array_agg(name ORDER BY name), array_agg(distinct name ORDER BY name) from ss group by id order by 1;

-- query 250
USE ${case_db};
select array_agg(distinct name ORDER BY name), array_agg(distinct score ORDER BY score) from ss group by id order by 1;

-- query 251
USE ${case_db};
select array_agg(distinct name ORDER BY name) from ss group by id order by 1;

-- query 252
USE ${case_db};
select cardinality(array_agg(distinct arr)) from ss group by id order by 1;

-- query 253
USE ${case_db};
select array_agg(distinct name ORDER BY name), count(distinct id), array_agg(name ORDER BY name) from ss order by 1;

-- query 254
USE ${case_db};
select array_agg(distinct subject ORDER BY subject) from ss order by 1;

-- query 255
USE ${case_db};
select array_agg(distinct name ORDER BY name), cardinality(array_agg(distinct arr)) from ss order by 1;

-- query 256
USE ${case_db};
select array_agg(name ORDER BY name), array_agg(distinct name ORDER BY name) from ss order by 1;

-- query 257
USE ${case_db};
select array_agg(distinct name ORDER BY name), array_agg(distinct score ORDER BY score) from ss order by 1;

-- query 258
USE ${case_db};
select array_agg(distinct name ORDER BY name) from ss order by 1;

-- query 259
USE ${case_db};
select cardinality(array_agg(distinct arr)) from ss order by 1;

-- query 260
USE ${case_db};
select array_agg(distinct name ORDER BY name asc), array_agg(name ORDER BY name desc) from ss group by id order by 1;

-- query 261
USE ${case_db};
select array_agg(distinct name ORDER BY name asc), array_agg(distinct name ORDER BY name desc) from ss group by id order by 1;

-- query 262
USE ${case_db};
select array_agg(name ORDER BY name asc), array_agg(name ORDER BY name desc) from ss group by id order by id;

-- query 263
USE ${case_db};
select array_agg(name ORDER BY name desc nulls first), array_agg(name ORDER BY name desc nulls last) from ss group by id order by id;

-- query 264
USE ${case_db};
select array_agg(name ORDER BY name desc nulls first), array_agg(name ORDER BY name desc nulls last) from ss group by id order by id;

-- query 265
USE ${case_db};
select array_agg(name ORDER BY name nulls first), array_agg(name ORDER BY name nulls last) from ss group by id order by id;

-- query 266
USE ${case_db};
select array_agg(distinct name ORDER BY name asc), array_agg(name ORDER BY name desc) from ss order by 1;

-- query 267
USE ${case_db};
select array_agg(distinct name ORDER BY name asc), array_agg(distinct name ORDER BY name desc) from ss order by 1;

-- query 268
USE ${case_db};
select array_agg(name ORDER BY name asc), array_agg(name ORDER BY name desc) from ss order by 1;

-- query 269
USE ${case_db};
select array_agg(name ORDER BY name desc nulls first), array_agg(name ORDER BY name desc nulls last) from ss order by 1;

-- query 270
USE ${case_db};
select array_agg(name ORDER BY name desc nulls first), array_agg(name ORDER BY name desc nulls last) from ss order by 1;

-- query 271
USE ${case_db};
select array_agg(name ORDER BY name nulls first), array_agg(name ORDER BY name nulls last) from ss order by 1;

-- query 272
-- @expect_error=array_agg should have at least one input.
USE ${case_db};
select array_agg();

-- query 273
-- @expect_error=array_agg should have at least one input.
USE ${case_db};
select array_agg() from ss;

-- query 274
USE ${case_db};
select array_agg(',');

-- query 275
USE ${case_db};
select array_agg('中国' ORDER BY '中国', id) from ss;

-- query 276
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR,2
USE ${case_db};
select array_agg('中国' ORDER BY 2, id separator NULL) from ss;

-- query 277
-- @expect_error=Unexpected input 'order', the most similar input is {',', ')'}.
USE ${case_db};
select array_agg('中国',name ORDER BY 2, '第一', id) from ss;

-- query 278
-- @expect_error=Unexpected input '(', the most similar input is {<EOF>, ';'}.
USE ${case_db};
select array_agg( ORDER BY score) from ss order by 1;

-- query 279
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR,2
USE ${case_db};
select array_agg(distinct ORDER BY score) from ss order by 1;

-- query 280
USE ${case_db};
select array_agg([1,2]) from ss;

-- query 281
USE ${case_db};
select array_agg(JSON_OBJECT('2:3' VALUE NULL RETURNING JSON)) from ss;

-- query 282
USE ${case_db};
select array_agg(distinct JSON_OBJECT('2:3' VALUE NULL RETURNING JSON)) from ss;

-- query 283
-- @expect_error=can't rewrite distinct to group by on (array<json>).
-- @expect_sql_code=sql.analyze.invalid_argument
-- @expect_sql_phase=Analyze
USE ${case_db};
select array_agg(distinct [JSON_OBJECT('2:3' VALUE NULL RETURNING JSON)]) from ss;

-- query 284
USE ${case_db};
select array_agg(MAP(ARRAY[2], ARRAY[3])) from ss;

-- query 285
-- @expect_error=Unknown error
USE ${case_db};
select array_agg(distinct MAP(ARRAY[2], ARRAY[3])) from ss;

-- query 286
USE ${case_db};
select array_agg(null);

-- query 287
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR,2
USE ${case_db};
SELECT array_agg(ORDER BY );

-- query 288
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR,2
USE ${case_db};
select array_agg(separator NULL);

-- query 289
USE ${case_db};
select array_agg(DISTINCT name ORDER BY name asc), array_agg(distinct name ORDER BY name desc), array_agg(name ORDER BY name desc) from ss order by 1;

-- query 290
USE ${case_db};
select array_agg(DISTINCT name ORDER BY name), cardinality(array_agg(distinct arr)) from ss group by id order by 1;

-- name: test_array_agg_all_type
-- query 291
-- @skip_result_check=true
USE ${case_db};

-- query 292
-- @skip_result_check=true
USE ${case_db};
create table test_array_agg (
    id INT,
    col_boolean BOOLEAN,
    col_tinyint TINYINT,
    col_smallint SMALLINT,
    col_int INT,
    col_bigint BIGINT,
    col_wide_decimal DECIMAL(38,0),
    col_float REAL,
    col_double DOUBLE,
    col_varchar VARCHAR(100),
    col_char CHAR(10),
    col_datetime TIMESTAMP(6),
    col_date DATE,
    col_array ARRAY<INT>,
    col_map MAP<VARCHAR, INT>,
    col_struct ROW(f1 INT, f2 VARCHAR)
) WITH (format_version = 3);

-- query 293
-- @skip_result_check=true
USE ${case_db};
insert into test_array_agg values
ROW(1, true, 10, 100, 1000, 10000, 100000, 1.1, 2.2, 'hello', 'char_test', TIMESTAMP '2024-01-01 12:00:00', DATE '2024-01-01', [1,2,3], MAP(ARRAY['key1', 'key2'], ARRAY[1, 2]), row(1, 'test1')),
ROW(2, false, 20, 200, 2000, 20000, 200000, 3.3, 4.4, 'world', 'char_test2', TIMESTAMP '2024-02-02 13:00:00', DATE '2024-02-02', [4,5,6], MAP(ARRAY['key3', 'key4'], ARRAY[3, 4]), row(2, 'test2')),
ROW(3, null, 30, 300, 3000, 30000, 300000, 5.5, 6.6, null, null, null, null, null, null, null),
ROW(4, true, 10, 100, 1000, 10000, 100000, 1.1, 2.2, 'hello', 'char_test', TIMESTAMP '2024-01-01 12:00:00', DATE '2024-01-01', [1,2,3], MAP(ARRAY['key1', 'key2'], ARRAY[1, 2]), row(1, 'test1')),
ROW(5, false, 20, 200, 2000, 20000, 200000, 3.3, 4.4, 'world', 'char_test2', TIMESTAMP '2024-02-02 13:00:00', DATE '2024-02-02', [4,5,6], MAP(ARRAY['key3', 'key4'], ARRAY[3, 4]), row(2, 'test2')),
ROW(1, true, 10, 100, 1000, 10000, 100000, 1.1, 2.2, 'hello', 'char_test', TIMESTAMP '2024-01-01 12:00:00', DATE '2024-01-01', [1,2,3], MAP(ARRAY['key1', 'key2'], ARRAY[1, 2]), row(1, 'test1')),
ROW(2, false, 20, 200, 2000, 20000, 200000, 3.3, 4.4, 'world', 'char_test2', TIMESTAMP '2024-02-02 13:00:00', DATE '2024-02-02', [4,5,6], MAP(ARRAY['key3', 'key4'], ARRAY[3, 4]), row(2, 'test2'));

-- query 294
-- @skip_result_check=true
USE ${case_db};

-- query 295
USE ${case_db};
SELECT array_agg(col_boolean ORDER BY id ASC NULLS LAST) FROM test_array_agg;

-- query 296
-- @non_trino=Trino stores TINYINT and SMALLINT columns as INTEGER.
USE ${case_db};
SELECT array_agg(col_tinyint ORDER BY id DESC) FROM test_array_agg;

-- query 297
-- @non_trino=Trino stores TINYINT and SMALLINT columns as INTEGER.
USE ${case_db};
SELECT array_agg(col_smallint ORDER BY id ASC) FROM test_array_agg;

-- query 298
USE ${case_db};
SELECT array_agg(col_int ORDER BY id DESC NULLS FIRST) FROM test_array_agg;

-- query 299
USE ${case_db};
SELECT array_agg(col_bigint ORDER BY id ASC) FROM test_array_agg;

-- query 300
USE ${case_db};
SELECT array_agg(col_wide_decimal ORDER BY id DESC) FROM test_array_agg;

-- query 301
USE ${case_db};
SELECT array_agg(col_float ORDER BY id ASC) FROM test_array_agg;

-- query 302
USE ${case_db};
SELECT array_agg(col_double ORDER BY id DESC) FROM test_array_agg;

-- query 303
USE ${case_db};
SELECT array_agg(col_varchar ORDER BY id ASC NULLS FIRST) FROM test_array_agg;

-- query 304
USE ${case_db};
SELECT array_agg(col_char ORDER BY id DESC) FROM test_array_agg;

-- query 305
USE ${case_db};
SELECT array_agg(col_datetime ORDER BY id ASC) FROM test_array_agg;

-- query 306
USE ${case_db};
SELECT array_agg(col_date ORDER BY id DESC) FROM test_array_agg;

-- query 307
USE ${case_db};
SELECT array_agg(col_array ORDER BY id ASC) FROM test_array_agg;

-- query 308
USE ${case_db};
SELECT array_agg(col_map ORDER BY id DESC) FROM test_array_agg;

-- query 309
USE ${case_db};
SELECT array_agg(col_struct ORDER BY id ASC) FROM test_array_agg;

-- query 310
USE ${case_db};
SELECT id, array_agg(col_boolean ORDER BY id ASC NULLS LAST) FROM test_array_agg GROUP BY id ORDER BY id;

-- query 311
-- @non_trino=Trino stores TINYINT and SMALLINT columns as INTEGER.
USE ${case_db};
SELECT id, array_agg(col_tinyint ORDER BY id DESC) FROM test_array_agg GROUP BY id ORDER BY id;

-- query 312
-- @non_trino=Trino stores TINYINT and SMALLINT columns as INTEGER.
USE ${case_db};
SELECT id, array_agg(col_smallint ORDER BY id ASC) FROM test_array_agg GROUP BY id ORDER BY id;

-- query 313
USE ${case_db};
SELECT id, array_agg(col_int ORDER BY id DESC NULLS FIRST) FROM test_array_agg GROUP BY id ORDER BY id;

-- query 314
USE ${case_db};
SELECT id, array_agg(col_bigint ORDER BY id ASC) FROM test_array_agg GROUP BY id ORDER BY id;

-- query 315
USE ${case_db};
SELECT id, array_agg(col_wide_decimal ORDER BY id DESC) FROM test_array_agg GROUP BY id ORDER BY id;

-- query 316
USE ${case_db};
SELECT id, array_agg(col_float ORDER BY id ASC) FROM test_array_agg GROUP BY id ORDER BY id;

-- query 317
USE ${case_db};
SELECT id, array_agg(col_double ORDER BY id DESC) FROM test_array_agg GROUP BY id ORDER BY id;

-- query 318
USE ${case_db};
SELECT id, array_agg(col_varchar ORDER BY id ASC NULLS FIRST) FROM test_array_agg GROUP BY id ORDER BY id;

-- query 319
USE ${case_db};
SELECT id, array_agg(col_char ORDER BY id DESC) FROM test_array_agg GROUP BY id ORDER BY id;

-- query 320
USE ${case_db};
SELECT id, array_agg(col_datetime ORDER BY id ASC) FROM test_array_agg GROUP BY id ORDER BY id;

-- query 321
USE ${case_db};
SELECT id, array_agg(col_date ORDER BY id DESC) FROM test_array_agg GROUP BY id ORDER BY id;

-- query 322
USE ${case_db};
SELECT id, array_agg(col_array ORDER BY id ASC) FROM test_array_agg GROUP BY id ORDER BY id;

-- query 323
USE ${case_db};
SELECT id, array_agg(col_map ORDER BY id DESC) FROM test_array_agg GROUP BY id ORDER BY id;

-- query 324
USE ${case_db};
SELECT id, array_agg(col_struct ORDER BY id ASC) FROM test_array_agg GROUP BY id ORDER BY id;

-- Reduce each input value to its first id in the requested order before aggregation.
-- query 325
USE ${case_db};
SELECT array_agg(value ORDER BY source_id ASC)
FROM (SELECT col_boolean AS value, min(id) AS source_id
      FROM test_array_agg GROUP BY col_boolean) AS distinct_values;

-- query 326
-- @non_trino=Trino stores TINYINT and SMALLINT columns as INTEGER.
USE ${case_db};
SELECT array_agg(value ORDER BY source_id DESC)
FROM (SELECT col_tinyint AS value, max(id) AS source_id
      FROM test_array_agg GROUP BY col_tinyint) AS distinct_values;

-- query 327
-- @non_trino=Trino stores TINYINT and SMALLINT columns as INTEGER.
USE ${case_db};
SELECT array_agg(value ORDER BY source_id ASC)
FROM (SELECT col_smallint AS value, min(id) AS source_id
      FROM test_array_agg GROUP BY col_smallint) AS distinct_values;

-- query 328
USE ${case_db};
SELECT array_agg(value ORDER BY source_id DESC)
FROM (SELECT col_int AS value, max(id) AS source_id
      FROM test_array_agg GROUP BY col_int) AS distinct_values;

-- query 329
USE ${case_db};
SELECT array_agg(value ORDER BY source_id ASC)
FROM (SELECT col_bigint AS value, min(id) AS source_id
      FROM test_array_agg GROUP BY col_bigint) AS distinct_values;

-- query 330
USE ${case_db};
SELECT array_agg(value ORDER BY source_id DESC)
FROM (SELECT col_wide_decimal AS value, max(id) AS source_id
      FROM test_array_agg GROUP BY col_wide_decimal) AS distinct_values;

-- query 331
USE ${case_db};
SELECT array_agg(value ORDER BY source_id ASC)
FROM (SELECT col_float AS value, min(id) AS source_id
      FROM test_array_agg GROUP BY col_float) AS distinct_values;

-- query 332
USE ${case_db};
SELECT array_agg(value ORDER BY source_id DESC)
FROM (SELECT col_double AS value, max(id) AS source_id
      FROM test_array_agg GROUP BY col_double) AS distinct_values;

-- query 333
USE ${case_db};
SELECT array_agg(value ORDER BY source_id ASC)
FROM (SELECT col_varchar AS value, min(id) AS source_id
      FROM test_array_agg GROUP BY col_varchar) AS distinct_values;

-- query 334
USE ${case_db};
SELECT array_agg(value ORDER BY source_id DESC)
FROM (SELECT col_char AS value, max(id) AS source_id
      FROM test_array_agg GROUP BY col_char) AS distinct_values;

-- query 335
USE ${case_db};
SELECT array_agg(value ORDER BY source_id ASC)
FROM (SELECT col_datetime AS value, min(id) AS source_id
      FROM test_array_agg GROUP BY col_datetime) AS distinct_values;

-- query 336
USE ${case_db};
SELECT array_agg(value ORDER BY source_id DESC)
FROM (SELECT col_date AS value, max(id) AS source_id
      FROM test_array_agg GROUP BY col_date) AS distinct_values;

-- query 337
USE ${case_db};
SELECT array_agg(value ORDER BY source_id ASC)
FROM (SELECT col_array AS value, min(id) AS source_id
      FROM test_array_agg GROUP BY col_array) AS distinct_values;

-- query 338
USE ${case_db};
SELECT array_agg(value ORDER BY source_id DESC)
FROM (SELECT col_map AS value, max(id) AS source_id
      FROM test_array_agg GROUP BY col_map) AS distinct_values;

-- query 339
USE ${case_db};
SELECT array_agg(value ORDER BY source_id ASC)
FROM (SELECT col_struct AS value, min(id) AS source_id
      FROM test_array_agg GROUP BY col_struct) AS distinct_values;

-- query 340
USE ${case_db};
SELECT id, array_agg(DISTINCT col_boolean) FROM test_array_agg GROUP BY id ORDER BY id;

-- query 341
-- @non_trino=Trino stores TINYINT and SMALLINT columns as INTEGER.
USE ${case_db};
SELECT id, array_agg(DISTINCT col_tinyint) FROM test_array_agg GROUP BY id ORDER BY id;

-- query 342
-- @non_trino=Trino stores TINYINT and SMALLINT columns as INTEGER.
USE ${case_db};
SELECT id, array_agg(DISTINCT col_smallint) FROM test_array_agg GROUP BY id ORDER BY id;

-- query 343
USE ${case_db};
SELECT id, array_agg(DISTINCT col_int) FROM test_array_agg GROUP BY id ORDER BY id;

-- query 344
USE ${case_db};
SELECT id, array_agg(DISTINCT col_bigint) FROM test_array_agg GROUP BY id ORDER BY id;

-- query 345
USE ${case_db};
SELECT id, array_agg(DISTINCT col_wide_decimal) FROM test_array_agg GROUP BY id ORDER BY id;

-- query 346
USE ${case_db};
SELECT id, array_agg(DISTINCT col_float) FROM test_array_agg GROUP BY id ORDER BY id;

-- query 347
USE ${case_db};
SELECT id, array_agg(DISTINCT col_double) FROM test_array_agg GROUP BY id ORDER BY id;

-- query 348
USE ${case_db};
SELECT id, array_agg(DISTINCT col_varchar) FROM test_array_agg GROUP BY id ORDER BY id;

-- query 349
USE ${case_db};
SELECT id, array_agg(DISTINCT col_char) FROM test_array_agg GROUP BY id ORDER BY id;

-- query 350
USE ${case_db};
SELECT id, array_agg(DISTINCT col_datetime) FROM test_array_agg GROUP BY id ORDER BY id;

-- query 351
USE ${case_db};
SELECT id, array_agg(DISTINCT col_date) FROM test_array_agg GROUP BY id ORDER BY id;

-- query 352
USE ${case_db};
SELECT id, array_agg(DISTINCT col_array) FROM test_array_agg GROUP BY id ORDER BY id;

-- query 353
USE ${case_db};
SELECT id, array_agg(DISTINCT col_map) FROM test_array_agg GROUP BY id ORDER BY id;

-- query 354
USE ${case_db};
SELECT id, array_agg(DISTINCT col_struct) FROM test_array_agg GROUP BY id ORDER BY id;
