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

-- Migrated from dev/test/sql/test_agg/R/test_bucket_agg
-- Test Objective:
-- Preserve legacy aggregate coverage in a self-contained SQL test case.
-- query 1
-- @skip_result_check=true
USE ${case_db};

-- name: test_bucket_agg @mac
-- query 2
-- @skip_result_check=true
USE ${case_db};
SET SESSION novarocks_pipeline_dop = 1;

-- query 3
-- @skip_result_check=true
USE ${case_db};
CREATE TABLE "t0" (
  "c0" bigint DEFAULT NULL,
  "c1" bigint DEFAULT NULL,
  "c2" bigint DEFAULT NULL
) WITH (format_version = 3);

-- query 4
-- @skip_result_check=true
USE ${case_db};
insert into t0 SELECT generate_series, 4096 - generate_series, generate_series FROM TABLE(sequence(1,  4096)) AS generate_series(generate_series);

-- query 5
-- @skip_result_check=true
USE ${case_db};
insert into t0 select * from t0;

-- query 6
-- @skip_result_check=true
USE ${case_db};

-- query 7
USE ${case_db};
select distinct c0 from t0 order by 1 limit 5;

-- query 8
USE ${case_db};
select distinct c0, c1 from t0 order by 1, 2 limit 5;

-- query 9
USE ${case_db};
select distinct c0, c1, c2 from t0 order by 1, 2, 3 limit 5;

-- query 10
USE ${case_db};
select sum(c1) from t0 group by c0, c2 order by 1 limit 5;

-- query 11
USE ${case_db};
select sum(c2) from t0 group by c0, c1 order by 1 limit 5;

-- query 12
USE ${case_db};
select sum(c1), max(c2) from t0 group by c0 order by 1, 2 limit 5;

-- query 13
USE ${case_db};
select count(*) from (select distinct c0 from t0) tb;

-- query 14
USE ${case_db};
select count(*) from (select c0, c1, sum(c2) from t0 group by c0, c1) tb;

-- query 15
USE ${case_db};
select count(*) from (select distinct c0 from t0 limit 100) tb;

-- query 16
-- @skip_result_check=true
USE ${case_db};

-- query 17
USE ${case_db};
select distinct c0 from t0 order by 1 limit 5;

-- query 18
USE ${case_db};
select distinct c0, c1 from t0 order by 1, 2 limit 5;

-- query 19
USE ${case_db};
select distinct c0, c1, c2 from t0 order by 1, 2, 3 limit 5;

-- query 20
USE ${case_db};
select sum(c1) from t0 group by c0, c2 order by 1 limit 5;

-- query 21
USE ${case_db};
select sum(c2) from t0 group by c0, c1 order by 1 limit 5;

-- query 22
USE ${case_db};
select sum(c1), max(c2) from t0 group by c0 order by 1, 2 limit 5;

-- query 23
USE ${case_db};
select count(*) from (select distinct c0 from t0) tb;

-- query 24
USE ${case_db};
select count(*) from (select c0, c1, sum(c2) from t0 group by c0, c1) tb;

-- query 25
USE ${case_db};
select count(*) from (select distinct c0 from t0 limit 100) tb;

-- query 26
-- @skip_result_check=true
USE ${case_db};
CREATE TABLE "t1" (
  "c0" VARCHAR DEFAULT NULL,
  "c1" bigint DEFAULT NULL,
  "c2" bigint DEFAULT NULL
) WITH (format_version = 3);

-- query 27
-- @skip_result_check=true
USE ${case_db};
INSERT INTO t1 SELECT CAST(generate_series AS VARCHAR), 4096 - generate_series, generate_series FROM TABLE(sequence(1,  4096)) AS generate_series(generate_series);

-- query 28
-- @skip_result_check=true
USE ${case_db};
insert into t1 select * from t1;

-- query 29
USE ${case_db};
select distinct c0 from t1 order by 1 limit 3;

-- query 30
USE ${case_db};
select sum(c1), max(c1), min(c1), avg(c1) from t1 group by c0, c2 order by 1 limit 5;

-- query 31
USE ${case_db};
select count(*) from (select distinct c0 from t1 limit 100) tb;

-- query 32
-- @skip_result_check=true
USE ${case_db};
CREATE TABLE "t2" (
  "c0" VARCHAR DEFAULT NULL,
  "c1" bigint DEFAULT NULL,
  "c2" bigint DEFAULT NULL
) WITH (format_version = 3);

-- query 33
-- @skip_result_check=true
USE ${case_db};
insert into t2 select * from t1 where crc32(to_utf8(c0)) % 96 = 95;

-- query 34
USE ${case_db};
select distinct c0 from t2 order by 1 limit 3;

-- query 35
USE ${case_db};
select sum(c1), max(c1), min(c1), avg(c1) from t2 group by c0, c2 order by 1 limit 5;

-- query 36
USE ${case_db};
select count(*) from (select distinct c0 from t2 limit 100) tb;
