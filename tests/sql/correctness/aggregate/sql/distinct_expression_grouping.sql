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

-- query 1
-- @skip_result_check=true
-- Every BE reading any row sees the same a, lower(name) and ROW(a, b).
CREATE TABLE ${case_db}.same_key (
    part_id INTEGER, region VARCHAR, name VARCHAR, a INTEGER, b INTEGER
) WITH (format_version = 3, partitioning = ARRAY['part_id']);
INSERT INTO ${case_db}.same_key VALUES
    ROW(1, 'east', 'Alice', 1, NULL), ROW(2, 'east', 'ALICE', 1, NULL),
    ROW(3, 'east', 'Alice', 1, NULL), ROW(4, 'east', 'ALICE', 1, NULL),
    ROW(5, 'east', 'Alice', 1, NULL), ROW(6, 'east', 'ALICE', 1, NULL);

-- query 2
SELECT f."partition".part_id AS part_id, sum(record_count) AS records
FROM ${case_db}."same_key$files" f WHERE content = 0
GROUP BY f."partition".part_id ORDER BY part_id;

-- query 3
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT count(DISTINCT a) AS n FROM ${case_db}.same_key;

-- query 4
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT region, count(DISTINCT a) AS n FROM ${case_db}.same_key GROUP BY region;

-- query 5
-- @explain_contains=aggregations: count(
-- @explain_contains=group by: [
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT count(DISTINCT lower(name)) AS n FROM ${case_db}.same_key;

-- query 6
-- @explain_contains=aggregations: count(
-- @explain_contains=group by: [region,
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT region, count(DISTINCT lower(name)) AS n FROM ${case_db}.same_key GROUP BY region;

-- query 7
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT count(DISTINCT ROW(a, b)) AS n FROM ${case_db}.same_key;

-- query 8
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT region, count(DISTINCT ROW(a, b)) AS n FROM ${case_db}.same_key GROUP BY region;

-- query 9
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT count(DISTINCT (a, b)) AS n FROM ${case_db}.same_key;

-- query 10
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT region, count(DISTINCT (a, b)) AS n FROM ${case_db}.same_key GROUP BY region;

-- query 11
-- @skip_result_check=true
-- East needs two different keys, west shares one, and north has only NULL.
CREATE TABLE ${case_db}.visits (
    part_id INTEGER, region VARCHAR, name VARCHAR
) WITH (format_version = 3, partitioning = ARRAY['part_id']);
INSERT INTO ${case_db}.visits VALUES
    ROW(1, 'east', 'Alice'), ROW(2, 'east', 'ALICE'), ROW(3, 'east', 'Bob'),
    ROW(1, 'west', 'Alice'), ROW(2, 'north', NULL);

-- query 12
SELECT f."partition".part_id AS part_id, sum(record_count) AS records
FROM ${case_db}."visits$files" f WHERE content = 0
GROUP BY f."partition".part_id ORDER BY part_id;

-- query 13
-- @explain_contains=aggregations: count(
-- @explain_contains=group by: [
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT count(DISTINCT lower(name)) AS n FROM ${case_db}.visits;

-- query 14
-- @explain_contains=aggregations: count(
-- @explain_contains=group by: [region,
-- @explain_contains=group by: [region]
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT region, count(DISTINCT lower(name)) AS n
FROM ${case_db}.visits GROUP BY region ORDER BY region;

-- query 15
-- @explain_contains=aggregations: multi_distinct_count(DISTINCT lower(name))
WITH SESSION novarocks_disable_optimizer_rules = 'SingleDistinctAggregationToGroupBy'
SELECT region, count(DISTINCT lower(name)) AS n
FROM ${case_db}.visits GROUP BY region ORDER BY region;

-- query 16
-- @explain_contains=(DISTINCT
-- @explain_contains=FILTER (WHERE
SELECT region, count(DISTINCT lower(name)) FILTER (WHERE part_id = 3) AS n
FROM ${case_db}.visits GROUP BY region ORDER BY region;

-- query 17
SELECT region, count(DISTINCT lower(name)) AS n
FROM (VALUES ('east', 'Alice'), ('east', 'ALICE'), ('east', NULL), ('west', 'Alice')) t(region, name)
GROUP BY region ORDER BY region;

-- query 18
SELECT region, count(DISTINCT name) AS names, count(DISTINCT ROW(region, name)) AS pairs
FROM (VALUES ('east', 'Alice'), ('east', 'ALICE'), ('east', NULL), ('west', 'Alice')) t(region, name)
GROUP BY region ORDER BY region;

-- query 19
SELECT count(DISTINCT lower(name)) AS n
FROM (VALUES ('east', 'Alice'), ('east', 'ALICE'), ('east', NULL), ('west', 'Alice')) t(region, name);

-- query 20
-- Only the top-level NULL is absent from count. All three values enter array_agg.
WITH input(id, r) AS (
    VALUES (1, CAST(NULL AS ROW(INTEGER, INTEGER))), (2, ROW(NULL, NULL)),
           (3, ROW(1, NULL)), (4, ROW(NULL, NULL)), (5, ROW(1, NULL))
)
SELECT count(DISTINCT r) AS n, cardinality(array_agg(DISTINCT r)) AS items FROM input;

-- query 21
SELECT count(DISTINCT CAST(x AS DECIMAL(10,2))) AS n,
       sum(DISTINCT CAST(x AS DECIMAL(10,2))) AS total,
       avg(DISTINCT CAST(x AS DECIMAL(10,2))) AS mean
FROM (VALUES 1, 1, 3, NULL) t(x);

-- query 22
-- @skip_result_check=true
CREATE TABLE ${case_db}.divisors (x BIGINT) WITH (format_version = 3);

-- query 23
SELECT count(DISTINCT x) AS n, sum(DISTINCT x) AS total, avg(DISTINCT x) AS mean
FROM ${case_db}.divisors;

-- query 24
SELECT x, count(DISTINCT x) AS n FROM ${case_db}.divisors GROUP BY x;

-- query 25
SELECT count(DISTINCT 1) AS n FROM ${case_db}.divisors;

-- query 26
-- @skip_result_check=true
INSERT INTO ${case_db}.divisors VALUES ROW(2), ROW(2), ROW(5);

-- query 27
SELECT count(DISTINCT 1) AS n FROM ${case_db}.divisors;

-- query 28
SELECT count(DISTINCT 10 / x) AS n, sum(DISTINCT 10 / x) AS total FROM ${case_db}.divisors;

-- query 29
-- @skip_result_check=true
INSERT INTO ${case_db}.divisors VALUES ROW(0);

-- query 30
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT count(DISTINCT 10 / x) AS n, sum(DISTINCT 10 / x) AS total FROM ${case_db}.divisors;

-- query 31
SELECT count(DISTINCT 10 / x) AS n, sum(DISTINCT 10 / x) AS total
FROM ${case_db}.divisors WHERE x <> 0;

-- query 32
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT count(DISTINCT 10 / x) AS n FROM ${case_db}.divisors WHERE x IN (0, 2);

-- query 33
SELECT count(DISTINCT 10 / x) AS n FROM ${case_db}.divisors WHERE x IN (0, 2) AND x <> 0;

-- query 34
SELECT sum(DISTINCT x) AS total
FROM (VALUES BIGINT '9223372036854775807', BIGINT '9223372036854775807') t(x);

-- query 35
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT sum(DISTINCT x) AS total
FROM (VALUES BIGINT '9223372036854775807', BIGINT '1') t(x);

-- query 36
SELECT min(DISTINCT x, 2) AS smallest, max(DISTINCT x, 2) AS largest
FROM (VALUES 1, 1, 3) t(x);

-- query 37
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.divisors;

-- query 38
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.visits;

-- query 39
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.same_key;
