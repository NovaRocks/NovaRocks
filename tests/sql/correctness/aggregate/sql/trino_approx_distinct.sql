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
SELECT approx_distinct(x) AS cardinality
FROM (VALUES NULL, NULL) t(x);

-- query 2
SELECT approx_distinct(x) AS distinct_boolean,
       approx_distinct(x) FILTER (WHERE x) AS distinct_true
FROM (VALUES true, true, false, CAST(NULL AS BOOLEAN)) t(x);

-- query 3
SELECT approx_distinct(DISTINCT x) AS cardinality
FROM (VALUES BIGINT '1', BIGINT '2', BIGINT '2', CAST(NULL AS BIGINT)) t(x);

-- query 4
SELECT approx_distinct(BIGINT '1', DOUBLE '0.023') AS cardinality;

-- query 5
SELECT approx_distinct(true, DOUBLE '0.023') AS cardinality;

-- query 6
SELECT approx_distinct(NULL, DOUBLE '0.023') AS cardinality;

-- query 7
WITH domain AS (
    SELECT g, g * BIGINT '8192' + key AS x
    FROM TABLE(sequence(0, 31)) AS base(g)
    CROSS JOIN TABLE(sequence(1, 8192)) AS span(key)
), estimates AS (
    SELECT g, count(DISTINCT x) AS exact, approx_distinct(x) AS estimate
    FROM domain GROUP BY g
), errors AS (
    SELECT exact, CAST(estimate - exact AS DOUBLE) / CAST(exact AS DOUBLE) AS relative_error
    FROM estimates
)
SELECT count(*) AS groups,
       min(exact) AS smallest_exact,
       max(exact) AS largest_exact,
       sqrt(avg(relative_error * relative_error)) <= DOUBLE '0.046' AS within_rmse
FROM errors;

-- query 8
SELECT approx_distinct(x) AS default_precision,
       approx_distinct(x, DOUBLE '0.023') AS explicit_precision
FROM (VALUES ARRAY[BIGINT '1', NULL], ARRAY[BIGINT '1', NULL],
             ARRAY[NULL, BIGINT '1'], ARRAY[BIGINT '2', NULL]) t(x);

-- query 9
SELECT approx_distinct(x, e) FILTER (WHERE accepted) AS cardinality
FROM (VALUES (BIGINT '1', DOUBLE 'NaN', false),
             (NULL, DOUBLE 'NaN', true),
             (BIGINT '2', NULL, true),
             (BIGINT '3', DOUBLE '0.023', true)) t(x, e, accepted);

-- query 10
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT approx_distinct(BIGINT '1', DOUBLE '0.26000000000000006');

-- query 11
SELECT cardinality(approx_set(x)), cardinality(empty_approx_set()),
       to_hex(CAST(empty_approx_set() AS varbinary))
FROM (VALUES BIGINT '7', BIGINT '7', NULL) t(x);

-- query 12
SELECT cardinality(CAST(from_hex('020C01008129E130') AS HyperLogLog)),
       to_hex(CAST(approx_set(7) AS VARBINARY)),
       to_hex(CAST(approx_set(REAL '7') AS VARBINARY)),
       to_hex(CAST(approx_set(CHAR 'x ') AS VARBINARY));

-- query 13
CREATE TABLE ${case_db}.public_hll_samples (i INTEGER, v BIGINT, day INTEGER) WITH (format_version = 3, partitioning = ARRAY['i']);
INSERT INTO ${case_db}.public_hll_samples VALUES (1,7,1),(2,7,2),(3,11,2);
INSERT INTO ${case_db}.public_hll_samples VALUES (4,3,3),(5,1,3),(6,NULL,3);
WITH by_day AS (
    SELECT day, approx_set(v) FILTER (WHERE i > 0) AS h
    FROM ${case_db}.public_hll_samples GROUP BY day
)
SELECT count(*), cardinality(merge(h)) FROM by_day;

-- query 14
WITH by_row AS (SELECT i, approx_set(v) AS h FROM ${case_db}.public_hll_samples GROUP BY i)
SELECT i, cardinality(merge(h) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW))
FROM by_row ORDER BY i;

-- query 15
SELECT i,
       cardinality(approx_set(DISTINCT v) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)),
       cardinality(approx_set(v) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND 1 PRECEDING))
FROM ${case_db}.public_hll_samples ORDER BY i;

-- query 16
SELECT approx_set(CAST(NULL AS BIGINT)), cardinality(approx_set(NULL)),
       CAST(CAST(from_hex('010203') AS HyperLogLog) AS VARBINARY);

-- query 17
SELECT cardinality(approx_set(v ORDER BY 1 / (v - v))) AS cardinality
FROM (VALUES BIGINT '7', BIGINT '11') t(v);

-- query 18
SELECT i, cardinality(approx_set(v ORDER BY 1 / (v - v)) OVER (
    ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
)) AS cardinality
FROM (VALUES (1,BIGINT '7'), (2,BIGINT '11')) t(i,v)
ORDER BY i;

-- query 19
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT cardinality(approx_set(v ORDER BY JSON '1')) FROM (VALUES BIGINT '7') t(v);

-- query 20
-- @expect_trino_error=EXPRESSION_NOT_IN_DISTINCT,USER_ERROR
SELECT cardinality(approx_set(DISTINCT v ORDER BY i)) FROM (VALUES (1,BIGINT '7')) t(i,v);

-- query 21
SELECT empty_approx_set() AS h, CAST(empty_approx_set() AS VARBINARY) AS b,
       typeof(empty_approx_set()) AS kind, cardinality(NULL) AS n;

-- query 22
SELECT cardinality(approx_set(v)) AS estimate, count(DISTINCT i) AS ids,
       cardinality(approx_set(DISTINCT v)) AS unique_estimate
FROM ${case_db}.public_hll_samples;

-- query 23
SELECT cardinality(approx_set(v)) AS raw_count, cardinality(approx_set(DISTINCT v)) AS distinct_count
FROM (VALUES DOUBLE '0.0', DOUBLE '-0.0') t(v);

-- query 24
-- @skip_result_check=true
CREATE TABLE ${case_db}.daily_hll (d INTEGER, sketch VARBINARY) WITH (format_version = 3);
INSERT INTO ${case_db}.daily_hll
SELECT day, CAST(approx_set(v) AS VARBINARY) FROM ${case_db}.public_hll_samples
WHERE i <= 3 GROUP BY day;

-- query 25
SELECT d, typeof(sketch) AS stored_type, cardinality(CAST(sketch AS HyperLogLog)) AS estimate
FROM ${case_db}.daily_hll ORDER BY d;

-- query 26
SELECT cardinality(merge(CAST(sketch AS HyperLogLog))) AS combined
FROM ${case_db}.daily_hll;

-- query 27
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT merge(sketch) FROM ${case_db}.daily_hll;

-- query 28
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT cardinality(X'020C0000');

-- query 29
-- @expect_trino_error=AMBIGUOUS_FUNCTION_CALL,USER_ERROR
SELECT merge(NULL);

-- query 30
SELECT i, to_hex(CAST(TRY_CAST(b AS HyperLogLog) AS VARBINARY)) AS bytes,
       cardinality(CAST(IF(i = 2, X'020C0000', b) AS HyperLogLog)) AS estimate
FROM (VALUES (1,X'020C0000'),(2,X'FF'),(3,X'020C01008129E130')) t(i,b) ORDER BY i;

-- query 31
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT cardinality(TRY_CAST(X'FF' AS HyperLogLog));

-- query 32
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT TRY(cardinality(CAST(X'FF' AS HyperLogLog)));

-- query 33
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT merge(CAST(X'FF' AS HyperLogLog));

-- query 34
SELECT cardinality(merge(h)) AS estimate
FROM (VALUES CAST(X'020C01008129E130' AS HyperLogLog), CAST(X'020B01008038A004' AS HyperLogLog)) t(h);

-- query 35
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT cardinality(merge(h))
FROM (VALUES CAST(X'030100000000' AS HyperLogLog), CAST(X'03020000000000' AS HyperLogLog)) t(h);

-- query 36
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT approx_set(v) FILTER (WHERE i > 0) OVER () FROM ${case_db}.public_hll_samples;

-- query 37
-- @expect_trino_error=NULL_TREATMENT_NOT_ALLOWED,USER_ERROR
SELECT approx_set(v) IGNORE NULLS OVER () FROM ${case_db}.public_hll_samples;

-- query 38
-- @expect_trino_error=NULL_TREATMENT_NOT_ALLOWED,USER_ERROR
SELECT approx_set(v) RESPECT NULLS OVER () FROM ${case_db}.public_hll_samples;

-- query 39
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT merge(DISTINCT CAST(sketch AS HyperLogLog)) FROM ${case_db}.daily_hll;

-- query 40
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT merge(h ORDER BY h) FROM (SELECT empty_approx_set() AS h) t;

-- query 41
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT empty_approx_set() = empty_approx_set();

-- query 42
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT DISTINCT empty_approx_set();

-- query 43
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT row_number() OVER (ORDER BY empty_approx_set());

-- query 44
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT row_number() OVER (PARTITION BY empty_approx_set());

-- query 45
SELECT cardinality(merge(CAST(NULL AS HyperLogLog))) AS absent,
       cardinality(merge(empty_approx_set())) AS present;

-- query 46
SELECT cardinality(approx_set(v)) AS absent
FROM ${case_db}.public_hll_samples WHERE i < 0;

-- query 47
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
CREATE TABLE ${case_db}.invalid_hll (sketch HyperLogLog);

-- query 48
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT day, cardinality(approx_set(v) FILTER (WHERE i > 0)) AS estimate
FROM ${case_db}.public_hll_samples GROUP BY day ORDER BY day;

-- query 49
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT approx_set(TIME '12:34:56');

-- query 50
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT approx_set(INTERVAL '1' DAY) OVER ();

-- query 51
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT approx_set(INTERVAL '1' YEAR);

-- query 52
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT max_by(d, CAST(sketch AS HyperLogLog)) FROM ${case_db}.daily_hll;

-- query 53
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT min_by(d, CAST(sketch AS HyperLogLog)) OVER () FROM ${case_db}.daily_hll;

-- query 54
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT max(empty_approx_set());

-- query 55
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT min(empty_approx_set(), 1);

-- query 56
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT approx_distinct(empty_approx_set());

-- query 57
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT map_agg(CAST(sketch AS HyperLogLog), d) FROM ${case_db}.daily_hll;

-- query 58
SELECT cardinality(max_by(h, i)) AS estimate, max_by(i, CAST(h AS VARBINARY)) AS id
FROM (VALUES (1, empty_approx_set()), (2, CAST(X'020C01008129E130' AS HyperLogLog))) t(i,h);

-- query 59
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
CREATE TABLE ${case_db}.invalid_nested_hll (sketch ARRAY(HyperLogLog));
