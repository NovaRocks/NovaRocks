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
-- Values and types captured from Trino 484.

-- query 1
SELECT approx_percentile(x, w, 0.5) AS median, approx_percentile(x,w,ARRAY[DOUBLE '0',DOUBLE '0.5',DOUBLE '1']) AS bounds FROM (VALUES (BIGINT '0', DOUBLE '1.1'), (BIGINT '10', DOUBLE '1.9'), (BIGINT '20', DOUBLE '1.1'), (BIGINT '30', DOUBLE '1.9')) t(x,w);

-- query 2
SELECT approx_percentile(x, w, 0.5) AS median, approx_percentile(x,w,ARRAY[DOUBLE '0',DOUBLE '1']) AS bounds FROM (VALUES (REAL '0', DOUBLE '1.1'), (REAL '10', DOUBLE '1.9'), (REAL '20', DOUBLE '1.1'), (REAL '30', DOUBLE '1.9')) t(x,w);

-- query 3
SELECT approx_percentile(x, w, 0.5) AS median, approx_percentile(x,w,ARRAY[DOUBLE '0',DOUBLE '1']) AS bounds FROM (VALUES (DOUBLE '0', DOUBLE '1.1'), (DOUBLE '10', DOUBLE '1.9'), (DOUBLE '20', DOUBLE '1.1'), (DOUBLE '30', DOUBLE '1.9')) t(x,w);

-- query 4
SELECT approx_percentile(x, w, p) AS median FROM (VALUES (BIGINT '2', DOUBLE '0.5', CAST(NULL AS DOUBLE)), (BIGINT '4', DOUBLE '2', DOUBLE '0.5'), (CAST(NULL AS BIGINT), DOUBLE '0', DOUBLE '1.5')) t(x,w,p);

-- query 5
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT approx_percentile(x, DOUBLE '0.5', DOUBLE '0.5') AS invalid FROM (VALUES DOUBLE '2') t(x);

-- query 6
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT approx_percentile(x, DOUBLE '1.0', DOUBLE '1.5') AS invalid FROM (VALUES BIGINT '2') t(x);

-- query 7
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT approx_percentile(x, DOUBLE '0.5') AS invalid FROM (VALUES BIGINT '9007199254740993') t(x);

-- query 8
SELECT approx_percentile(x, DOUBLE '0.5') AS median FROM (VALUES BIGINT '9007199254740994') t(x);

-- query 9
SELECT approx_percentile(x, ARRAY[DOUBLE '0', DOUBLE '1']) AS bounds FROM (VALUES BIGINT '-9223372036854775808', BIGINT '9223372036854775807') t(x);

-- query 10
SELECT tdigest_agg(7e0) AS sketch, to_hex(CAST(tdigest_agg(7e0) AS VARBINARY)) AS wire;

-- query 11
WITH sample AS (SELECT tdigest_agg(x,1.5e0) AS d FROM (VALUES 3e0,7e0) t(x))
SELECT value_at_quantile(d,0.6875e0) AS single_q,
       values_at_quantiles(d,ARRAY[0.6875e0]) AS one_q,
       values_at_quantiles(d,ARRAY[0.5e0,0.6875e0]) AS together,
       values_at_quantiles(d,ARRAY[0e0,0.5e0,0.5e0,1e0]) AS repeated,
       values_at_quantiles(d,ARRAY[CAST(NULL AS DOUBLE)]) AS null_element,
       values_at_quantiles(d,ARRAY[]) AS empty_array FROM sample;

-- query 12
SELECT tdigest_agg(x) FILTER (WHERE FALSE) AS absent,
       tdigest_agg(x,CAST(NULL AS DOUBLE)) AS no_weight,
       tdigest_agg(CAST(NULL AS DOUBLE),0.5e0) AS no_value,
       value_at_quantile(tdigest_agg(x) FILTER (WHERE i>1),1e0) AS filtered
FROM (VALUES (1,3e0),(2,CAST(NULL AS DOUBLE)),(3,7e0),(4,11e0)) t(i,x);

-- query 13
SELECT tdigest_agg(x) AS no_rows FROM (VALUES 1e0) t(x) WHERE x < 0;

-- query 14
SELECT i, value_at_quantile(tdigest_agg(x) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND 1 PRECEDING),0e0) AS previous_x,
       value_at_quantile(tdigest_agg(x,1.5e0) OVER (ORDER BY i ROWS 1 PRECEDING),0.5e0) AS middle
FROM (VALUES (1,3e0),(2,CAST(NULL AS DOUBLE)),(3,7e0),(4,11e0)) t(i,x) ORDER BY i;

-- query 15
WITH groups AS (SELECT i, tdigest_agg(x) AS d FROM (VALUES (1,3e0),(2,CAST(NULL AS DOUBLE)),(3,7e0),(4,11e0)) t(i,x) GROUP BY i)
SELECT i, value_at_quantile(merge(d) OVER (ORDER BY i ROWS 1 PRECEDING),1e0) AS maximum
FROM groups ORDER BY i;

-- query 16
WITH groups AS (
    SELECT i, approx_set(x) AS h, qdigest_agg(x) AS q, tdigest_agg(x) AS t
    FROM (VALUES (1,BIGINT '3'),(2,BIGINT '7')) rows_in(i,x) GROUP BY i
)
SELECT cardinality(merge(h)) AS unique_x,
       values_at_quantiles(merge(q ORDER BY i DESC),ARRAY[1e0,0e0]) AS by_rank,
       values_at_quantiles(merge(t ORDER BY i),ARRAY[0e0,1e0]) AS by_centroid,
       TRY(values_at_quantiles(merge(t),ARRAY[1e0,0e0])) AS unsorted FROM groups;

-- query 17
SELECT i,
       value_at_quantile(tdigest_agg(DISTINCT x ORDER BY i DESC) OVER (ORDER BY i ROWS UNBOUNDED PRECEDING),0.5e0) AS pruned,
       value_at_quantile(tdigest_agg(DISTINCT x) OVER (ORDER BY i ROWS UNBOUNDED PRECEDING),0.5e0) AS by_x
FROM (VALUES (1,2),(2,2),(3,9)) t(i,x) ORDER BY i;

-- query 18
SELECT value_at_quantile(tdigest_agg(7e0),DOUBLE 'NaN') AS nan_q,
       values_at_quantiles(tdigest_agg(7e0),ARRAY[DOUBLE '-0.0',DOUBLE '0.0',DOUBLE 'NaN',DOUBLE 'NaN']) AS ordered_q;

-- query 19
SELECT value_at_quantile(tdigest_agg(x,1e308),0.5e0) AS median FROM (VALUES 1e0,2e0) t(x);

-- query 20
SELECT TRY_CAST(X'00' AS tdigest) AS truncated, TRY_CAST(X'ff' AS tdigest) AS bad_version,
       to_hex(CAST(CAST(X'000000000000001C400000000000001C400000000000005940000000000000F03F010000000000000000001C40000000000000F03FFF' AS tdigest) AS VARBINARY)) AS canonical;

-- query 21
SELECT values_at_quantiles(tdigest_agg(DECIMAL '1.5',BIGINT '3'),ARRAY[0,1]) AS bounds, tdigest_agg(NULL,NULL) AS absent;

-- query 22
SELECT value_at_quantile(merge(d),0.5e0) AS empty_value, merge(d) AS present
FROM (VALUES CAST(X'00000000000000f07f000000000000f0ff0000000000004540000000000000000000000000' AS tdigest)) t(d);

-- query 23
SELECT merge(d) AS kept
FROM (VALUES CAST(X'000000000000001c400000000000001c400000000000004540000000000000f03f010000000000000000001c40000000000000f03f' AS tdigest)) t(d);

-- query 24
SELECT merge(d) AS no_sketch FROM (VALUES CAST(NULL AS tdigest)) t(d);

-- query 25
SELECT value_at_quantile(tdigest_agg(7e0),NULL) AS null_q, values_at_quantiles(tdigest_agg(7e0),NULL) AS null_array;

-- query 26
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT values_at_quantiles(tdigest_agg(7e0),ARRAY[DOUBLE '0.0',DOUBLE '-0.0']);

-- query 27
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT tdigest_agg(1e0,0.5e0);

-- query 28
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT tdigest_agg(DOUBLE 'NaN',0.5e0);

-- query 29
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT tdigest_agg(DOUBLE 'NaN',1e0);

-- query 30
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT tdigest_agg(DOUBLE 'Infinity');

-- query 31
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT tdigest_agg(1e0,DOUBLE 'Infinity');

-- query 32
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT tdigest_agg(1e0,DOUBLE 'NaN');

-- query 33
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT tdigest_agg(TIME '00:00:00');

-- query 34
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT tdigest_agg(1,INTERVAL '1' DAY);

-- query 35
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT values_at_quantiles(tdigest_agg(7e0),ARRAY[1e0,0e0]);

-- query 36
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT values_at_quantiles(tdigest_agg(7e0),ARRAY[2e0,0e0]);

-- query 37
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT values_at_quantiles(tdigest_agg(7e0),ARRAY[DOUBLE 'NaN',1e0]);

-- query 38
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT TRY(values_at_quantiles(tdigest_agg(7e0),ARRAY[0e0,2e0]));

-- query 39
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT TRY(value_at_quantile(tdigest_agg(7e0),2e0));

-- query 40
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT CAST(X'00' AS tdigest);

-- query 41
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT TRY(CAST(X'00' AS tdigest));

-- query 42
-- @expect_trino_error=EXPRESSION_NOT_IN_DISTINCT,USER_ERROR
SELECT tdigest_agg(DISTINCT x ORDER BY i)
FROM (VALUES (1,3e0),(2,CAST(NULL AS DOUBLE)),(3,7e0),(4,11e0)) t(i,x);

-- query 43
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT tdigest_agg(x) FILTER (WHERE x>0) OVER ()
FROM (VALUES (1,3e0),(2,CAST(NULL AS DOUBLE)),(3,7e0),(4,11e0)) t(i,x);

-- query 44
-- @expect_trino_error=NULL_TREATMENT_NOT_ALLOWED,USER_ERROR
SELECT tdigest_agg(x) IGNORE NULLS OVER ()
FROM (VALUES (1,3e0),(2,CAST(NULL AS DOUBLE)),(3,7e0),(4,11e0)) t(i,x);

-- query 45
-- @expect_trino_error=NULL_TREATMENT_NOT_ALLOWED,USER_ERROR
SELECT tdigest_agg(x) RESPECT NULLS OVER ()
FROM (VALUES (1,3e0),(2,CAST(NULL AS DOUBLE)),(3,7e0),(4,11e0)) t(i,x);

-- query 46
-- @expect_trino_error=AMBIGUOUS_FUNCTION_CALL,USER_ERROR
SELECT value_at_quantile(NULL,0.5e0);

-- query 47
-- @expect_trino_error=AMBIGUOUS_FUNCTION_CALL,USER_ERROR
SELECT values_at_quantiles(NULL,ARRAY[0.5e0]);

-- query 48
-- @expect_trino_error=AMBIGUOUS_FUNCTION_CALL,USER_ERROR
SELECT merge(NULL);

-- query 49
-- @skip_result_check=true
CREATE TABLE ${case_db}.trc_tdigest_parts (
    p INTEGER, i BIGINT, x DOUBLE, w DOUBLE, raw VARBINARY, q DOUBLE
) WITH (format_version = 3, partitioning = ARRAY['p']);
INSERT INTO ${case_db}.trc_tdigest_parts
SELECT p, i, CASE i WHEN 1 THEN 3e0 WHEN 2 THEN 7e0 ELSE CAST(p AS DOUBLE) END,
       1.5e0, IF(i = 2, X'00', NULL), IF(i = 2, 2e0, 0.5e0)
FROM (VALUES 1,2,3,4,5,6) parts(p)
CROSS JOIN TABLE(sequence(1,2050)) samples(i);

-- query 50
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
WITH daily AS (
    SELECT p, tdigest_agg(x,w) FILTER (WHERE i > 2) AS d
    FROM ${case_db}.trc_tdigest_parts GROUP BY p
)
SELECT values_at_quantiles(merge(d),ARRAY[0e0,1e0]) AS endpoints, count(d) AS sketches
FROM daily;

-- query 51
SELECT value_at_quantile(tdigest_agg(x,w),0.6875e0) AS single_q,
       values_at_quantiles(tdigest_agg(x,w),ARRAY[0.5e0,0.6875e0]) AS both_q
FROM ${case_db}.trc_tdigest_parts WHERE p = 1 AND i <= 2;

-- query 52
SELECT i, IF(i = 2, NULL, value_at_quantile(d,q)) AS masked,
       TRY(values_at_quantiles(d,ARRAY[q,1e0])) AS recovered,
       TRY_CAST(raw AS tdigest) AS decoded,
       IF(i = 2, NULL, CAST(raw AS tdigest)) AS skipped
FROM ${case_db}.trc_tdigest_parts CROSS JOIN (SELECT tdigest_agg(7e0) AS d) sample
WHERE p = 1 AND i <= 3 ORDER BY i;

-- query 53
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT value_at_quantile(d,q)
FROM ${case_db}.trc_tdigest_parts CROSS JOIN (SELECT tdigest_agg(7e0) AS d) sample
WHERE p = 1 AND i <= 3;

-- query 54
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT TRY(value_at_quantile(d,q))
FROM ${case_db}.trc_tdigest_parts CROSS JOIN (SELECT tdigest_agg(7e0) AS d) sample
WHERE p = 1 AND i <= 3;

-- query 55
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT values_at_quantiles(d,ARRAY[0e0,q])
FROM ${case_db}.trc_tdigest_parts CROSS JOIN (SELECT tdigest_agg(7e0) AS d) sample
WHERE p = 1 AND i <= 3;

-- query 56
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT TRY(values_at_quantiles(d,ARRAY[0e0,q]))
FROM ${case_db}.trc_tdigest_parts CROSS JOIN (SELECT tdigest_agg(7e0) AS d) sample
WHERE p = 1 AND i <= 3;

-- query 57
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT TRY(CAST(raw AS tdigest))
FROM ${case_db}.trc_tdigest_parts CROSS JOIN (SELECT tdigest_agg(7e0) AS d) sample
WHERE p = 1 AND i <= 3;

-- query 58
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
CREATE TABLE ${case_db}.invalid_td (v ARRAY(tdigest));

-- query 59
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT tdigest_agg(1e0) = tdigest_agg(2e0);

-- query 60
SELECT i,
       value_at_quantile(tdigest_agg(x) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND n FOLLOWING EXCLUDE CURRENT ROW), 1e0) AS other_max,
       value_at_quantile(tdigest_agg(x,1.5e0) OVER (ORDER BY k GROUPS CURRENT ROW EXCLUDE TIES), 0e0) AS own_min
FROM (VALUES (1,1,2,2e0),(2,1,1,2e0),(3,1,0,3e0),(4,2,1,4e0),(5,2,0,4e0)) t(i,k,n,x)
ORDER BY i;

-- query 61
WITH sketches AS (
    SELECT i,k,tdigest_agg(x) AS d
    FROM (VALUES (1,1,2e0),(2,1,7e0),(3,2,3e0),(4,2,9e0),(5,3,11e0)) t(i,k,x)
    GROUP BY i,k
)
SELECT i, values_at_quantiles(merge(d) OVER (ORDER BY k RANGE BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE GROUP), ARRAY[0e0,1e0]) AS prior_range
FROM sketches ORDER BY i;
