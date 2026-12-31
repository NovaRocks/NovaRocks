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
-- Test Objective:
-- 1. Validate corr/covar and variance/stddev families on empty, nullable, and windowed inputs.
-- 2. Preserve legacy null/phase-sensitive semantics from test_statistic and test_always_null_statistic_funcs.
-- Test Flow:
-- 1. Create/reset a nullable statistics source table.
-- 2. Insert deterministic rows with one null-only group and one populated group.
-- 3. Snapshot scalar, staged, and windowed statistics outputs.
-- query 1
CREATE TABLE ${case_db}.t_agg_statistic_null_window (
    no INT,
    k DECIMAL(10, 2),
    v DECIMAL(10, 2)
) WITH (format_version = 3);

INSERT INTO ${case_db}.t_agg_statistic_null_window VALUES
    ROW(1, 10, NULL),
    ROW(2, 10, 11),
    ROW(2, 20, 22),
    ROW(2, 25, NULL),
    ROW(2, 30, 35);
SELECT
    corr(k, v) IS NULL AS corr_empty_is_null,
    covar_samp(k, v) IS NULL AS covar_samp_empty_is_null,
    covar_pop(k, v) IS NULL AS covar_pop_empty_is_null
FROM ${case_db}.t_agg_statistic_null_window
WHERE no = 999;

-- query 2
SELECT
    ABS(corr(k, v) - 0.9988445981121532) / 0.9988445981121532 < 0.00001 AS corr_match,
    ABS(covar_samp(k, v) - 120) / 120 < 0.00001 AS covar_samp_match,
    ABS(covar_pop(k, v) - 80) / 80 < 0.00001 AS covar_pop_match
FROM ${case_db}.t_agg_statistic_null_window
WHERE no = 2;

-- query 3
SELECT
    ABS(co - 0.9988445981121532) / 0.9988445981121532 < 0.00001 AS corr_match,
    total = 4 AS pair_count_match
FROM (
    SELECT

        corr(k, v) AS co,
        COUNT(DISTINCT k) AS total
    FROM ${case_db}.t_agg_statistic_null_window
    WHERE no = 2
) t;

-- query 4
SELECT
    ROUND(var_samp(x), 3) AS var_samp_v,
    ROUND(var_samp(x), 3) AS variance_samp_v,
    ROUND(stddev_samp(x), 3) AS stddev_samp_v
FROM (
    SELECT 1 AS x
    UNION ALL
    SELECT 2
    UNION ALL
    SELECT 3
) t;

-- query 5
SELECT
    ROUND(var_samp(x), 3) IS NULL AS var_samp_is_null,
    ROUND(var_samp(x), 3) IS NULL AS variance_samp_is_null,
    ROUND(stddev_samp(x), 3) IS NULL AS stddev_samp_is_null
FROM (
    SELECT 1 AS x
) t;

-- query 6
SELECT
    no,
    k,
    ROUND(covar_samp(k, v) OVER (
        PARTITION BY no
        ORDER BY k
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ), 3) AS covar_samp_window,
    ROUND(var_samp(k) OVER (
        PARTITION BY no
        ORDER BY k
        ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
    ), 3) AS var_samp_window
FROM ${case_db}.t_agg_statistic_null_window
ORDER BY no, k;

-- query 7
SELECT geometric_mean(x) AS gm, skewness(x) AS skew, kurtosis(x) AS excess,
       regr_slope(y,x) AS slope, regr_intercept(y,x) AS intercept
FROM (VALUES (1e0, 2e0)) t(x,y) WHERE false;

-- query 8
SELECT is_nan(skewness(x)) AS skew_nan, is_nan(kurtosis(x)) AS excess_nan,
       regr_slope(y,x) AS slope, regr_intercept(y,x) AS intercept,
       geometric_mean(0) AS zero_mean, is_nan(geometric_mean(-1)) AS negative_nan
FROM (VALUES (1e0,2e0),(1,3),(1,4),(1,5)) t(x,y);

-- query 9
SELECT regr_slope(y,x) AS slope, regr_intercept(y,x) AS intercept,
       regr_slope(DISTINCT y,x) AS distinct_slope
FROM (VALUES (1e0,2e0),(NULL,100),(3,6),(4,NULL),(1,2)) t(x,y);

-- query 10
SELECT is_infinite(regr_slope(y,x)) AS real_overflow, regr_intercept(y,x) AS intercept
FROM (VALUES (REAL '0', REAL '0'), (REAL '1e30', REAL '1e-20')) t(y,x);

-- query 11
SELECT count(*) AS n, is_nan(geometric_mean(x)) AS mean_nan, is_nan(skewness(x)) AS skew_nan
FROM (VALUES 3e0,7e0,2e0,3e0,2e0,1e0,1e0,2e0,DOUBLE 'NaN',4e0,6e0,0e0,
             DOUBLE 'NaN',9e0,8e0,2e0,7e0,4e0,9e0,0e0,7e0) t(x);

-- query 12
SELECT var_samp(DISTINCT x) OVER () AS exact_keys,
       var_samp(DISTINCT CAST(x AS DOUBLE)) OVER () AS rounded_keys
FROM (VALUES 9007199254740992,9007199254740993) t(x);

-- query 13
SELECT covar_samp(DISTINCT y,x) OVER () AS implicit_pair,
       covar_samp(DISTINCT CAST(y AS DOUBLE),x) OVER () AS wide_pair,
       covar_samp(y,x) OVER () AS ordinary_pair,
       typeof(corr(DISTINCT y,x) OVER ()) AS pair_type
FROM (VALUES (16777216,0),(16777217,0)) t(y,x);

-- query 14
SELECT var_samp(DISTINCT y) OVER () AS signed_zero,
       covar_samp(DISTINCT y,x) OVER () AS pairs,
       corr(DISTINCT y,x) OVER () AS constant_y
FROM (VALUES (DOUBLE '-0.0',1e0),(0e0,1e0),(0e0,2e0)) t(y,x);

-- query 15
SELECT var_samp(DISTINCT x) OVER () AS sample_v, stddev(DISTINCT x) OVER () AS sample_d
FROM (VALUES 1000000000000,1000000000001,1000000000002,1000000000002) t(x);

-- query 16
-- DISTINCT compares whole argument rows. The second group repeats its first
-- member under another second member, the third has one valid sample.
WITH pairs(g, y, x) AS (
    VALUES (1, 1e0, 2e0), (1, 1e0, 2e0), (1, 3e0, 6e0), (1, 5e0, 4e0),
           (2, 1e0, 2e0), (2, 1e0, 5e0), (2, 4e0, 8e0), (2, 4e0, 8e0),
           (3, 7e0, 1e0), (3, 7e0, 1e0), (3, NULL, 1e0), (4, NULL, NULL)
)
SELECT g, var_samp(DISTINCT y) AS vs, variance(DISTINCT y) AS v, var_pop(DISTINCT y) AS vp,
       stddev_samp(DISTINCT y) AS ds, stddev(DISTINCT y) AS d, stddev_pop(DISTINCT y) AS dp,
       round(corr(DISTINCT y, x), 10) AS r, covar_samp(DISTINCT y, x) AS cs, covar_pop(DISTINCT y, x) AS cp,
       round(covar_pop(y, x), 6) AS repeated
FROM pairs GROUP BY g ORDER BY g;

-- query 17
-- Two NaN rows and two signed zeros are each one value.
SELECT var_pop(DISTINCT x) FILTER (WHERE g = 1) AS nans,
       var_samp(DISTINCT x) FILTER (WHERE g = 1) AS one_nan,
       var_samp(DISTINCT x) FILTER (WHERE g = 2) AS zeros,
       covar_pop(DISTINCT x, x) FILTER (WHERE g = 2) AS zero_pairs
FROM (VALUES (1, nan()), (1, nan()), (2, DOUBLE '-0.0'), (2, DOUBLE '0.0')) t(g, x);

-- query 18
SELECT var_samp(DISTINCT x) AS exact_keys,
       var_samp(DISTINCT CAST(x AS DOUBLE)) AS rounded_keys,
       typeof(var_samp(DISTINCT x)) AS from_bigint,
       corr(DISTINCT CAST(x AS REAL), CAST(x AS REAL)) AS real_pair,
       typeof(corr(DISTINCT CAST(x AS REAL), CAST(x AS REAL))) AS from_real
FROM (VALUES 9007199254740992, 9007199254740993) t(x);

-- query 19
SELECT g, bool_and(DISTINCT b) AS a, every(DISTINCT b) AS e, bool_or(DISTINCT b) AS o
FROM (VALUES (1, true), (1, true), (1, NULL), (2, true), (2, false), (2, false),
             (3, CAST(NULL AS BOOLEAN)), (3, NULL)) t(g, b)
GROUP BY g ORDER BY g;

-- query 20
-- Aggregates that keep their own distinct state or ignore repeats. Column u
-- holds each x once.
SELECT round(geometric_mean(DISTINCT x), 10) AS gm, round(skewness(DISTINCT z), 10) AS skew,
       round(kurtosis(DISTINCT z), 10) AS excess, round(regr_slope(DISTINCT x, z), 10) AS slope,
       round(regr_intercept(DISTINCT x, z), 10) AS intercept,
       bitwise_and_agg(DISTINCT x) AS band, bitwise_or_agg(DISTINCT x) AS bor,
       bitwise_xor_agg(DISTINCT x) AS bxor, sum(DISTINCT x) AS s, avg(DISTINCT x) AS a,
       min(DISTINCT x) AS lo, max(DISTINCT x) AS hi, approx_distinct(DISTINCT x) AS ndv,
       approx_distinct(DISTINCT x, 0.01e0) AS close_ndv, min_by(DISTINCT z, k) AS first_z,
       max_by(DISTINCT z, k) AS last_z, histogram(DISTINCT x) AS h,
       multimap_agg(DISTINCT x, x) AS mm, map_agg(DISTINCT x, x) AS m,
       map_union(DISTINCT map(ARRAY[x], ARRAY[x])) AS mu,
       checksum(DISTINCT x) = checksum(u) FILTER (WHERE u IS NOT NULL) AS same_checksum,
       numeric_histogram(DISTINCT 10, CAST(x AS DOUBLE)) AS nh,
       cardinality(approx_set(DISTINCT x)) AS users, cardinality(make_set_digest(DISTINCT x)) AS digest,
       value_at_quantile(qdigest_agg(DISTINCT x), 0.4e0) AS q,
       value_at_quantile(tdigest_agg(DISTINCT CAST(x AS DOUBLE)), 0e0) AS t,
       listagg(DISTINCT CAST(x AS VARCHAR), ',') WITHIN GROUP (ORDER BY CAST(x AS VARCHAR)) AS joined
FROM (VALUES (BIGINT '1', 2e0, 1, BIGINT '1'), (1, 3e0, 2, NULL), (1, 2e0, 1, NULL), (2, 2e0, 4, 2),
             (3, 9e0, 5, 3), (3, 9e0, 5, NULL), (4, 5e0, 3, 4)) t(x, z, k, u);

-- query 21
SELECT x % 2 AS g, round(geometric_mean(DISTINCT x), 10) AS gm, round(skewness(DISTINCT z), 10) AS skew,
       round(kurtosis(DISTINCT z), 10) AS excess, round(regr_slope(DISTINCT x, z), 10) AS slope,
       round(regr_intercept(DISTINCT x, z), 10) AS intercept,
       bitwise_and_agg(DISTINCT x) AS band, bitwise_or_agg(DISTINCT x) AS bor,
       bitwise_xor_agg(DISTINCT x) AS bxor, sum(DISTINCT x) AS s, avg(DISTINCT x) AS a,
       min(DISTINCT x) AS lo, max(DISTINCT x) AS hi, approx_distinct(DISTINCT x) AS ndv,
       approx_distinct(DISTINCT x, 0.01e0) AS close_ndv, min_by(DISTINCT z, k) AS first_z,
       max_by(DISTINCT z, k) AS last_z, histogram(DISTINCT x) AS h,
       multimap_agg(DISTINCT x, x) AS mm, map_agg(DISTINCT x, x) AS m,
       map_union(DISTINCT map(ARRAY[x], ARRAY[x])) AS mu,
       checksum(DISTINCT x) = checksum(u) FILTER (WHERE u IS NOT NULL) AS same_checksum,
       numeric_histogram(DISTINCT 10, CAST(x AS DOUBLE)) AS nh,
       cardinality(approx_set(DISTINCT x)) AS users, cardinality(make_set_digest(DISTINCT x)) AS digest,
       value_at_quantile(qdigest_agg(DISTINCT x), 0.4e0) AS q,
       value_at_quantile(tdigest_agg(DISTINCT CAST(x AS DOUBLE)), 0e0) AS t,
       listagg(DISTINCT CAST(x AS VARCHAR), ',') WITHIN GROUP (ORDER BY CAST(x AS VARCHAR)) AS joined
FROM (VALUES (BIGINT '1', 2e0, 1, BIGINT '1'), (1, 3e0, 2, NULL), (1, 2e0, 1, NULL), (2, 2e0, 4, 2),
             (3, 9e0, 5, 3), (3, 9e0, 5, NULL), (4, 5e0, 3, 4)) t(x, z, k, u)
GROUP BY 1 ORDER BY g;
