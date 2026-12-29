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
