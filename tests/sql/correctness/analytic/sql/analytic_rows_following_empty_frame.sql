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
-- 1. Validate ROWS FOLLOWING window-frame behavior when tail rows produce empty frames.
-- 2. Prevent regressions where empty frames return non-NULL SUM or non-zero COUNT(expr).
-- Test Flow:
-- 1. Create/reset source table.
-- 2. Insert deterministic ordered rows with nullable values.
-- 3. Compute SUM/COUNT over FOLLOWING frame and assert ordered output.
-- query 1
CREATE TABLE ${case_db}.t_analytic_rows_following_empty_frame (
    grp VARCHAR(10),
    ts INT,
    v INT
) WITH (format_version = 3);

-- query 2
INSERT INTO ${case_db}.t_analytic_rows_following_empty_frame VALUES
    ROW('A', 1, 10),
    ROW('A', 2, 20),
    ROW('A', 3, NULL),
    ROW('A', 4, 40);

-- query 3
SELECT
    grp,
    ts,
    v,
    SUM(v) OVER (
        PARTITION BY grp ORDER BY ts
        ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING
    ) AS sum_follow,
    COUNT(v) OVER (
        PARTITION BY grp ORDER BY ts
        ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING
    ) AS cnt_follow
FROM ${case_db}.t_analytic_rows_following_empty_frame
ORDER BY grp, ts;

-- query 4
SELECT ts,
       nth_value(ts,1) OVER w AS head_ts, last_value(v) IGNORE NULLS OVER w AS tail_v,
       count(*) OVER w AS n
FROM ${case_db}.t_analytic_rows_following_empty_frame
WINDOW w AS (PARTITION BY grp ORDER BY ts ROWS BETWEEN 1 PRECEDING AND (4-ts) FOLLOWING EXCLUDE CURRENT ROW)
ORDER BY ts;

-- query 5
SELECT i, count(*) OVER w AS n, count(x) OVER w AS present_n, sum(x) OVER w AS total
FROM (VALUES (1,BIGINT '2'),(2,NULL),(3,BIGINT '-2'),(4,NULL)) t(i,x)
WINDOW w AS (ORDER BY i ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING)
ORDER BY i;

-- query 6
SELECT i, sum(v) OVER w AS suffix_sum, count(v) OVER w AS present_n
FROM (VALUES (1,BIGINT '1'),(2,BIGINT '2'),(3,BIGINT '4')) t(i,v)
WINDOW w AS (ORDER BY i ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING EXCLUDE CURRENT ROW)
ORDER BY i;

-- query 7
-- @non_trino=Trino rejects a BIGINT overflow in an intermediate sum; NovaRocks checks the result of each frame.
SELECT i, sum(v) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING
    AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) AS rest
FROM (VALUES (1,BIGINT '9223372036854775807'),(2,BIGINT '1')) t(i,v)
ORDER BY i;
