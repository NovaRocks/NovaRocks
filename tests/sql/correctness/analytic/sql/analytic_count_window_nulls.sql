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
-- 1. Validate COUNT(*) vs COUNT(expr) in window context.
-- 2. Check exact distinct counts across frames, peers and SQL nulls.
-- Test Flow:
-- 1. Create/reset source table.
-- 2. Insert deterministic rows with NULL values.
-- 3. Compute window counts and assert ordered output.
-- query 1
CREATE TABLE ${case_db}.t_analytic_count_window_nulls (
    grp VARCHAR(10),
    ts INT,
    v INT
) WITH (format_version = 3);

-- query 2
INSERT INTO ${case_db}.t_analytic_count_window_nulls VALUES
    ROW('A', 1, 10),
    ROW('A', 2, NULL),
    ROW('A', 3, 30),
    ROW('B', 1, NULL);

-- query 3
SELECT
    grp,
    ts,
    v,
    COUNT(*) OVER (PARTITION BY grp ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cnt_all,
    COUNT(v) OVER (PARTITION BY grp ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cnt_v
FROM ${case_db}.t_analytic_count_window_nulls
ORDER BY grp, ts;

-- query 4
SELECT i, count(*) OVER w AS n, count(x) OVER w AS present_n, sum(x) OVER w AS total
FROM (VALUES (1,BIGINT '2'),(2,NULL),(3,BIGINT '-2'),(4,NULL)) t(i,x)
WINDOW w AS (ORDER BY i ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)
ORDER BY i;

-- query 5
WITH events(seq, event_time, user_id, paid) AS (
    VALUES (1, TIME '09:00:00', 'A', true),
           (2, TIME '09:10:00', 'B', true),
           (3, TIME '09:20:00', 'A', false),
           (4, TIME '09:30:00', 'C', NULL),
           (5, TIME '09:40:00', 'C', false),
           (6, TIME '09:50:00', NULL, true)
)
SELECT event_time, user_id,
       count(DISTINCT user_id) OVER (
           ORDER BY seq ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
       ) AS cumulative_uv,
       count(DISTINCT user_id) OVER w AS rolling_uv,
       count_if(DISTINCT paid) OVER w AS has_payment
FROM events
WINDOW w AS (ORDER BY seq ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
ORDER BY seq;

-- query 6
SELECT j, count(DISTINCT x) OVER () AS all_n,
       count(DISTINCT x) OVER (PARTITION BY i) AS grouped_n,
       count(DISTINCT x) OVER (ORDER BY i) AS peers_n,
       count(DISTINCT x) OVER (ORDER BY i, j ROWS BETWEEN n PRECEDING AND CURRENT ROW) AS dynamic_n,
       count(DISTINCT x) OVER (ORDER BY i RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS range_n,
       count(DISTINCT x) OVER (ORDER BY i GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE GROUP) AS excluded_n,
       count(DISTINCT x) OVER (ORDER BY i, j ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS suffix_n
FROM (VALUES (1,1,1,7),(2,2,0,7),(3,2,2,8),(4,3,0,NULL)) t(j,i,n,x)
ORDER BY j;

-- query 7
SELECT i, count(DISTINCT x ORDER BY i) OVER () AS n,
       count(DISTINCT ROW(x, CAST(NULL AS INTEGER))) OVER () AS row_n,
       count(DISTINCT x) OVER prev AS prev_n,
       count_if(DISTINCT CAST(NULL AS BOOLEAN)) OVER prev AS paid
FROM (VALUES (1,7),(2,7)) t(i,x)
WINDOW prev AS (ORDER BY i ROWS BETWEEN 1 PRECEDING AND 1 PRECEDING)
ORDER BY i;

-- query 8
-- @expect_trino_error=EXPRESSION_NOT_IN_DISTINCT,USER_ERROR
SELECT count(DISTINCT x ORDER BY i) FROM (VALUES (1,7),(2,7)) t(i,x);

-- query 9
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT count(DISTINCT x,i) OVER () FROM (VALUES (1,7),(2,7)) t(i,x);

-- query 10
SELECT count(r) OVER () AS present_rows,
       count(DISTINCT r) OVER () AS distinct_rows
FROM (SELECT IF(i = 3, NULL, ROW(1, CAST(NULL AS INTEGER))) AS r
      FROM (VALUES 1, 2, 3) t(i)) s;
