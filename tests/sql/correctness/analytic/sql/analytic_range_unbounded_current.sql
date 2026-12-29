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
-- 1. Validate RANGE UNBOUNDED PRECEDING TO CURRENT ROW semantics.
-- 2. Prevent regressions in RANGE frame ordering behavior.
-- Test Flow:
-- 1. Create/reset source table.
-- 2. Insert deterministic rows with duplicate order keys.
-- 3. Compute RANGE-frame SUM and assert output.
-- query 1
CREATE TABLE ${case_db}.t_analytic_range_unbounded_current (
    grp VARCHAR(10),
    ord_key INT,
    v INT
) WITH (format_version = 3);

-- query 2
INSERT INTO ${case_db}.t_analytic_range_unbounded_current VALUES
    ROW('A', 1, 10),
    ROW('A', 2, 20),
    ROW('A', 2, 30),
    ROW('A', 3, 40);

-- query 3
SELECT
    grp,
    ord_key,
    v,
    SUM(v) OVER (
        PARTITION BY grp ORDER BY ord_key
        RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS range_sum
FROM ${case_db}.t_analytic_range_unbounded_current
ORDER BY grp, ord_key, v;

-- query 4
-- @non_trino=Trino refuses this with INVALID_WINDOW_FRAME.
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT count(*) OVER (ORDER BY k RANGE BETWEEN a FOLLOWING AND b FOLLOWING)
FROM (VALUES (BIGINT '9223372036854775807',BIGINT '1',BIGINT '-1')) t(k,a,b);

-- query 5
-- @expect_trino_error=INVALID_WINDOW_FRAME,USER_ERROR
SELECT count(*) OVER (ORDER BY k RANGE BETWEEN a FOLLOWING AND b FOLLOWING)
FROM (VALUES (CAST(NULL AS BIGINT),BIGINT '1',BIGINT '-1')) t(k,a,b);

-- query 6
WITH v AS (
    SELECT i, count(*) OVER w AS n, sum(1) OVER w AS s
    FROM (VALUES 1,2) t(i)
    WINDOW w AS (ORDER BY i ROWS BETWEEN CAST(floor(random()*2) AS BIGINT) PRECEDING AND CURRENT ROW)
)
SELECT bool_and(n=s AND n BETWEEN 1 AND i) AS shared_bound FROM v;

-- query 7
WITH v AS (
    SELECT i, count(*) OVER (ORDER BY i RANGE BETWEEN d PRECEDING AND CURRENT ROW) AS n
    FROM (SELECT i, IF(i=1024,1023,0) AS d FROM TABLE(sequence(1,1024)) t(i)) s
)
SELECT count(*) AS num_rows, bool_and(n=IF(i=1024,1024,1)) AS verified FROM v;
