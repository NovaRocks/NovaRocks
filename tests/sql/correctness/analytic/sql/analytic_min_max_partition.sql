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
-- 1. Validate MIN/MAX as partition windows.
-- 2. Prevent regressions in partition-scoped extrema propagation.
-- Test Flow:
-- 1. Create/reset source table.
-- 2. Insert deterministic partitioned rows.
-- 3. Compute partition MIN/MAX and assert ordered output.
-- query 1
CREATE TABLE ${case_db}.t_analytic_min_max_partition (
    grp VARCHAR(10),
    id INT,
    v INT
) WITH (format_version = 3);

-- query 2
INSERT INTO ${case_db}.t_analytic_min_max_partition VALUES
    ROW('A', 1, 9),
    ROW('A', 2, 3),
    ROW('A', 3, 7),
    ROW('B', 4, NULL),
    ROW('B', 5, 8);

-- query 3
SELECT
    grp,
    id,
    v,
    MIN(v) OVER (PARTITION BY grp) AS min_v,
    MAX(v) OVER (PARTITION BY grp) AS max_v
FROM ${case_db}.t_analytic_min_max_partition
ORDER BY grp, id;

-- query 4
WITH input(i,r) AS (
    VALUES (1,CAST(ROW(2,9) AS ROW(a INTEGER,b INTEGER))),
           (2,CAST(ROW(1,8) AS ROW(a INTEGER,b INTEGER))),
           (3,CAST(ROW(2,3) AS ROW(a INTEGER,b INTEGER))),
           (4,CAST(NULL AS ROW(a INTEGER,b INTEGER)))
), chosen AS (
    SELECT i,min(r) OVER w AS lo,max(r) OVER w AS hi FROM input
    WINDOW w AS (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
)
SELECT i,lo,hi,lo.a AS low_key,hi.b AS high_payload FROM chosen ORDER BY i;
