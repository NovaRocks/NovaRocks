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
-- 1. Validate basic CROSS JOIN LATERAL UNNEST row expansion.
-- 2. Prevent regressions in table-function output cardinality.
-- Test Flow:
-- 1. Build single-row array source.
-- 2. Expand with UNNEST.
-- 3. Assert ordered output rows.
-- query 1
SELECT x
FROM (
    SELECT [1, 2, 3] AS arr
) t
CROSS JOIN  UNNEST(t.arr) AS u(x)
ORDER BY x;

-- query 2
SELECT x, hit
FROM (VALUES 1,2) t(x)
CROSS JOIN UNNEST(ARRAY[x IN (VALUES 1)]) AS u(hit)
ORDER BY x;
