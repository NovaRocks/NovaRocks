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

-- Test Objective:
-- 1. EXPLAIN ANALYZE executes the distributed plan and renders actual metrics.
DROP TABLE IF EXISTS ${case_db}.explain_analyze_actuals_l;
DROP TABLE IF EXISTS ${case_db}.explain_analyze_actuals_r;
CREATE TABLE ${case_db}.explain_analyze_actuals_l (k INT, v INT);
CREATE TABLE ${case_db}.explain_analyze_actuals_r (k INT, v INT);
INSERT INTO ${case_db}.explain_analyze_actuals_l VALUES ROW(1, 10), ROW(2, 20), ROW(3, 30);
INSERT INTO ${case_db}.explain_analyze_actuals_r VALUES ROW(1, 100), ROW(2, 200), ROW(4, 400);

-- @skip_result_check=true
-- @result_contains=Planning:
-- @result_contains=Rows: 1
-- @result_contains=Profile: tasks=
-- @result_contains=HASH JOIN (BROADCAST, INNER
-- @result_contains=act={rows=
-- @result_contains=peak-mem=
EXPLAIN ANALYZE
SELECT COUNT(*)
FROM ${case_db}.explain_analyze_actuals_l l
INNER JOIN ${case_db}.explain_analyze_actuals_r r ON l.k = r.k;

-- A single partition occupies one of four consumers. The three empty
-- drivers contribute to both the mean and the population deviation.
-- @skip_result_check=true
-- @result_contains=LOCAL EXCHANGE
-- @result_contains=HashToLanes H=[
-- @result_contains=ROW NUMBER
-- @result_contains=sort=None, K=unbounded
-- @result_contains=lane-input [ROW_NUMBER]: nonempty=1/4, avg=1.00, relative-stddev=173.21%
EXPLAIN ANALYZE WITH SESSION task_concurrency = 4
SELECT k, row_number() OVER (PARTITION BY k) AS rn
FROM (VALUES 1,1,1,1) t(k);

-- The same table supports a single compute lane fed by multiple scan drivers.
-- @skip_result_check=true
-- @result_contains=ScanParallelism:
-- @result_contains=ConnectorScanWidth=2
-- @result_contains=ConnectorTaskLimit=2
-- @result_contains=ConnectorComputeWidth=1
EXPLAIN ANALYZE WITH SESSION task_concurrency = 1, max_drivers_per_task = 2
SELECT k, v FROM ${case_db}.explain_analyze_actuals_l;

-- The same input can also feed the four computation lanes from one reader.
-- @skip_result_check=true
-- @result_contains=ConnectorScanWidth=1
-- @result_contains=ConnectorTaskLimit=1
-- @result_contains=ConnectorComputeWidth=4
-- @result_contains=ConnectorTaskPeakActiveSplits=1
EXPLAIN ANALYZE WITH SESSION task_concurrency = 4, max_drivers_per_task = 1
SELECT k, v FROM ${case_db}.explain_analyze_actuals_l;

-- @skip_trino=NovaRocks per-Task accounting and physical operator names.
-- @skip_result_check=true
-- @result_contains=Rows: 1
-- @result_contains=fused with MERGING-EXCHANGE
-- @result_contains=receivedRows=
-- @result_contains=mergedRows=2, skippedRows=1, rows=1
-- @result_contains=peak-mem=
EXPLAIN ANALYZE SELECT k FROM ${case_db}.explain_analyze_actuals_l ORDER BY k OFFSET 1 LIMIT 1;
