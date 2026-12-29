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
-- Lock in dimensional CBO cost output for scan/filter, join, and TopN plans.
-- Every column is fixed width and the worker count is pinned, so the golden
-- result keeps the exact sizes and costs instead of placeholders.
-- Each base scan reports its manifest row count. Exchanges own transfer cost.
-- The broadcast join charges the three copies of the build hash table.
SET SESSION cost_estimation_worker_count = 3;
DROP TABLE IF EXISTS ${case_db}.cost_model_explain_t;
CREATE TABLE ${case_db}.cost_model_explain_t (k INT, v INT);
INSERT INTO ${case_db}.cost_model_explain_t
    SELECT generate_series, generate_series * 10
    FROM TABLE(sequence(1, 1000)) AS generate_series(generate_series);
ANALYZE ${case_db}.cost_model_explain_t;

-- @exact_explain_estimates=true
-- @non_trino=The verbose plan includes NovaRocks fragment placement and driver domains.
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT * FROM ${case_db}.cost_model_explain_t WHERE v > 10;

-- @exact_explain_estimates=true
-- @non_trino=The verbose plan includes NovaRocks fragment placement and driver domains.
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT cost_model_explain_t.k, cost_model_explain_t.v, gs.generate_series AS rk
FROM ${case_db}.cost_model_explain_t
JOIN TABLE(sequence(1, 100)) gs(generate_series)
    ON cost_model_explain_t.k = gs.generate_series;

-- @exact_explain_estimates=true
-- @non_trino=The verbose plan includes NovaRocks fragment placement and driver domains.
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT * FROM ${case_db}.cost_model_explain_t ORDER BY v DESC LIMIT 10;
