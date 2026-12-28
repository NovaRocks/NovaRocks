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
-- 1. Join a selective build side by broadcast so that one runtime filter reaches the probe scan.
-- 2. Check the rows and the sum with runtime filters on and off.
-- Maintenance:
-- `--verify-profile global-runtime-filter-off` counts the runtime filter channels of the only SELECT.
-- Keep one SELECT, and never set enable_dynamic_filtering or disable optimizer rules here.
-- Rows: keys 11 and 29 match 10 probe rows each; the ids add up to 10 * (11 + 29) + 2 * 600 * 45.

CREATE TABLE ${case_db}.rf_profile_probe (
    id INT NOT NULL,
    k INT
) WITH (format_version = 3);

CREATE TABLE ${case_db}.rf_profile_build (
    k INT,
    flag VARCHAR(8)
) WITH (format_version = 3);

INSERT INTO ${case_db}.rf_profile_probe
SELECT generate_series AS id, generate_series % 600 AS k
FROM TABLE(sequence(1, 6000)) AS generate_series(generate_series);

INSERT INTO ${case_db}.rf_profile_build
SELECT generate_series % 600 AS k,
       CASE WHEN generate_series % 600 IN (11, 29) THEN 'Y' ELSE 'N' END AS flag
FROM TABLE(sequence(1, 600)) AS generate_series(generate_series);

ANALYZE ${case_db}.rf_profile_probe;
ANALYZE ${case_db}.rf_profile_build;

SET SESSION novarocks_global_runtime_filter_build_max_size = 10737418240;
SET SESSION novarocks_global_runtime_filter_probe_min_selectivity = 0.0;
SET SESSION join_distribution_type = 'BROADCAST';

SELECT COUNT(*) AS row_count, COALESCE(SUM(p.id), 0) AS id_sum
FROM ${case_db}.rf_profile_probe p
JOIN ${case_db}.rf_profile_build b ON p.k = b.k
WHERE b.flag = 'Y';
