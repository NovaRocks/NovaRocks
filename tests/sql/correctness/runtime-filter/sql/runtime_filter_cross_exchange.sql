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

-- OQ-10: runtime filter placement over iceberg base tables. With real stats the
-- small joins are BROADCAST; plan-shape goldens capture RF placement on iceberg.
-- PARTITIONED-join probe-RF-vs-shuffle behavior at scale is covered by the
-- benchmark suites.
CREATE TABLE ${case_db}.ra (k INT, v INT);
CREATE TABLE ${case_db}.customer_demographics (k INT, v INT);
CREATE TABLE ${case_db}.rf_x_probe (k INT, v INT);
CREATE TABLE ${case_db}.rf_x_build (k INT, v INT);
INSERT INTO ${case_db}.ra VALUES ROW(1, 1), ROW(2, 2), ROW(3, 3);
INSERT INTO ${case_db}.customer_demographics VALUES ROW(1, 1), ROW(2, 2), ROW(3, 3);
INSERT INTO ${case_db}.rf_x_probe
    SELECT generate_series, generate_series FROM TABLE(sequence(1, 100000)) AS generate_series(generate_series);
INSERT INTO ${case_db}.rf_x_build VALUES ROW(1, 10), ROW(2, 20), ROW(3, 30);
ANALYZE ${case_db}.ra;
ANALYZE ${case_db}.customer_demographics;
ANALYZE ${case_db}.rf_x_probe;
ANALYZE ${case_db}.rf_x_build;

SET SESSION novarocks_global_runtime_filter_build_max_size = 10737418240;
SET SESSION novarocks_global_runtime_filter_probe_min_selectivity = 0.0;

-- @non_trino=The verbose plan includes NovaRocks fragment placement and driver domains.
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT count(*) AS cnt
FROM (
    SELECT a.v AS av
    FROM ${case_db}.ra a
    JOIN ${case_db}.customer_demographics b ON a.k = b.k
) t1
JOIN (
    SELECT c.v AS cv
    FROM ${case_db}.ra c
    JOIN ${case_db}.customer_demographics d ON c.k = d.k
) t2
ON t1.av = t2.cv;

-- @non_trino=The verbose plan includes NovaRocks fragment placement and driver domains.
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT count(*) AS cnt
FROM ${case_db}.rf_x_probe p
JOIN ${case_db}.rf_x_build b ON p.k = b.k;

-- Exercise the aligned hash exchange with the same keys as the broadcast
-- case above. Only keys 1, 2 and 3 match, contributing 10 + 20 + 30.
SET SESSION enable_dynamic_filtering = true;
SET SESSION join_distribution_type = 'PARTITIONED';

-- @explain_contains=HASH JOIN (PARTITIONED
-- @explain_contains=HASH_PARTITIONED (p.k)
-- @explain_contains=HASH_PARTITIONED (b.k)
-- @explain_contains=producer binding
-- @explain_contains=expr = (b.k)
-- @explain_contains=consumer binding
-- @explain_contains=expr = (p.k)
-- @expect_runtime_filter_available=available
-- @expect_runtime_filter_detail=completed-channel
-- @expect_runtime_filter_detail=accepted-producer
-- @expect_runtime_filter_detail=delivered-consumer
SELECT COUNT(*) AS matches_found, SUM(b.v) AS build_sum
FROM ${case_db}.rf_x_probe p
JOIN ${case_db}.rf_x_build b ON p.k = b.k;

SET SESSION enable_dynamic_filtering = false;

-- @explain_not_contains=dynamic filter channel
SELECT COUNT(*) AS matches_found, SUM(b.v) AS build_sum
FROM ${case_db}.rf_x_probe p
JOIN ${case_db}.rf_x_build b ON p.k = b.k;

-- @skip_result_check=true
RESET SESSION join_distribution_type;

-- The two largest probe keys are 100000 and 99999. Filtering the scan
-- before choosing those rows would incorrectly let matching keys through.
SELECT COUNT(*) AS matches_found
FROM (
    SELECT k FROM ${case_db}.rf_x_probe ORDER BY v DESC, k LIMIT 2
) p
JOIN ${case_db}.rf_x_build b ON p.k = b.k;

-- Key 4 cannot match the build, but its sort key must still be evaluated.
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT COUNT(*) AS matches_found
FROM (
    SELECT k FROM ${case_db}.rf_x_probe ORDER BY 100 / (v - 4), k LIMIT 2
) p
JOIN ${case_db}.rf_x_build b ON p.k = b.k;

SET SESSION enable_dynamic_filtering = true;

SELECT COUNT(*) AS matches_found
FROM (
    SELECT k FROM ${case_db}.rf_x_probe ORDER BY v DESC, k LIMIT 2
) p
JOIN ${case_db}.rf_x_build b ON p.k = b.k;

-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT COUNT(*) AS matches_found
FROM (
    SELECT k FROM ${case_db}.rf_x_probe ORDER BY 100 / (v - 4), k LIMIT 2
) p
JOIN ${case_db}.rf_x_build b ON p.k = b.k;

-- @skip_result_check=true
RESET SESSION enable_dynamic_filtering;
-- @skip_result_check=true
RESET SESSION novarocks_global_runtime_filter_build_max_size;
-- @skip_result_check=true
RESET SESSION novarocks_global_runtime_filter_probe_min_selectivity;
