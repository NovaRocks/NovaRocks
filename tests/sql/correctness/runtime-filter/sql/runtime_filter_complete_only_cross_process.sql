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
-- 1. Validate complete-only RF correctness under cross-process 1FE+3BE execution.
-- 2. Result is identical with RF enabled and disabled.

CREATE TABLE ${case_db}.rf_co_dist_probe (
    id INT NOT NULL,
    k INT
) WITH (format_version = 3);

CREATE TABLE ${case_db}.rf_co_dist_build (
    k INT,
    flag VARCHAR(8)
) WITH (format_version = 3);

INSERT INTO ${case_db}.rf_co_dist_probe VALUES
    ROW(1, 10),
    ROW(2, 20),
    ROW(3, 30),
    ROW(4, 40),
    ROW(5, 50);

INSERT INTO ${case_db}.rf_co_dist_build VALUES
    ROW(20, 'Y'),
    ROW(30, 'Y'),
    ROW(50, 'Y'),
    ROW(60, 'Y');

ANALYZE ${case_db}.rf_co_dist_probe;
ANALYZE ${case_db}.rf_co_dist_build;

SET SESSION novarocks_disable_optimizer_rules = 'RuntimeFilterPushDown';
SELECT COUNT(*) AS row_count, COALESCE(SUM(p.id), 0) AS id_sum
FROM ${case_db}.rf_co_dist_probe p
JOIN ${case_db}.rf_co_dist_build b ON p.k = b.k
WHERE b.flag = 'Y';

SET SESSION novarocks_disable_optimizer_rules = '';
-- @explain_contains=HASH JOIN (
-- @explain_contains=producer binding
-- @explain_contains=consumer binding
SELECT COUNT(*) AS row_count, COALESCE(SUM(p.id), 0) AS id_sum
FROM ${case_db}.rf_co_dist_probe p
JOIN ${case_db}.rf_co_dist_build b ON p.k = b.k
WHERE b.flag = 'Y';

-- An empty build, a NULL-only build and a mixed build must distinguish
-- ordinary equality from null-safe equality, including duplicate probe keys.
CREATE TABLE ${case_db}.rf_null_probe (id INTEGER, k INTEGER);
CREATE TABLE ${case_db}.rf_null_build (k INTEGER);
INSERT INTO ${case_db}.rf_null_probe VALUES (1, NULL), (2, NULL), (3, 1), (4, 230);

SET SESSION enable_dynamic_filtering = true;
SELECT CAST(p.id AS BIGINT) AS probe_id
FROM ${case_db}.rf_null_probe p
JOIN ${case_db}.rf_null_build b ON p.k = b.k
ORDER BY p.id;
SELECT CAST(p.id AS BIGINT) AS probe_id
FROM ${case_db}.rf_null_probe p
JOIN ${case_db}.rf_null_build b ON p.k IS NOT DISTINCT FROM b.k
ORDER BY p.id;

SET SESSION enable_dynamic_filtering = false;
SELECT CAST(p.id AS BIGINT) AS probe_id
FROM ${case_db}.rf_null_probe p
JOIN ${case_db}.rf_null_build b ON p.k = b.k
ORDER BY p.id;
SELECT CAST(p.id AS BIGINT) AS probe_id
FROM ${case_db}.rf_null_probe p
JOIN ${case_db}.rf_null_build b ON p.k IS NOT DISTINCT FROM b.k
ORDER BY p.id;

INSERT INTO ${case_db}.rf_null_build VALUES (CAST(NULL AS INTEGER));

SET SESSION enable_dynamic_filtering = true;
SELECT CAST(p.id AS BIGINT) AS probe_id
FROM ${case_db}.rf_null_probe p
JOIN ${case_db}.rf_null_build b ON p.k = b.k
ORDER BY p.id;
SELECT CAST(p.id AS BIGINT) AS probe_id
FROM ${case_db}.rf_null_probe p
JOIN ${case_db}.rf_null_build b ON p.k IS NOT DISTINCT FROM b.k
ORDER BY p.id;

SET SESSION enable_dynamic_filtering = false;
SELECT CAST(p.id AS BIGINT) AS probe_id
FROM ${case_db}.rf_null_probe p
JOIN ${case_db}.rf_null_build b ON p.k = b.k
ORDER BY p.id;
SELECT CAST(p.id AS BIGINT) AS probe_id
FROM ${case_db}.rf_null_probe p
JOIN ${case_db}.rf_null_build b ON p.k IS NOT DISTINCT FROM b.k
ORDER BY p.id;

INSERT INTO ${case_db}.rf_null_build VALUES (CAST(1 AS INTEGER));

SET SESSION enable_dynamic_filtering = true;
SELECT CAST(p.id AS BIGINT) AS probe_id
FROM ${case_db}.rf_null_probe p
JOIN ${case_db}.rf_null_build b ON p.k = b.k
ORDER BY p.id;
SELECT CAST(p.id AS BIGINT) AS probe_id
FROM ${case_db}.rf_null_probe p
JOIN ${case_db}.rf_null_build b ON p.k IS NOT DISTINCT FROM b.k
ORDER BY p.id;

SET SESSION enable_dynamic_filtering = false;
SELECT CAST(p.id AS BIGINT) AS probe_id
FROM ${case_db}.rf_null_probe p
JOIN ${case_db}.rf_null_build b ON p.k = b.k
ORDER BY p.id;
SELECT CAST(p.id AS BIGINT) AS probe_id
FROM ${case_db}.rf_null_probe p
JOIN ${case_db}.rf_null_build b ON p.k IS NOT DISTINCT FROM b.k
ORDER BY p.id;
