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

SET SESSION novarocks_disable_optimizer_rules = 'AggregatePushdown';
CREATE TABLE ${case_db}.a (k BIGINT);
CREATE TABLE ${case_db}.b (k BIGINT, v BIGINT);
INSERT INTO ${case_db}.a SELECT i FROM TABLE(sequence(1, 10000)) AS t(i);
INSERT INTO ${case_db}.b SELECT i, i % 4 FROM TABLE(sequence(1, 1000)) AS t(i);
ANALYZE ${case_db}.a;
ANALYZE ${case_db}.b;

-- The join key and count argument contribute nine bytes each.
SET SESSION join_max_broadcast_table_size = '18000B';
-- @explain_contains=HASH JOIN (BROADCAST, INNER
-- @explain_contains=bcast_verdict=feasible
SELECT count(b.v) AS cnt
FROM ${case_db}.a a JOIN ${case_db}.b b ON a.k = b.k;

SET SESSION join_max_broadcast_table_size = '17999B';
-- @explain_contains=HASH JOIN (PARTITIONED, INNER
SELECT count(b.v) AS cnt
FROM ${case_db}.a a JOIN ${case_db}.b b ON a.k = b.k;

SET SESSION join_max_broadcast_table_size = '0B';
-- @explain_contains=HASH JOIN (PARTITIONED, INNER
SELECT count(b.v) AS cnt
FROM ${case_db}.a a JOIN ${case_db}.b b ON a.k = b.k;

-- NDV four leaves 250 rows and 4,500 bytes.
SET SESSION join_max_broadcast_table_size = '4500B';
-- @explain_contains=HASH JOIN (BROADCAST, INNER
-- @explain_contains=bcast_verdict=feasible
SELECT count(b.v) AS cnt
FROM ${case_db}.a a JOIN ${case_db}.b b ON a.k = b.k
WHERE b.v = 1;

SET SESSION join_max_broadcast_table_size = '4499B';
-- @explain_contains=HASH JOIN (PARTITIONED, INNER
SELECT count(b.v) AS cnt
FROM ${case_db}.a a JOIN ${case_db}.b b ON a.k = b.k
WHERE b.v = 1;

-- Arithmetic on the column prevents use of its NDV.
SET SESSION join_max_broadcast_table_size = '4500B';
-- @explain_contains=HASH JOIN (PARTITIONED, INNER
SELECT count(b.v) AS cnt
FROM ${case_db}.a a JOIN ${case_db}.b b ON a.k = b.k
WHERE b.v + 0 = 1;

-- A conjunct with no evidence leaves the supported equality usable.
-- @explain_contains=HASH JOIN (BROADCAST, INNER
-- @explain_contains=bcast_verdict=feasible
SELECT count(b.v) AS cnt
FROM ${case_db}.a a JOIN ${case_db}.b b ON a.k = b.k
WHERE b.v = 1 AND b.k + 0 > 0;

-- Source rows are known. The inner join lacks key NDVs and produces 50 matches per nx row.
CREATE TABLE ${case_db}.nx (id BIGINT, g BIGINT) WITH (statistics_collect_on_write = false);
CREATE TABLE ${case_db}.nz (g BIGINT) WITH (statistics_collect_on_write = false);
CREATE TABLE ${case_db}.big (id BIGINT) WITH (statistics_collect_on_write = false);
INSERT INTO ${case_db}.nx SELECT i, i % 2 FROM TABLE(sequence(1, 2000)) AS t(i);
INSERT INTO ${case_db}.nz SELECT i % 2 FROM TABLE(sequence(1, 100)) AS t(i);
INSERT INTO ${case_db}.big SELECT i FROM TABLE(sequence(1, 240000)) AS t(i);

-- Keep the nesting fixed and let each join choose its build side.
SET SESSION join_reordering_strategy = 'NONE';
SET SESSION novarocks_disable_optimizer_rules = 'AggregatePushdown';
SET SESSION join_max_broadcast_table_size = '2MB';

-- @explain_contains=HASH JOIN (PARTITIONED, INNER, eq: [big.id = nx.id])
-- @explain_contains=HASH JOIN (BROADCAST, INNER, eq: [nx.g = nz.g]) bcast_verdict=feasible
SELECT count(*) AS cnt
FROM ${case_db}.big big
JOIN (${case_db}.nx nx JOIN ${case_db}.nz nz ON nx.g = nz.g) ON big.id = nx.id;

SET SESSION join_distribution_type = 'BROADCAST';

-- Both join keys have zero nulls. The estimated 2,000 rows occupy 27 bytes each, below 2 MB. The grounded size is unknown.
-- @skip_result_check=true
-- @result_contains=HASH JOIN (BROADCAST, INNER, eq: [big.id = nx.id]) bcast_verdict=forced
-- @result_contains=build_bytes=54000, grounded_bytes=none, limit_bytes=2097152
-- @result_contains=HASH JOIN (BROADCAST, INNER, eq: [nx.g = nz.g]) bcast_verdict=forced
EXPLAIN WITH SESSION novarocks_explain_detail = 'COSTS'
SELECT count(*) AS cnt
FROM ${case_db}.big big
JOIN (${case_db}.nx nx JOIN ${case_db}.nz nz ON nx.g = nz.g) ON big.id = nx.id;

-- @explain_contains=HASH JOIN (BROADCAST, INNER, eq: [big.id = nx.id]) bcast_verdict=forced
-- @explain_contains=HASH JOIN (BROADCAST, INNER, eq: [nx.g = nz.g]) bcast_verdict=forced
SELECT count(*) AS cnt
FROM ${case_db}.big big
JOIN (${case_db}.nx nx JOIN ${case_db}.nz nz ON nx.g = nz.g) ON big.id = nx.id;

-- Five equally frequent labels leave 200 keys. Project the widened key so
-- only one BIGINT crosses the exchange (200 * 9 bytes). The probe needs
-- 10,000 * 9 bytes and cannot qualify at either limit.
SET SESSION join_distribution_type = 'AUTOMATIC';
CREATE TABLE ${case_db}.labels (k INTEGER, c_region VARCHAR);
INSERT INTO ${case_db}.labels
SELECT CAST(i AS INTEGER), CASE i % 5 WHEN 0 THEN 'ASIA' WHEN 1 THEN 'EUROPE' WHEN 2 THEN 'AMERICA'
                   WHEN 3 THEN 'AFRICA' ELSE 'OCEANIA' END
FROM TABLE(sequence(1, 1000)) AS t(i);
ANALYZE ${case_db}.labels;
-- @skip_result_check=true
-- @result_rows_where=column_name=c_region
-- @result_rows_count=1
-- @result_rows_expect=distinct_values_count=5.0
-- @result_rows_expect=nulls_fraction=0.0
SHOW STATS FOR ${case_db}.labels;

SET SESSION join_max_broadcast_table_size = '1800B';
-- @skip_result_check=true
-- @result_contains=HASH JOIN (BROADCAST, INNER
-- @result_contains=build_bytes=1800, grounded_bytes=1800, limit_bytes=1800
EXPLAIN WITH SESSION novarocks_explain_detail = 'COSTS'
SELECT count(*) AS cnt
FROM ${case_db}.a a JOIN (
    SELECT CAST(k AS BIGINT) AS k FROM ${case_db}.labels WHERE c_region = 'ASIA'
) b ON a.k = b.k;
SELECT count(*) AS cnt
FROM ${case_db}.a a JOIN (
    SELECT CAST(k AS BIGINT) AS k FROM ${case_db}.labels WHERE c_region = 'ASIA'
) b ON a.k = b.k;

SET SESSION join_max_broadcast_table_size = '1799B';
-- @explain_contains=HASH JOIN (PARTITIONED, INNER
SELECT count(*) AS cnt
FROM ${case_db}.a a JOIN (
    SELECT CAST(k AS BIGINT) AS k FROM ${case_db}.labels WHERE c_region = 'ASIA'
) b ON a.k = b.k;
-- @skip_result_check=true
RESET SESSION join_distribution_type;
-- @skip_result_check=true
RESET SESSION join_max_broadcast_table_size;
-- @skip_result_check=true
RESET SESSION novarocks_disable_optimizer_rules;
DROP TABLE ${case_db}.labels;
