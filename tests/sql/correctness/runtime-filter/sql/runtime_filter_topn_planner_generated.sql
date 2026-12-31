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
-- Default pre-aggregation TopN pruning preserves every accepted SUM contribution.
-- A separate controlled plan retains the complete-group ordered-filter lifecycle.

CREATE TABLE ${case_db}.rf_topn_source (
    k INT,
    v INT
) WITH (format_version = 3);

-- Repeat a group to exercise partial aggregation with the full state width.
-- Every driver bounds the TopN from its own complete groups, so the later keys
-- give each driver more groups than the limit.
INSERT INTO ${case_db}.rf_topn_source VALUES
    ROW(5, 10), ROW(5, 20), ROW(20, 1), ROW(20, 2),
    ROW(40, 3), ROW(60, 4), ROW(80, 5), ROW(100, 6)
UNION ALL
SELECT 5, 0 FROM TABLE(sequence(1, 10000)) AS copies(i)
UNION ALL
SELECT CAST(1000 + i AS INTEGER), 0 FROM TABLE(sequence(1, 2000)) AS later_groups(i);

SET SESSION enable_dynamic_filtering = false;
SELECT k, SUM(v) AS total
FROM ${case_db}.rf_topn_source
GROUP BY k
ORDER BY k ASC NULLS LAST
LIMIT 2;

SET SESSION enable_dynamic_filtering = true;
SET SESSION novarocks_disable_optimizer_rules = '';
-- Default numeric Partial pruning has no admitted direct-partial ordered filter.
-- @explain_contains=LOCAL TOP-N (limit=2, offset=0) [k ASC NULLS LAST]
-- @explain_contains=HASH AGGREGATE (LOCAL, group by: [k])
-- @explain_contains=HASH AGGREGATE (GLOBAL, group by: [k])
-- @explain_not_contains=domain = OrderedBound
-- @explain_not_contains=activation = NonBlockingLive(Batch)
-- @expect_runtime_filter_available=available
SELECT k, SUM(v) AS total
FROM ${case_db}.rf_topn_source
GROUP BY k
ORDER BY k ASC NULLS LAST
LIMIT 2;

-- Keep SplitTopN enabled and disable only the earlier local pruning rewrite.
-- The original ordered-filter producer/consumer and runtime assertions remain.
SET SESSION novarocks_disable_optimizer_rules = 'PushDownTopNToPreAgg';
-- @explain_contains=top-N ordered bound channel 1
-- @explain_not_contains=dynamic filter channel
-- @explain_contains=domain = OrderedBound(key=Int32 ASC NULLS LAST, inclusive=true)
-- @explain_contains=producer binding 1
-- @explain_contains=activation = NonBlockingLive(Batch)
-- @expect_runtime_filter_available=available
-- @expect_runtime_filter_detail=completed-channel
-- @expect_runtime_filter_detail=accepted-producer
-- @expect_runtime_filter_detail=delivered-consumer
-- @expect_runtime_filter_total_at_least=channel_completed_count,1
-- @expect_runtime_filter_total_at_least=producer_accepted_count,1
-- @non_trino=sleep keeps the query running until every driver has closed the filter.
WITH top_groups AS (
    SELECT k, SUM(v) AS total
    FROM ${case_db}.rf_topn_source
    GROUP BY k
    ORDER BY k ASC NULLS LAST
    LIMIT 2
)
SELECT k, total FROM top_groups
UNION ALL
SELECT delay AS k, CAST(0 AS BIGINT) AS total
FROM (VALUES ROW(1)) AS held(delay)
WHERE sleep(delay)
ORDER BY k;

-- @skip_result_check=true
-- @normalize_explain_timing=true
-- @result_contains=Profile: tasks=
-- @result_contains=top-N ordered bound channel
-- @result_not_contains=dynamic filter channel
-- @result_contains=AggregateTopNKey
EXPLAIN ANALYZE
SELECT k, SUM(v) AS total
FROM ${case_db}.rf_topn_source
GROUP BY k
ORDER BY k ASC NULLS LAST
LIMIT 2;

SET SESSION novarocks_disable_optimizer_rules = 'SplitTopN';
-- @explain_not_contains=domain = OrderedBound
SELECT k, SUM(v) AS total
FROM ${case_db}.rf_topn_source
GROUP BY k
ORDER BY k ASC NULLS LAST
LIMIT 2;

SET SESSION novarocks_disable_optimizer_rules = '';

-- Exercise both channel purposes in one plan with independent UNION ALL branches.
SET SESSION novarocks_disable_optimizer_rules = 'PushDownTopNToPreAgg';
SET SESSION novarocks_global_runtime_filter_build_min_size = 0;
SET SESSION novarocks_global_runtime_filter_probe_min_size = 0;
SET SESSION novarocks_global_runtime_filter_probe_min_selectivity = 0.0;
-- @explain_contains=top-N ordered bound channel
-- @explain_contains=dynamic filter channel
-- @explain_contains=expr = (p.k)
-- @explain_contains=expr = (b.k)
WITH top_groups AS (
    SELECT k, SUM(v) AS total
    FROM ${case_db}.rf_topn_source
    GROUP BY k
    ORDER BY k ASC NULLS LAST
    LIMIT 2
)
SELECT k, total FROM top_groups
UNION ALL
SELECT p.k, CAST(p.v AS BIGINT) AS total
FROM ${case_db}.rf_topn_source p
JOIN ${case_db}.rf_topn_source b ON p.k = b.k
WHERE b.v = 6
ORDER BY k;
