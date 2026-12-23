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

CREATE SCHEMA IF NOT EXISTS ${case_db};
USE ${case_db};
SET SESSION novarocks_disable_optimizer_rules = 'JoinReorder,JoinCommutativity';
-- Assert the selected distribution and the edge contract, without node numbers.
-- @skip_result_check=true
-- @result_contains=HASH JOIN (PARTITIONED, INNER
-- @result_contains=HASH EXCHANGE
-- @result_contains=PARTITION: HASH_PARTITIONED
-- @result_contains=HASH AGGREGATE (LOCAL)
-- @result_contains=HASH AGGREGATE (GLOBAL)
-- @result_not_contains=HASH JOIN (BROADCAST
-- @result_not_contains=BROADCAST EXCHANGE
-- @result_not_contains=memory=inf
-- @result_contains=GENERATE_SERIES(1, 100000000, 1)
-- @result_contains=predicate: 0 < k
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
WITH big_probe AS (
    SELECT generate_series AS k
    FROM TABLE(sequence(1, 1000000)) AS generate_series(generate_series)
),
no_stats AS (
    SELECT k
    FROM (
        SELECT generate_series + 0 AS k
        FROM TABLE(sequence(1, 100000000)) AS generate_series(generate_series)
    ) projected
    WHERE k > 0
)
SELECT COUNT() AS cnt
FROM big_probe p JOIN no_stats b ON p.k = b.k;

SET SESSION join_max_broadcast_table_size = '100MB';
-- Ten BIGINT values cost 90 bytes including null flags.
-- @skip_result_check=true
-- @result_contains=HASH JOIN (BROADCAST, INNER
-- @result_contains=BROADCAST EXCHANGE
-- @result_contains=PARTITION: BROADCAST
-- @result_contains=bcast_verdict=feasible
-- @result_contains=RUNTIME FILTER GRAPH
-- @result_contains=activation = BlockingSnapshot
-- @result_not_contains=HASH JOIN (PARTITIONED
-- @query_stats_contract={"tables":[],"broadcast":{"distribution":"BROADCAST","join_kind":"INNER","verdict":"feasible","policy":"AUTOMATIC","build_side":"right","build_bytes":90,"grounded_bytes":90,"limit_bytes":104857600,"costing_workers":3}}
EXPLAIN WITH SESSION novarocks_explain_detail = 'COSTS'
WITH p AS (
    SELECT generate_series AS k
    FROM TABLE(sequence(1, 1000)) AS generate_series(generate_series)
),
b AS (
    SELECT generate_series AS k
    FROM TABLE(sequence(1, 10)) AS generate_series(generate_series)
)
SELECT COUNT() AS cnt
FROM p JOIN b ON p.k = b.k;
