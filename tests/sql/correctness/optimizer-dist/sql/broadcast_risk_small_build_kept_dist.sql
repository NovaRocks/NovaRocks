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

-- @tags=optimizer,bc1,distribution,dist-only
CREATE SCHEMA IF NOT EXISTS ${case_db};
USE ${case_db};
CREATE TABLE probe_1m (k INT, v BIGINT);
CREATE TABLE build_1000 (k INT);
INSERT INTO probe_1m
    SELECT generate_series, generate_series FROM TABLE(sequence(1, 1000000)) AS generate_series(generate_series);
INSERT INTO build_1000
    SELECT generate_series FROM TABLE(sequence(1, 1000)) AS generate_series(generate_series);
ANALYZE probe_1m;
ANALYZE build_1000;
SET SESSION novarocks_cbo_broadcast_node_mem_budget_bytes = 268435456;
-- @explain_contains=HASH JOIN (BROADCAST
-- @explain_contains=bcast_verdict=feasible
SELECT COUNT() AS cnt FROM probe_1m p JOIN build_1000 b ON p.k = b.k;

-- The build has ten i64 keys: 80 payload bytes; every backend receives it.
-- @skip_result_check=true
-- @result_contains=HASH JOIN (BROADCAST, INNER
-- @result_contains=BROADCAST EXCHANGE
-- @result_contains=PARTITION: BROADCAST
-- @result_contains=bcast_verdict=feasible
-- @result_contains=RUNTIME FILTER GRAPH
-- @result_contains=activation = BlockingSnapshot
-- @result_not_contains=HASH JOIN (PARTITIONED
-- @query_stats_contract={"tables":[],"broadcast":{"distribution":"BROADCAST","join_kind":"INNER","verdict":"feasible","forced":false,"backends":3,"risk_multiplier":2,"per_node_budget_bytes":268435456,"cluster_network_budget_bytes":268435456},"payload":{"kind":"exact","bytes":80},"hash_table":{"kind":"exact","build_rows":10,"load_factor":0.75,"per_row_overhead_bytes":16}}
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
