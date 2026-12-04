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

-- @tags=optimizer,bc1,distribution
-- Golden derivation: the two shuffle imports retain p.k and b.k rather than k.
-- Keep the RF producer on b, consumer on p, partitioned join, both exchanges,
-- the 40500000000 estimate, and the 200000 result; unknown build statistics
-- must not become permission to broadcast.
CREATE SCHEMA IF NOT EXISTS ${case_db};
USE ${case_db};
CREATE TABLE probe_1m_exact (k INT);
CREATE TABLE build_wide_unanalyzed (k INT, pad VARCHAR(500)) WITH (statistics_collect_on_write = false);
INSERT INTO probe_1m_exact
    SELECT generate_series FROM TABLE(sequence(1, 1000000)) AS generate_series(generate_series);
INSERT INTO build_wide_unanalyzed
    SELECT generate_series, rpad('', 500, 'z') FROM TABLE(sequence(1, 200000)) AS generate_series(generate_series);
ANALYZE probe_1m_exact;
-- build_wide_unanalyzed intentionally not analyzed: Fallback + empty colstats
-- is treated as uninformative and rejected by broadcast feasibility.
SET SESSION novarocks_cbo_broadcast_backend_count = 3;
SET SESSION novarocks_cbo_broadcast_node_mem_budget_bytes = 268435456;
-- @explain_contains=HASH JOIN (PARTITIONED
-- @explain_not_contains=BROADCAST, INNER
-- @explain_not_contains=memory=inf
SELECT COUNT() AS cnt FROM probe_1m_exact p JOIN build_wide_unanalyzed b ON p.k = b.k;

EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT COUNT() AS cnt FROM probe_1m_exact p JOIN build_wide_unanalyzed b ON p.k = b.k;
