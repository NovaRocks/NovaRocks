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
CREATE TABLE probe_5m_wide (k INT, pad1 VARCHAR(100), pad2 VARCHAR(100));
CREATE TABLE build_500k (k INT);
INSERT INTO probe_5m_wide
    SELECT generate_series, rpad('', 100, 'x'), rpad('', 100, 'y')
    FROM TABLE(sequence(1, 5000000)) AS generate_series(generate_series);
INSERT INTO build_500k
    SELECT generate_series FROM TABLE(sequence(1, 500000)) AS generate_series(generate_series);
ANALYZE build_500k;
-- ANALYZE publishes before the following query is admitted.
SET SESSION join_max_broadcast_table_size = '100MB';
-- @explain_contains=HASH JOIN (BROADCAST
-- @explain_contains=bcast_verdict=feasible
-- @explain_not_contains=PARTITIONED, INNER
SELECT COUNT(p.pad1) AS cnt
FROM probe_5m_wide p JOIN build_500k b ON p.k = b.k;

-- IS NOT NULL estimates 450,000 rows for cost. With no measured
-- reduction the limit still applies to all 500,000 five-byte keys.
-- @query_stats_contract={"tables":[{"table_suffix":".${case_db}.probe_5m_wide","rows":5000000,"confidence":"Exact","source":"IcebergManifest"},{"table_suffix":".${case_db}.build_500k","rows":500000,"confidence":"Exact","source":"IcebergManifest"}],"broadcast":{"distribution":"BROADCAST","join_kind":"INNER","verdict":"feasible","policy":"AUTOMATIC","build_side":"right","build_bytes":2250000,"grounded_bytes":2500000,"limit_bytes":104857600,"costing_workers":3}}
-- @result_contains=HASH JOIN (BROADCAST, INNER
-- @result_contains=BROADCAST EXCHANGE
-- @result_contains=PARTITION: BROADCAST
-- @result_not_contains=HASH JOIN (PARTITIONED
-- @skip_result_check=true
EXPLAIN WITH SESSION novarocks_explain_detail = 'COSTS'
SELECT COUNT(p.pad1) AS cnt
FROM probe_5m_wide p JOIN build_500k b ON p.k = b.k;
