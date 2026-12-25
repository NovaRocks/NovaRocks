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
-- @explain_not_contains=PARTITIONED, INNER
SELECT COUNT(p.pad1) AS cnt
FROM probe_5m_wide p JOIN build_500k b ON p.k = b.k;

-- The measured zero null count retains all 500,000 five-byte keys
-- for both the cost estimate and the broadcast limit.
-- @result_contains=HASH JOIN (BROADCAST, INNER
-- @result_contains=BROADCAST EXCHANGE
-- @result_contains=PARTITION: BROADCAST
-- @result_not_contains=HASH JOIN (PARTITIONED
-- @skip_result_check=true
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT COUNT(p.pad1) AS cnt
FROM probe_5m_wide p JOIN build_500k b ON p.k = b.k;
