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
CREATE TABLE probe_1m (k INT, v BIGINT);
CREATE TABLE build_1000 (k INT);
INSERT INTO probe_1m
    SELECT generate_series, generate_series FROM TABLE(sequence(1, 1000000)) AS generate_series(generate_series);
INSERT INTO build_1000
    SELECT generate_series FROM TABLE(sequence(1, 1000)) AS generate_series(generate_series);
ANALYZE probe_1m;
ANALYZE build_1000;
SET SESSION cost_estimation_worker_count = 3;
SET SESSION join_max_broadcast_table_size = '100MB';
-- @explain_contains=HASH JOIN (BROADCAST
SELECT COUNT() AS cnt FROM probe_1m p JOIN build_1000 b ON p.k = b.k;

-- @non_trino=The verbose plan includes NovaRocks fragment placement and driver domains.
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT COUNT() AS cnt FROM probe_1m p JOIN build_1000 b ON p.k = b.k;
