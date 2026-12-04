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

-- @tags=complex,exchange,dictionary
-- Test Objective:
-- Preserve repeated non-inline strings and SQL NULL in both join placements.
-- The partitioned query requests a real Iceberg dictionary at scan output.
-- The sender/decoder regression checks wire tags, dictionary IDs and replay.

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.dictionary_seed (id INT NOT NULL, label VARCHAR) WITH (format_version = 3);
INSERT INTO ${case_db}.dictionary_seed VALUES
    ROW(7,'Brighton Marina'),ROW(19,'Brighton Marina'),ROW(27,'Björk Harbour'),ROW(35,NULL);

SET SESSION novarocks_cbo_broadcast_node_mem_budget_bytes = 0;

-- query 2
-- @iceberg_dictionary_output=true
-- @be_log_contains=NOVAROCKS_CONNECTOR_SCAN_FIRST_CHUNK utf8_offsets=0 utf8_view=0 utf8_dictionary=1
-- @order_sensitive=true
-- @explain_contains=HASH JOIN (PARTITIONED, INNER
SELECT l.id, r.label
FROM ${case_db}.dictionary_seed l JOIN  ${case_db}.dictionary_seed r ON l.id = r.id
ORDER BY l.id;

-- query 3
-- @skip_result_check=true
SET SESSION novarocks_cbo_broadcast_node_mem_budget_bytes = 1073741824;

-- query 4
-- @order_sensitive=true
-- @explain_contains=HASH JOIN (BROADCAST, INNER
SELECT l.id, r.label
FROM ${case_db}.dictionary_seed l JOIN  ${case_db}.dictionary_seed r ON l.id = r.id
ORDER BY l.id;
