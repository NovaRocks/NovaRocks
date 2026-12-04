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

-- @tags=complex,exchange,depth64
-- Test Objective:
-- Keep a non-NULL logical-depth-64 value across derived input branches and
-- explicit shuffle/broadcast joins under the real distributed topology.
-- Storage holds only the shallow id seed; no deep Provider schema is used.
-- Construct 31 MAP layers before UNNEST and 32 after it so each expression
-- stays within the control depth limit. Each id is wrapped 63 times with key "k".

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.deep_seed (id INT NOT NULL) WITH (format_version = 3);
INSERT INTO ${case_db}.deep_seed VALUES ROW(7), ROW(19);

SET SESSION novarocks_cbo_broadcast_node_mem_budget_bytes = 0;

-- query 2
-- @order_sensitive=true
-- @explain_contains=HASH JOIN (PARTITIONED, INNER
SELECT l.id, r.value AS deep_value
FROM ${case_db}.deep_seed l
JOIN (
    SELECT s.id,
           MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
           MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
           MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
           MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
           MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
           MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
           MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
           MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
           u.lower_value
           ])])])])
           ])])])])
           ])])])])
           ])])])])
           ])])])])
           ])])])])
           ])])])])
           ])])])]) AS value
    FROM ${case_db}.deep_seed s
    CROSS JOIN UNNEST(ARRAY[
        MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
        MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
        MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
        MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
        MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
        MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
        MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
        MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
        s.id
        ])])])])
        ])])])])
        ])])])])
        ])])])])
        ])])])])
        ])])])])
        ])])])])
        ])])])
    ]) AS u(lower_value)
) r ON l.id = r.id
ORDER BY l.id;

-- query 3
-- @skip_result_check=true
SET SESSION novarocks_cbo_broadcast_node_mem_budget_bytes = 1073741824;

-- query 4
-- @order_sensitive=true
-- @explain_contains=HASH JOIN (BROADCAST, INNER
SELECT l.id, r.value AS deep_value
FROM ${case_db}.deep_seed l
JOIN (
    SELECT s.id,
           MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
           MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
           MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
           MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
           MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
           MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
           MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
           MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
           u.lower_value
           ])])])])
           ])])])])
           ])])])])
           ])])])])
           ])])])])
           ])])])])
           ])])])])
           ])])])]) AS value
    FROM ${case_db}.deep_seed s
    CROSS JOIN UNNEST(ARRAY[
        MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
        MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
        MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
        MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
        MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
        MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
        MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
        MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[MAP(ARRAY[CAST('k' AS VARCHAR)], ARRAY[
        s.id
        ])])])])
        ])])])])
        ])])])])
        ])])])])
        ])])])])
        ])])])])
        ])])])])
        ])])])
    ]) AS u(lower_value)
) r ON l.id = r.id
ORDER BY l.id;
