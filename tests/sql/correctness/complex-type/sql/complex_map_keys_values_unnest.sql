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
-- Test Objective:
-- 1. Validate MAP_KEYS/MAP_VALUES feeding UNNEST.
-- 2. Prevent regressions in zipped expansion of key/value arrays.
-- Test Flow:
-- 1. Build key/value arrays from MAP.
-- 2. Expand rows via CROSS JOIN LATERAL UNNEST.
-- 3. Assert ordered key/value rows.

-- query 1
SELECT k, v
FROM (
    SELECT
        MAP_KEYS(MAP(ARRAY['a', 'b'], ARRAY[1, 2])) AS ks,
        MAP_VALUES(MAP(ARRAY['a', 'b'], ARRAY[1, 2])) AS vs
) t
CROSS JOIN  UNNEST(t.ks, t.vs) AS u(k, v)
ORDER BY k;

-- query 2
-- @skip_result_check=true
CREATE TABLE ${case_db}.map_inputs (id INTEGER, v VARCHAR);
INSERT INTO ${case_db}.map_inputs VALUES (1, 'b');

-- query 3
-- @non_trino=NovaRocks returns map_keys and map_values in key order.
SELECT id, map_keys(m) AS ks, map_values(m) AS vs, map_entries(m) AS pairs
FROM (
    SELECT id, map(ARRAY[id + 1, id], ARRAY[v, NULL]) AS m
    FROM ${case_db}.map_inputs
) t
ORDER BY id;

-- query 4
SELECT id, k, v, count(*) AS copies
FROM ${case_db}.map_inputs AS t(id, label)
CROSS JOIN UNNEST(MAP(ARRAY[id + 1, id], ARRAY[label, NULL])) AS u(k,v)
GROUP BY id,k,v ORDER BY id,k;

-- query 5
SELECT k, v, label, pos
FROM UNNEST(MAP(ARRAY[7], ARRAY[CAST(NULL AS VARCHAR)]), ARRAY['first','extra'])
WITH ORDINALITY AS u(k,v,label,pos) ORDER BY pos;

-- query 6
SELECT k FROM UNNEST(MAP(ARRAY[7], ARRAY[10]), ARRAY[1,2])
WITH ORDINALITY AS u(k,v,n,pos) ORDER BY pos;

-- query 7
SELECT v FROM UNNEST(MAP(ARRAY[7], ARRAY[10]), ARRAY[1,2])
WITH ORDINALITY AS u(k,v,n,pos) ORDER BY pos;

-- query 8
SELECT pos FROM UNNEST(MAP(ARRAY[7], ARRAY[10]), ARRAY[1,2])
WITH ORDINALITY AS u(k,v,n,pos) ORDER BY pos;

-- query 9
SELECT count(*) AS rows_out FROM UNNEST(MAP(ARRAY[7], ARRAY[10]), ARRAY[1,2]);

-- query 10
SELECT k1,v1,k2,v2,pos
FROM UNNEST(MAP(ARRAY[7],ARRAY['a']), MAP(ARRAY[4,2],ARRAY[40,20]))
WITH ORDINALITY AS u(k1,v1,k2,v2,pos) ORDER BY pos;

-- query 11
SELECT id,k,v,pos FROM (VALUES
    (1,MAP(ARRAY[9],ARRAY[90])),
    (2,CAST(MAP() AS MAP(INTEGER,INTEGER))),
    (3,CAST(NULL AS MAP(INTEGER,INTEGER)))
) t(id,m)
LEFT JOIN UNNEST(m) WITH ORDINALITY AS u(k,v,pos) ON TRUE ORDER BY id;

-- query 12
SELECT k, v FROM UNNEST(MAP(ARRAY[1], ARRAY[ARRAY[2,3]])) AS u(k,v);

-- query 13
SELECT count(*) AS rows_out FROM UNNEST(CAST(NULL AS MAP(INTEGER,INTEGER)),MAP());

-- query 14
-- @skip_result_check=true
DROP TABLE ${case_db}.map_inputs;
