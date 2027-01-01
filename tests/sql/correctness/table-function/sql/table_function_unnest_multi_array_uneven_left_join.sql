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
-- 1. Validate LEFT JOIN LATERAL UNNEST zip behavior for uneven multi-array lengths.
-- 2. Prevent regressions in NULL-padding semantics for shorter array arguments.
-- Test Flow:
-- 1. Build deterministic outer rows.
-- 2. Derive per-row multi-array arguments with uneven lengths and NULL arrays.
-- 3. LEFT JOIN LATERAL UNNEST and assert ordered padded output.
-- query 1
SELECT b.id, x, y
FROM (
    SELECT CAST(1 AS BIGINT) AS id
    UNION ALL
    SELECT CAST(2 AS BIGINT)
    UNION ALL
    SELECT CAST(3 AS BIGINT)
) b
LEFT JOIN  UNNEST(
    IF(
        b.id = 1,
        [CAST(1 AS BIGINT), 2, 3],
        IF(b.id = 2, [CAST(4 AS BIGINT)], CAST(NULL AS ARRAY<BIGINT>))
    ),
    IF(
        b.id = 1,
        ['a'],
        IF(b.id = 2, ['b', 'c'], ['z'])
    )
) AS u(x, y) ON TRUE
ORDER BY b.id, COALESCE(x, -1), y;

-- query 2
-- @skip_result_check=true
CREATE TABLE ${case_db}.zip_orders (
    part BIGINT, id BIGINT, items ARRAY(INTEGER), qty ARRAY(INTEGER)
) WITH (format_version = 3, partitioning = ARRAY['part']);

-- query 3
-- @skip_result_check=true
INSERT INTO ${case_db}.zip_orders VALUES
    (1, 101, ARRAY[7], ARRAY[3,4,5]), (2, 101, ARRAY[7,8], ARRAY[3]),
    (3, 102, ARRAY[], NULL);

-- query 4
-- @skip_result_check=true
INSERT INTO ${case_db}.zip_orders VALUES
    (4, 103, NULL, ARRAY[]), (5, 104, ARRAY[NULL], NULL),
    (6, 105, NULL, ARRAY[NULL,9]);

-- query 5
-- @explain_contains=EXCHANGE
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT id, item, n, pos
FROM ${case_db}.zip_orders
LEFT JOIN UNNEST(items, qty) WITH ORDINALITY AS u(item, n, pos) ON TRUE
ORDER BY id, pos, item NULLS LAST;

-- query 6
-- @explain_contains=PROJECT [pos]
-- @explain_contains=TABLE_FUNCTION [CROSS UNNEST WITH ORDINALITY]
-- @explain_contains=result(ordinal=0, value=v
-- @explain_contains=result(ordinal=1, value=v
-- @explain_contains=ordinality(v
SELECT pos
FROM ${case_db}.zip_orders
CROSS JOIN UNNEST(items, qty) WITH ORDINALITY AS u(item, n, pos)
ORDER BY pos;

-- query 7
SELECT count(*) AS rows_out
FROM ${case_db}.zip_orders
LEFT JOIN UNNEST(items, qty) WITH ORDINALITY AS u(item, n, pos) ON TRUE;

-- query 8
-- @explain_contains=EXCHANGE
-- @explain_contains=TABLE_FUNCTION [CROSS UNNEST]
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT item FROM UNNEST((SELECT array_agg(id) FROM ${case_db}.zip_orders)) AS u(item)
ORDER BY item;

-- query 9
-- @skip_result_check=true
DROP TABLE ${case_db}.zip_orders;
