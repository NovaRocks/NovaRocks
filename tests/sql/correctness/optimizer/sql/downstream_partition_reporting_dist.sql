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

-- The grouped input has only HASH(k). Only the even keys match (k, n) on the right.
-- The left n is displayed as count(*). Use rn to retain the window after projection pruning.

-- query 1
-- @explain_contains=PARTITION: HASH_PARTITIONED (k, count(*))
-- @explain_contains=PARTITION: HASH_PARTITIONED (k, n)
-- @explain_contains=WINDOW [row_number()]
WITH g AS (
    SELECT s % 5000 AS k, count(*) AS n
    FROM TABLE(sequence(1, 100000)) AS x(s)
    GROUP BY s % 5000
), c AS (
    SELECT s % 5000 AS k, 20 + s % 2 AS n
    FROM TABLE(sequence(1, 50000)) AS x(s)
), w AS (
    SELECT k, n, row_number() OVER (PARTITION BY k, n ORDER BY k) AS rn FROM g
)
SELECT count(*) AS cnt
FROM (
    SELECT k, n FROM w WHERE rn = 1
    INTERSECT
    SELECT k, n FROM c
) r;

-- query 2
-- @explain_contains=PARTITION: HASH_PARTITIONED (k, count(*))
-- @explain_contains=PARTITION: HASH_PARTITIONED (k, n)
-- @explain_contains=aggregations: array_agg(k)
WITH g AS (
    SELECT s % 5000 AS k, count(*) AS n
    FROM TABLE(sequence(1, 100000)) AS x(s)
    GROUP BY s % 5000
), c AS (
    SELECT s % 5000 AS k, 20 + s % 2 AS n
    FROM TABLE(sequence(1, 50000)) AS x(s)
), w AS (
    SELECT k, n, array_agg(k ORDER BY k) AS ks FROM g GROUP BY k, n
)
SELECT count(*) AS cnt
FROM (
    SELECT k, n FROM w WHERE cardinality(ks) = 1
    INTERSECT
    SELECT k, n FROM c
) r;

-- query 3
-- @explain_contains=PARTITION: HASH_PARTITIONED (k, count(*))
-- @explain_contains=PARTITION: HASH_PARTITIONED (k, n)
-- @explain_contains=WINDOW [row_number()]
WITH g AS (
    SELECT s % 5000 AS k, count(*) AS n
    FROM TABLE(sequence(1, 100000)) AS x(s)
    GROUP BY s % 5000
), c AS (
    SELECT s % 5000 AS k, 20 + s % 2 AS n
    FROM TABLE(sequence(1, 50000)) AS x(s)
), w AS (
    SELECT k, n, row_number() OVER (PARTITION BY k, n ORDER BY k) AS rn FROM g
)
SELECT count(*) AS cnt
FROM (
    SELECT k, n FROM w WHERE rn = 1
    EXCEPT
    SELECT k, n FROM c
) r;

-- query 4
-- @explain_contains=PARTITION: HASH_PARTITIONED (k, count(*))
-- @explain_contains=PARTITION: HASH_PARTITIONED (k, n)
-- @explain_contains=aggregations: array_agg(k)
WITH g AS (
    SELECT s % 5000 AS k, count(*) AS n
    FROM TABLE(sequence(1, 100000)) AS x(s)
    GROUP BY s % 5000
), c AS (
    SELECT s % 5000 AS k, 20 + s % 2 AS n
    FROM TABLE(sequence(1, 50000)) AS x(s)
), w AS (
    SELECT k, n, array_agg(k ORDER BY k) AS ks FROM g GROUP BY k, n
)
SELECT count(*) AS cnt
FROM (
    SELECT k, n FROM w WHERE cardinality(ks) = 1
    EXCEPT
    SELECT k, n FROM c
) r;

-- Make the joins require the same two positions as the set comparisons.
-- query 5
SET SESSION novarocks_disable_optimizer_rules = 'MultiJoinReorder,JoinAssociativity,JoinCommutativity';
-- query 6
SET SESSION novarocks_cbo_broadcast_node_mem_budget_bytes = 0;

-- query 7
-- @explain_contains=HASH JOIN (PARTITIONED, INNER, eq: [k = k, count(*) = n])
-- @explain_contains=PARTITION: HASH_PARTITIONED (k, count(*))
-- @explain_contains=PARTITION: HASH_PARTITIONED (k, n)
-- @explain_contains=WINDOW [row_number()]
WITH g AS (
    SELECT s % 5000 AS k, count(*) AS n
    FROM TABLE(sequence(1, 100000)) AS x(s)
    GROUP BY s % 5000
), c AS (
    SELECT s % 5000 AS k, 20 + s % 2 AS n
    FROM TABLE(sequence(1, 50000)) AS x(s)
), w AS (
    SELECT k, n, row_number() OVER (PARTITION BY k, n ORDER BY k) AS rn FROM g
)
SELECT count(*) AS cnt
FROM w JOIN c ON w.k = c.k AND w.n = c.n WHERE rn = 1;

-- query 8
-- @explain_contains=HASH JOIN (PARTITIONED, INNER, eq: [k = k, count(*) = n])
-- @explain_contains=PARTITION: HASH_PARTITIONED (k, count(*))
-- @explain_contains=PARTITION: HASH_PARTITIONED (k, n)
-- @explain_contains=aggregations: array_agg(k)
WITH g AS (
    SELECT s % 5000 AS k, count(*) AS n
    FROM TABLE(sequence(1, 100000)) AS x(s)
    GROUP BY s % 5000
), c AS (
    SELECT s % 5000 AS k, 20 + s % 2 AS n
    FROM TABLE(sequence(1, 50000)) AS x(s)
), w AS (
    SELECT k, n, array_agg(k ORDER BY k) AS ks FROM g GROUP BY k, n
)
SELECT count(*) AS cnt
FROM w JOIN c ON w.k = c.k AND w.n = c.n WHERE cardinality(ks) = 1;
