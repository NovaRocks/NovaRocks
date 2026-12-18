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

-- Null-valued MAP lookups retain valid NullArray storage for both hits and misses.
-- @order_sensitive=true

-- query 1
SELECT MAP(ARRAY[1], ARRAY[NULL])[1] AS found_value, element_at(MAP(ARRAY[1], ARRAY[NULL]), 2) AS missing_value,
       element_at(MAP(ARRAY[1], ARRAY[NULL]), 1) AS explicit_call;

-- query 2
WITH input_values AS (
    SELECT 1 AS id, MAP(ARRAY[1], ARRAY[NULL]) AS m
    UNION ALL SELECT 2, MAP(ARRAY[2], ARRAY[NULL])
    UNION ALL SELECT 3, NULL
)
SELECT id, element_at(m, 1) AS found_value, element_at(m, 99) AS missing_value
FROM input_values ORDER BY id;

-- query 3
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT MAP(ARRAY[1], ARRAY[CAST(NULL AS INTEGER)])[2];

-- query 4
SELECT to_ieee754_64(cosine_distance(MAP(ARRAY['a','b'], ARRAY[3,4]),
                                     MAP(ARRAY['b','a'], ARRAY[3,4]))) = X'3FA47AE147AE1480' AS reordered,
       cosine_distance(MAP(ARRAY['x','Y'], ARRAY[3,4]), MAP(ARRAY['x','y'], ARRAY[3,4])) AS partial_match,
       cosine_distance(MAP(ARRAY['x'], ARRAY[NULL]), MAP(ARRAY['y'], ARRAY[2])) AS unmatched_null,
       cosine_distance(CAST(NULL AS MAP(VARCHAR,DOUBLE)), MAP()) AS null_map,
       is_nan(cosine_distance(MAP(), MAP())) AS empty_maps,
       is_nan(cosine_distance(MAP(), MAP(ARRAY['x'], ARRAY[1]))) AS empty_left;

-- query 5
SELECT cosine_distance(MAP(ARRAY['a'], ARRAY[infinity()]), MAP(ARRAY['b'], ARRAY[1])) AS missing_key,
       is_nan(cosine_distance(MAP(ARRAY['a'], ARRAY[infinity()]), MAP(ARRAY['a'], ARRAY[0]))) AS matched_zero,
       is_nan(TRY(cosine_distance(MAP(ARRAY['a'], ARRAY[-0e0]), MAP(ARRAY['a'], ARRAY[1])))) AS zero_norm,
       cosine_distance(MAP(ARRAY['a','b','c','d'], ARRAY[1e16,-1e16,1e0,1e0]),
                       MAP(ARRAY['a','c','d','b','e'], ARRAY[1,1,1,1,0])) < 1e0 AS left_order;

-- query 6
-- @skip_result_check=true
CREATE TABLE ${case_db}.left_vectors (id INTEGER, x DOUBLE) WITH (format_version = 3);

-- query 7
-- @skip_result_check=true
CREATE TABLE ${case_db}.right_vectors (id INTEGER, y DOUBLE) WITH (format_version = 3);

-- query 8
-- @skip_result_check=true
INSERT INTO ${case_db}.left_vectors VALUES
    (1, power(2e0, 300e0)), (2, power(2e0, -300e0)), (3, power(2e0, -600e0)),
    (4, 0e0), (5, NULL), (6, 3e0);

-- query 9
-- @skip_result_check=true
INSERT INTO ${case_db}.right_vectors VALUES
    (1, power(2e0, 300e0)), (2, power(2e0, -300e0)), (3, 1e0),
    (4, 1e0), (5, 2e0), (6, -4e0);

-- query 10
-- @skip_result_check=true
SET SESSION novarocks_cbo_broadcast_node_mem_budget_bytes = 0;

-- query 11
-- @explain_contains=HASH JOIN (PARTITIONED, INNER
-- @explain_contains=PARTITION: HASH_PARTITIONED
-- @statement_stage_exists=nodes>=2,processedRows>0
-- @order_sensitive=true
SELECT id, dot = x * y OR (x IS NULL AND dot = 0e0) AS dot_ok,
       dense = 1e0 AS dense_one, is_infinite(dense) AND dense < 0e0 AS dense_neg_inf,
       sparse = 0e0 AS sparse_zero, is_infinite(sparse) AND sparse < 0e0 AS sparse_neg_inf,
       is_nan(sparse) AS sparse_nan, dense = 2e0 AND sparse = 2e0 AS opposite
FROM (SELECT l.id, x, y, dot_product(ARRAY[x], ARRAY[y]) AS dot,
             TRY(cosine_distance(ARRAY[x], ARRAY[y])) AS dense,
             cosine_distance(MAP(ARRAY['k'], ARRAY[x]), MAP(ARRAY['k'], ARRAY[y])) AS sparse
      FROM ${case_db}.left_vectors l JOIN ${case_db}.right_vectors r ON l.id = r.id) v
ORDER BY id;

-- query 12
-- @skip_result_check=true
RESET SESSION novarocks_cbo_broadcast_node_mem_budget_bytes;

-- query 13
-- @skip_result_check=true
DROP TABLE ${case_db}.left_vectors;

-- query 14
-- @skip_result_check=true
DROP TABLE ${case_db}.right_vectors;
