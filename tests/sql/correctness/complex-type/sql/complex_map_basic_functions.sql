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

-- query 1
-- @order_sensitive=true
-- Test Objective:
-- 1. Validate MAP scalar access/size functions.
-- 2. Prevent regressions in MAP element lookup semantics.
-- Test Flow:
-- 1. Build constant MAP expressions.
-- 2. Apply size and element access functions.
-- 3. Assert scalar outputs.
SELECT
    cardinality(MAP(ARRAY['a', 'b'], ARRAY[1, 2])) AS map_size_v,
    CARDINALITY(MAP(ARRAY['a', 'b'], ARRAY[1, 2])) AS map_cardinality,
    ELEMENT_AT(MAP(ARRAY['a', 'b'], ARRAY[1, 2]), 'b') AS value_b;

-- query 2
SELECT split_to_multimap('a:1,a:2,a:2,', ',', ':') AS grouped,
       cardinality(split_to_multimap('', ',', ':')) AS empty_map,
       element_at(split_to_multimap('aaa', ',', 'aa'), '') AS overlapping,
       element_at(split_to_multimap('k:', ',', ':'), 'k') AS empty_value,
       TRY(split_to_multimap('a:1,b:2,c', ',', ':')) AS malformed;

-- query 3
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT split_to_multimap('aaaa', ',', 'aa');

-- query 4
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT split_to_multimap('', ',', ',');

-- query 5
SELECT element_at(multimap_from_entries(ARRAY[ROW(1,2),ROW(1,CAST(NULL AS INTEGER)),ROW(1,3)]),1) AS grouped,
       map_values(map_from_entries(ARRAY[ROW(ARRAY[1,NULL],7)])) AS nested_null,
       element_at(map_from_entries(CAST(ARRAY[ROW(1,2)] AS ARRAY(ROW(id INTEGER,payload BIGINT)))),1) AS named_value,
       cardinality(map_from_entries(ARRAY[])) AS empty_count,
       multimap_from_entries(NULL) IS NULL AS null_entries;

-- query 6
WITH t(m) AS (SELECT array_histogram(CAST(ARRAY[1,2,1] AS ARRAY(VARIANT))))
SELECT element_at(m,CAST(1 AS VARIANT)) AS ones, m[CAST(2 AS VARIANT)] AS twos,
       (map_from_entries(ARRAY[ROW(ARRAY[CAST(1 AS VARIANT)],7)]))[ARRAY[CAST(1 AS VARIANT)]] AS nested_value
FROM t;

-- query 7
SELECT element_at(multimap_from_entries(ARRAY[ROW(JSON '1',3),ROW(JSON '1',4)]),JSON '1') AS grouped,
       (map_from_entries(ARRAY[ROW(ARRAY[JSON '1'],7)]))[ARRAY[JSON '1']] AS nested_value,
       TRY(map_from_entries(ARRAY[ROW(JSON '1',3),ROW(JSON '1',4)])) IS NULL AS duplicate;

-- query 8
WITH t(k,j) AS (SELECT ROW(JSON '1',CAST(2 AS VARIANT)),ROW(JSON '1',CAST(3 AS VARIANT)))
SELECT element_at(array_histogram(ARRAY[k,j,k]),k) AS repeated,
       array_histogram(ARRAY[k,j,k])[j] AS singleton,
       cardinality(array_union(ARRAY[k,j],ARRAY[k])) AS distinct_keys
FROM t;

-- query 9
WITH t(j,v) AS (
    SELECT map_from_entries(ARRAY[ROW(JSON '2',20),ROW(JSON '1',10)]),
           map_from_entries(ARRAY[ROW(CAST(2 AS VARIANT),20),ROW(CAST(1 AS VARIANT),10)])
)
SELECT element_at(j,map_keys(j)[1]) = map_values(j)[1] AS json_first,
       element_at(j,map_keys(j)[2]) = map_values(j)[2] AS json_second,
       element_at(v,map_keys(v)[1]) = map_values(v)[1] AS variant_first,
       element_at(v,map_keys(v)[2]) = map_values(v)[2] AS variant_second
FROM t;

-- query 10
SELECT element_at(array_histogram(CAST(ARRAY[1,2,1] AS ARRAY(NUMBER))),CAST(1 AS NUMBER)) AS numeric_count,
       element_at(array_histogram(ARRAY[ARRAY[CAST(1 AS NUMBER)],ARRAY[CAST(1 AS NUMBER)]]),ARRAY[CAST(1 AS NUMBER)]) AS nested_count;

-- query 11
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT map_from_entries(ARRAY[ROW(JSON '1',3),ROW(JSON '1',4)]);

-- query 12
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT map_from_entries(ARRAY[ROW(1,2),ROW(1,3),NULL]);

-- query 13
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT multimap_from_entries(ARRAY[ROW(NULL,1)]);

-- query 14
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT (map_from_entries(ARRAY[ROW(ARRAY[1,NULL],7)]))[ARRAY[1,NULL]];

-- query 15
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT map_from_entries(ARRAY[ROW(1,2,3)]);
