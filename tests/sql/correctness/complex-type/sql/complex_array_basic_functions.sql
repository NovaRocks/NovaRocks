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
-- 1. Validate core ARRAY scalar functions.
-- 2. Prevent regressions in ARRAY length/sum/contains/position semantics.
-- Test Flow:
-- 1. Build constant ARRAY expressions.
-- 2. Evaluate core ARRAY functions.
-- 3. Assert scalar output.
-- query 1
SELECT
    cardinality([1, 2, 3]) AS len_a,
    contains([1, 2, 3], 2) AS has_2,
    ARRAY_POSITION([1, 2, 3], 3) AS pos_3;

-- query 2
-- @skip_result_check=true
CREATE TABLE ${case_db}.quoted_values (id INTEGER, v VARCHAR) WITH (format_version = 3);
INSERT INTO ${case_db}.quoted_values VALUES (1,'"abc"'), (2,'""'), (3,'"é"');

-- query 3
-- @skip_trino=__array_element_at is a NovaRocks internal function.
SELECT id, length(element_at(ARRAY[v], 1)) AS n,
       element_at(ARRAY[v],1) = v AS forward_ok,
       element_at(ARRAY[v],-1) = v AS reverse_ok,
       (ARRAY[v])[1] = v AS subscript_ok,
       element_at(map(ARRAY[1],ARRAY[v]),1) = v AS map_ok,
       __array_element_at(ARRAY[v],1) AS helper_int,
       __array_element_at(ARRAY[v],BIGINT '1') AS helper_bigint,
       __map_element_at(map(ARRAY[1],ARRAY[v]),1) = v AS helper_map_ok
FROM (VALUES (1,'"abc"'),(2,'""'),(3,'"é"')) AS t(id,v) ORDER BY id;

-- query 4
-- @skip_trino=__array_element_at is a NovaRocks internal function.
SELECT id, length(element_at(ARRAY[v], 1)) AS n,
       element_at(ARRAY[v],1) = v AS forward_ok,
       element_at(ARRAY[v],-1) = v AS reverse_ok,
       (ARRAY[v])[1] = v AS subscript_ok,
       element_at(map(ARRAY[1],ARRAY[v]),1) = v AS map_ok,
       __array_element_at(ARRAY[v],1) AS helper_int,
       __array_element_at(ARRAY[v],BIGINT '1') AS helper_bigint,
       __map_element_at(map(ARRAY[1],ARRAY[v]),1) = v AS helper_map_ok
FROM ${case_db}.quoted_values ORDER BY id;

-- query 5
-- @skip_result_check=true
DROP TABLE ${case_db}.quoted_values;

-- query 6
SELECT length(v) AS n, v = '"abc"' AS intact
FROM (SELECT element_at(ARRAY['"abc"'], 1) AS v) t;

-- query 7
SELECT array_except(ARRAY[1,1], CAST(ARRAY[] AS ARRAY(INTEGER))) AS unchanged,
       array_union(ARRAY[2,2,NULL], ARRAY[1,NULL]) AS combined,
       combinations(ARRAY[4,4], 1) AS pairs,
       ngrams(CAST(ARRAY[] AS ARRAY(INTEGER)), 3) AS windows,
       array_first(ARRAY[NULL,1]) AS first_item, array_last(ARRAY[1,NULL]) AS last_item;

-- query 8
SELECT combinations(ARRAY[1,2,3,4], 2) AS subsets,
       combinations(ARRAY[1], 0) AS zero_size,
       combinations(ARRAY[1], 5) AS too_short,
       ngrams(ARRAY[1,NULL,3,4], 2) AS sliding,
       trim_array(ARRAY[1], 1) AS removed, trim_array(ARRAY[1], 0) AS retained;

-- query 9
SELECT TRY(trim_array(ARRAY[1], BIGINT '-9223372036854775808')) AS negative_size,
       TRY(trim_array(ARRAY[1], BIGINT '9223372036854775807')) AS huge_size,
       TRY(ngrams(ARRAY[1], 0)) AS empty_window,
       TRY(combinations(ARRAY[1], -1)) AS negative_k,
       TRY(combinations(ARRAY[1], 6)) AS huge_k;

-- query 10
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT trim_array(ARRAY[1], BIGINT '2');

-- query 11
-- @skip_result_check=true
CREATE TABLE ${case_db}.array_inputs (part_id INTEGER, id INTEGER, a ARRAY(INTEGER))
WITH (format_version = 3, partitioning = ARRAY['part_id']);
-- Six partitions and 24,600 rows span multiple scans and output batches.
INSERT INTO ${case_db}.array_inputs
SELECT part_id, i, ARRAY[i,NULL,i,i+1]
FROM (
    SELECT p AS part_id, (p-1)*4100 + CAST(n AS INTEGER) AS i
    FROM (VALUES 1,2,3,4,5,6) partitions(p)
    CROSS JOIN TABLE(sequence(1,4100)) positions(n)
) input_rows;

-- query 12
-- @explain_contains=EXCHANGE
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT count(*) AS matched
FROM ${case_db}.array_inputs
WHERE array_first(a) = id AND array_last(a) = id + 1
  AND cardinality(trim_array(a, 2)) = 2
  AND cardinality(combinations(a, 2)) = 6 AND cardinality(ngrams(a, 3)) = 2
  AND cardinality(array_union(a, ARRAY[id+2,NULL])) = 4
  AND array_except(a, ARRAY[id,NULL]) = ARRAY[id+1]
  AND element_at(array_histogram(a), id) = 2
  AND element_at(map_from_entries(ARRAY[ROW(id,a)]),id)[4] = id+1
  AND element_at(multimap_from_entries(ARRAY[ROW(id,id),ROW(id,id+1)]),id) = ARRAY[id,id+1]
  AND array_sort(shuffle(a)) IS NOT DISTINCT FROM array_sort(a);

-- query 13
SELECT cardinality(combinations(repeat(id,100000),1)) AS subsets,
       cardinality(ngrams(repeat(id,1999),1000)) AS windows,
       TRY(cardinality(combinations(concat(repeat(id,100000),ARRAY[id]),1))) AS over_subsets,
       TRY(cardinality(ngrams(repeat(id,2000),1000))) AS over_windows
FROM ${case_db}.array_inputs WHERE id = 1;

-- query 14
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT cardinality(combinations(concat(repeat(id,100000),ARRAY[id]),1))
FROM ${case_db}.array_inputs WHERE id = 1;

-- query 15
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT cardinality(ngrams(repeat(id,2000),1000))
FROM ${case_db}.array_inputs WHERE id = 1;

-- query 16
-- @non_trino=Trino limits the array_union hash set to 4 MiB.
-- The host admits both sides of Trino's representation-dependent 4 MiB boundary.
SELECT id, cardinality(a) AS distinct_count, length(a[1]) AS payload_bytes,
       length(b[1]) AS try_bytes, a[1] = v AND b[1] = v AS intact
FROM (
    SELECT id, v, array_union(ARRAY[v],ARRAY[v]) AS a, TRY(array_union(ARRAY[v],ARRAY[v])) AS b
    FROM (SELECT id, rpad('x',4194298 + id,'x') AS v FROM ${case_db}.array_inputs WHERE id <= 2) s
) t ORDER BY id;

-- query 17
-- @skip_result_check=true
DROP TABLE ${case_db}.array_inputs;

-- query 18
-- @non_trino=Trino limits the array_union hash set to 4 MiB.
-- Changing the JSON spelling can change Trino's size check for the same numeric key.
WITH t(a) AS (SELECT CAST(CAST(DECIMAL '0.00000000001' AS VARIANT) AS JSON)),
     keys(a,b,pad) AS (SELECT a, json_parse(json_format(a)), CAST(rpad('x',4194280,'x') AS JSON) FROM t)
SELECT cardinality(array_union(ARRAY[a],ARRAY[pad])) AS direct_count,
       cardinality(array_union(ARRAY[b],ARRAY[pad])) AS reparsed_count,
       cardinality(array_union(ARRAY[a],ARRAY[b])) AS key_count
FROM keys;

-- query 19
-- @non_trino=Trino limits the array_union hash set to 4 MiB.
-- The same VARIANT decimal may have different physical widths.
WITH t(a,b,pad) AS (
    SELECT CAST(DECIMAL '1.0' AS VARIANT),
           (CAST(CAST(ARRAY[DECIMAL '1.0'] AS VARIANT) AS ARRAY(VARIANT)))[1],
           CAST(rpad('x',4194254,'x') AS VARIANT)
)
SELECT cardinality(array_union(ARRAY[a],ARRAY[pad])) AS direct_count,
       cardinality(array_union(ARRAY[b],ARRAY[pad])) AS extracted_count,
       cardinality(array_union(ARRAY[a],ARRAY[b])) AS key_count
FROM t;

-- query 20
WITH t(a) AS (
    SELECT flatten(transform(sequence(1,60), i -> transform(sequence(1,10000), j -> i*10000 + j)))
)
SELECT cardinality(array_union(a,ARRAY[BIGINT '10001',NULL,NULL])) AS distinct_count FROM t;
