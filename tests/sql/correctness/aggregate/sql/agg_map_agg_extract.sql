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
-- 1. Validate MAP_AGG materialization and key extraction.
-- 2. Prevent regressions in map aggregate state merge/finalization.
-- Test Flow:
-- 1. Create/reset key-value source table.
-- 2. Insert deterministic grouped key-value rows.
-- 3. Aggregate to map and extract keys for assertions.
-- query 1
CREATE TABLE ${case_db}.t_agg_map_agg_extract (
    g INT,
    k VARCHAR(10),
    v INT
) WITH (format_version = 3);

-- query 2
INSERT INTO ${case_db}.t_agg_map_agg_extract VALUES
    ROW(1, 'a', 10),
    ROW(1, 'b', 20),
    ROW(2, 'a', 30);

-- query 3
SELECT
    g,
    ELEMENT_AT(MAP_AGG(k, v), 'a') AS v_a,
    ELEMENT_AT(MAP_AGG(k, v), 'b') AS v_b,
    CARDINALITY(MAP_AGG(k, v)) AS map_size
FROM ${case_db}.t_agg_map_agg_extract
GROUP BY g
ORDER BY g;

-- query 4
SELECT histogram(k)[1] AS n, multimap_agg(k,v ORDER BY i)[1] AS items,
       map_union(m) IS NULL AS empty_union
FROM (VALUES (1,1,'x',CAST(MAP() AS map(integer,integer))),
             (2,1,CAST(NULL AS varchar(1)),MAP())) t(i,k,v,m);

-- query 5
SELECT element_at(map_union(m ORDER BY i),1) IN (4,5) AS candidate,
       cardinality(map_union(m)) AS keys_found, map_union(m)[2] AS present_null,
       multimap_agg(i,CAST(NULL AS integer))[1] AS null_items
FROM (VALUES (1,MAP(ARRAY[1,2],ARRAY[4,NULL])), (2,MAP(ARRAY[1],ARRAY[5]))) t(i,m);

-- query 6
SELECT cardinality(m) AS keys_found, element_at(m, CAST(ARRAY[1,2] AS ARRAY(VARIANT))) AS n,
       m[CAST(ARRAY['three','four'] AS ARRAY(VARIANT))] AS other
FROM (SELECT histogram(a) AS m FROM (VALUES CAST(ARRAY[1,2] AS ARRAY(VARIANT)),
      CAST(ARRAY['three','four'] AS ARRAY(VARIANT)), CAST(ARRAY[1,2] AS ARRAY(VARIANT))) t(a)) s;

-- query 7
SELECT map_values(histogram(k)) AS counts FROM (VALUES ARRAY[1,NULL], ARRAY[1,NULL]) t(k);

-- query 8
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT element_at(histogram(k), ARRAY[1,NULL]) FROM (VALUES ARRAY[1,NULL], ARRAY[1,NULL]) t(k);

-- query 9
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT TRY(element_at(histogram(k), ARRAY[1,NULL])) FROM (VALUES ARRAY[1,NULL], ARRAY[1,NULL]) t(k);

-- query 10
-- @expect_trino_error=EXPRESSION_NOT_IN_DISTINCT,USER_ERROR
SELECT multimap_agg(DISTINCT 1,x ORDER BY i DESC) FROM (VALUES (1,2),(2,2),(3,1)) t(i,x);

-- query 11
SELECT histogram(k) IS NULL AS no_counts, multimap_agg(k,v) IS NULL AS no_values,
       histogram(v) FILTER (WHERE v = 2) IS NULL AS filtered
FROM (VALUES (CAST(NULL AS integer),1)) t(k,v);

-- query 12
SELECT multimap_agg(DISTINCT k,x ORDER BY x DESC)[1] AS unique_values,
       multimap_agg(k,x ORDER BY i DESC NULLS FIRST)[1] AS ordered_values
FROM (VALUES (1,1,2),(2,1,2),(3,1,1),(NULL,1,NULL)) t(i,k,x);

-- query 13
-- Input ROW fields may be physically nullable after a fragment boundary.
SELECT element_at(map_union(map_from_entries(ARRAY[ROW(k,7)])), ROW(JSON '1',CAST(1 AS VARIANT))) AS hit,
       map_values(histogram(k)) AS counts,
       element_at(multimap_agg(k,v ORDER BY i),ROW(JSON '1',CAST(1 AS VARIANT))) AS items
FROM (VALUES (1,ROW(JSON '1',CAST(1 AS VARIANT)),7),
             (2,ROW(JSON '1',CAST(1 AS VARIANT)),NULL)) t(i,k,v);

-- query 14
-- Check projection by position without assuming MAP iteration order.
SELECT element_at(m,map_keys(m)[1]) = map_values(m)[1] AS first_pair,
       element_at(m,map_keys(m)[2]) = map_values(m)[2] AS second_pair
FROM (SELECT multimap_agg(k,v ORDER BY v) AS m
      FROM (VALUES (JSON '1',7),(JSON '2',8),(JSON '1',9)) t(k,v)) s;
