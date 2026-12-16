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
