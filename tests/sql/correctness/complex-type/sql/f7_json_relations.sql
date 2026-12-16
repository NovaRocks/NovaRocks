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

SELECT
    JSON '1' = JSON '1e0' AS number_eq,
    JSON '1.00' <> JSON '1e0' AS number_ne,
    JSON 'null' IS NOT DISTINCT FROM CAST(NULL AS JSON) AS null_kinds_identical,
    JSON '{"b":0,"a":1,"a":2}' = JSON '{"a":2,"a":1.00,"b":0}' AS reordered_members,
    JSON '{"a":1,"a":1}' = JSON '{"a":1}' AS duplicate_count_eq,
    JSON '[1,2]' = JSON '[2,1]' AS array_order_eq,
    NULLIF(JSON '1.00', JSON '1e0') AS null_if_equal,
    CASE JSON '1' WHEN JSON '1e0' THEN 'hit' ELSE 'miss' END AS simple_case,
    JSON '1.00' IN (JSON '0', JSON '1e0', CAST(NULL AS JSON)) AS member;

SELECT
    ARRAY[JSON '1', CAST(NULL AS JSON)] = ARRAY[JSON '1.0', CAST(NULL AS JSON)] AS array_eq,
    ARRAY[JSON '1', CAST(NULL AS JSON)] IS NOT DISTINCT FROM ARRAY[JSON '1.0', CAST(NULL AS JSON)] AS array_identical,
    ROW(JSON '1', JSON 'null') = ROW(JSON '1.0', JSON 'null') AS row_eq,
    MAP(ARRAY['j'], ARRAY[JSON '1']) = MAP(ARRAY['j'], ARRAY[JSON '1.0']) AS map_eq,
    contains_sequence(ARRAY[JSON '1', CAST(NULL AS JSON)], ARRAY[JSON '1.0', CAST(NULL AS JSON)]) AS sequence_member,
    arrays_overlap(ARRAY[JSON '2', CAST(NULL AS JSON)], ARRAY[JSON '1.0']) AS overlap_unknown,
    arrays_overlap(ARRAY[JSON 'null'], ARRAY[JSON 'null']) AS overlap_json_null,
    contains(ARRAY[JSON '1'], JSON '1.0') AS array_member,
    array_position(ARRAY[JSON '1'], JSON '1.0') AS position;

SELECT
    json_format(json_scalar(NUMBER '12345678901234567890123456789012345678901')) AS wide_number,
    json_format(json_scalar(NUMBER '1.005e+6')) AS scientific_number,
    json_format(json_scalar(NUMBER 'Infinity')) AS infinity,
    json_format(json_scalar(NUMBER 'NaN')) AS nan,
    json_format(json_scalar(CAST(NULL AS NUMBER))) AS sql_null;

SELECT
    NUMBER 'NaN' = NUMBER 'NaN' AS nan_eq,
    NUMBER 'NaN' <> NUMBER 'NaN' AS nan_ne,
    NUMBER 'NaN' IS NOT DISTINCT FROM NUMBER 'NaN' AS nan_identical,
    NUMBER 'NaN' <= NUMBER 'NaN' AS nan_le,
    NUMBER '0' < NUMBER 'NaN' AS zero_lt_nan,
    NUMBER '-10' < NUMBER '-2' AS negative_order,
    NUMBER '1.00' = BIGINT '1' AS numeric_coercion,
    ARRAY[NUMBER 'NaN'] = ARRAY[NUMBER 'NaN'] AS array_eq,
    ROW(NUMBER 'NaN') IS NOT DISTINCT FROM ROW(NUMBER 'NaN') AS row_identical,
    MAP(ARRAY['n'], ARRAY[NUMBER '1.0']) =
        MAP(ARRAY['n'], ARRAY[NUMBER '1.00']) AS map_eq;

-- query 5
SELECT typeof(json_scalar(NULL)), json_scalar(NULL) IS NULL, JSON 'null' IS NULL;
