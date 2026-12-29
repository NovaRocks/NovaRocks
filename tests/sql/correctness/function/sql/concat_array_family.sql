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
SELECT concat('a', CAST(ARRAY[] AS ARRAY(VARCHAR))) AS empty_tail;
-- query 2
SELECT concat(ARRAY['a'], ARRAY['b'], ARRAY['c']) AS mixed;
-- query 3
SELECT concat(ARRAY[CAST(NULL AS VARCHAR)], ARRAY['b']) AS null_element;
-- query 4
SELECT concat('a', CAST(NULL AS ARRAY(VARCHAR))) AS null_array;
-- query 5
SELECT ARRAY[
    concat('a', CAST(ARRAY[] AS ARRAY(VARCHAR))),
    concat('b', CAST(ARRAY[] AS ARRAY(VARCHAR)))
] AS nested;
-- query 6
SELECT concat('a','b') AS string_value;
-- query 7
WITH q(l) AS (VALUES CAST(ARRAY[] AS ARRAY(VARCHAR)))
SELECT l, ARRAY[concat('a',l), concat('b',l)] AS nested FROM q;
-- query 8
SELECT concat(CAST(9223372036854775807 AS BIGINT), CAST(ARRAY[1] AS ARRAY(BIGINT))) AS exact_integer;

-- query 9
SELECT concat(ARRAY[CAST(1 AS INTEGER)], ARRAY[CAST(2147483648 AS BIGINT)]) AS combined,
       concat(CAST(1 AS INTEGER), ARRAY[CAST(2147483648 AS BIGINT)]) AS prepended,
       concat(ARRAY[CAST(1 AS INTEGER)], CAST(2147483648 AS BIGINT)) AS appended;
-- query 10
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT concat(ARRAY['a'], ARRAY[1]);
-- query 11
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT concat(ARRAY['a'], MAP(ARRAY[1], ARRAY[2]));

-- query 12
-- @skip_result_check=true
CREATE TABLE ${case_db}.concat_sources (v VARCHAR) WITH (format_version = 3);

-- query 13
-- @skip_result_check=true
INSERT INTO ${case_db}.concat_sources VALUES ('value');

-- query 14
-- @skip_trino=The statement reads a NovaRocks metadata column.
WITH pairs AS (
    SELECT t._file AS path_value, t.v,
           concat(ARRAY[t._file], ARRAY[t.v]) AS forward_values,
           concat(ARRAY[t.v], ARRAY[t._file]) AS reverse_values
    FROM ${case_db}.concat_sources t
)
SELECT count(*) AS rows_seen,
       count_if(cardinality(forward_values) = 2 AND cardinality(reverse_values) = 2
                AND forward_values[1] = path_value AND forward_values[2] = v
                AND reverse_values[1] = v AND reverse_values[2] = path_value) AS matching
FROM pairs;

-- query 15
-- @skip_result_check=true
DROP TABLE ${case_db}.concat_sources;

-- query 16
SELECT concat_ws(',', CAST(NULL AS VARCHAR)) AS null_text,
       concat_ws(',', CAST(NULL AS ARRAY(VARCHAR))) AS null_array,
       concat_ws(',', ARRAY['a', NULL, '', 'b']) AS joined;
