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

-- query 1
SELECT array_sort(ARRAY[3, 1, 2, NULL]) AS sorted_arr,
       array_join(ARRAY['a', 'b', NULL], ',') AS joined_arr;

-- query 2
-- @non_trino=Trino reports the failed element cast as an internal error, which TRY does not catch.
-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT array_join(ARRAY[JSON '[1]'], ',');

-- query 3
-- @non_trino=Trino reports the failed element cast as an internal error, which TRY does not catch.
SELECT TRY(array_join(ARRAY[JSON '[1]'], ',')) AS element_error,
       array_join(ARRAY[JSON 'null', JSON '"one"'], ',', 'missing') AS replaced_null;

-- query 4
-- @expect_trino_error=OPERATOR_NOT_FOUND,USER_ERROR
SELECT array_join(ARRAY[ARRAY[1]], ',');

-- query 5
SELECT
    array_join(ARRAY[NUMBER '-10', CAST(NULL AS NUMBER), NUMBER '2.5', NUMBER 'NaN'], '|', '<null>') AS with_null,
    array_join(ARRAY[NUMBER '-10', CAST(NULL AS NUMBER), NUMBER '2.5', NUMBER 'NaN'], '|') AS without_null;

-- query 6
-- @skip_result_check=true
CREATE TABLE ${case_db}.join_inputs (id INTEGER, v VARCHAR);
INSERT INTO ${case_db}.join_inputs VALUES (1, '1'), (2, '[1]'), (3, '4');

-- query 7
-- @non_trino=Trino reports the failed element cast as an internal error, which TRY does not catch.
SELECT id, TRY(array_join(a, ',', '?')) AS joined
FROM (
    SELECT id, IF(id = 1,
                  ARRAY[json_parse(v), JSON 'null', JSON '2'],
                  ARRAY[json_parse(v)]) AS a
    FROM ${case_db}.join_inputs
) t
ORDER BY id;

-- query 8
-- @non_trino=Trino reports the failed element cast as an internal error, which TRY does not catch.
-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT id, array_join(a, ',', '?') AS joined
FROM (
    SELECT id, IF(id = 1,
                  ARRAY[json_parse(v), JSON 'null', JSON '2'],
                  ARRAY[json_parse(v)]) AS a
    FROM ${case_db}.join_inputs
) t
ORDER BY id;

-- query 9
SELECT CAST(1 AS VARIANT) IS NULL AS v;

-- query 10
SELECT CAST(CAST(1 AS VARIANT) AS VARCHAR) AS v;

-- query 11
SELECT array_join(ARRAY[CAST(1 AS VARIANT)], ',') AS v;

-- query 12
SELECT array_join(ARRAY[CAST(1 AS VARIANT)], ',', '?') AS v;

-- query 13
SELECT TRY(CAST(CAST(1 AS VARIANT) AS VARCHAR)) AS v;

-- query 14
SELECT TRY(array_join(ARRAY[CAST(1 AS VARIANT)], ',')) AS v;

-- query 15
SELECT TRY(array_join(ARRAY[CAST(1 AS VARIANT)], ',', '?')) AS v;

-- query 16
SELECT CAST(NULL AS VARIANT) IS NULL AS v;

-- query 17
SELECT CAST(CAST(NULL AS VARIANT) AS VARCHAR) AS v;

-- query 18
SELECT array_join(ARRAY[CAST(NULL AS VARIANT)], ',') AS v;

-- query 19
SELECT array_join(ARRAY[CAST(NULL AS VARIANT)], ',', '?') AS v;

-- query 20
SELECT TRY(CAST(CAST(NULL AS VARIANT) AS VARCHAR)) AS v;

-- query 21
SELECT TRY(array_join(ARRAY[CAST(NULL AS VARIANT)], ',')) AS v;

-- query 22
SELECT TRY(array_join(ARRAY[CAST(NULL AS VARIANT)], ',', '?')) AS v;

-- query 23
SELECT CAST(JSON 'null' AS VARIANT) IS NULL AS v;

-- query 24
SELECT CAST(CAST(JSON 'null' AS VARIANT) AS VARCHAR) AS v;

-- query 25
SELECT array_join(ARRAY[CAST(JSON 'null' AS VARIANT)], ',') AS v;

-- query 26
SELECT array_join(ARRAY[CAST(JSON 'null' AS VARIANT)], ',', '?') AS v;

-- query 27
SELECT TRY(CAST(CAST(JSON 'null' AS VARIANT) AS VARCHAR)) AS v;

-- query 28
SELECT TRY(array_join(ARRAY[CAST(JSON 'null' AS VARIANT)], ',')) AS v;

-- query 29
SELECT TRY(array_join(ARRAY[CAST(JSON 'null' AS VARIANT)], ',', '?')) AS v;

-- query 30
SELECT CAST(X'01' AS VARIANT) IS NULL AS v;

-- query 31
-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT CAST(CAST(X'01' AS VARIANT) AS VARCHAR) AS v;

-- query 32
-- @non_trino=Trino reports the failed element cast as an internal error, which TRY does not catch.
-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT array_join(ARRAY[CAST(X'01' AS VARIANT)], ',') AS v;

-- query 33
-- @non_trino=Trino reports the failed element cast as an internal error, which TRY does not catch.
-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT array_join(ARRAY[CAST(X'01' AS VARIANT)], ',', '?') AS v;

-- query 34
-- @non_trino=Trino reports the failed element cast as an internal error, which TRY does not catch.
SELECT TRY(CAST(CAST(X'01' AS VARIANT) AS VARCHAR)) AS v;

-- query 35
-- @non_trino=Trino reports the failed element cast as an internal error, which TRY does not catch.
SELECT TRY(array_join(ARRAY[CAST(X'01' AS VARIANT)], ',')) AS v;

-- query 36
-- @non_trino=Trino reports the failed element cast as an internal error, which TRY does not catch.
SELECT TRY(array_join(ARRAY[CAST(X'01' AS VARIANT)], ',', '?')) AS v;

-- query 37
SELECT CAST(CAST(id AS VARIANT) AS VARCHAR) AS v
FROM ${case_db}.join_inputs ORDER BY id;

-- query 38
SELECT array_join(ARRAY[CAST(id AS VARIANT)], ',') AS v
FROM ${case_db}.join_inputs ORDER BY id;

-- query 39
SELECT array_join(ARRAY[CAST(id AS VARIANT), CAST(NULL AS VARIANT)], ',', '?') AS v
FROM ${case_db}.join_inputs ORDER BY id;

-- query 40
SELECT TRY(CAST(CAST(id AS VARIANT) AS VARCHAR)) AS v
FROM ${case_db}.join_inputs ORDER BY id;

-- query 41
SELECT TRY(array_join(ARRAY[CAST(id AS VARIANT)], ',')) AS v
FROM ${case_db}.join_inputs ORDER BY id;

-- query 42
SELECT TRY(array_join(ARRAY[CAST(id AS VARIANT), CAST(NULL AS VARIANT)], ',', '?')) AS v
FROM ${case_db}.join_inputs ORDER BY id;

-- query 43
-- @skip_result_check=true
DROP TABLE ${case_db}.join_inputs;
