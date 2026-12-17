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

-- Type names retain the exact declaration of an evaluated operand.
-- Include persisted values, nested declarations, and original operand errors.

-- query 1
SELECT typeof(NUMBER '12345678901234567890123456789012345678901') AS literal_type,
       typeof(CAST('1e-16383' AS NUMBER)) AS cast_type,
       typeof(COALESCE(CAST(NULL AS NUMBER), BIGINT '7')) AS common_type,
       typeof(ARRAY[NUMBER '2.5', BIGINT '7']) AS array_type,
       CAST(CAST(REAL '0.1' AS NUMBER) AS VARCHAR) AS real_to_number,
       CAST(CAST(DOUBLE '0.1' AS NUMBER) AS VARCHAR) AS double_to_number;

-- query 2
-- @expect_trino_error=INVALID_LITERAL,USER_ERROR
SELECT NUMBER '1e16385';

-- query 3
-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT CAST('1e-16384' AS NUMBER);

-- query 4
SELECT x, CAST(TRY_CAST(x AS NUMBER) AS VARCHAR) AS number_text
FROM (VALUES '1.000e+6', 'NaN', 'broken') AS t(x)
ORDER BY x;

-- query 5
-- @skip_result_check=true
CREATE TABLE ${case_db}.number_inputs (id INTEGER, input VARCHAR)
WITH (format_version = 3);

-- query 6
-- @skip_result_check=true
INSERT INTO ${case_db}.number_inputs VALUES (1, '-Infinity'), (5, '1.0'), (8, 'NaN');

-- query 7
-- @skip_result_check=true
INSERT INTO ${case_db}.number_inputs VALUES (2, '-10'), (6, '1.00'), (9, 'NaN');

-- query 8
-- @skip_result_check=true
INSERT INTO ${case_db}.number_inputs VALUES (3, '-2'), (4, '0'), (7, '+Infinity'), (10, NULL);

-- query 9
-- @order_sensitive=true
SELECT id, CAST(n AS VARCHAR) AS number_text
FROM (SELECT id, CAST(input AS NUMBER) AS n FROM ${case_db}.number_inputs) AS values_as_number
ORDER BY n ASC NULLS LAST, id;

-- query 10
-- @order_sensitive=true
SELECT CAST(n AS VARCHAR) AS number_text, count(*) AS n_count
FROM (SELECT CAST(input AS NUMBER) AS n FROM ${case_db}.number_inputs) AS values_as_number
GROUP BY n
ORDER BY n ASC NULLS LAST;

-- query 11
-- @skip_result_check=true
SET SESSION novarocks_cbo_broadcast_node_mem_budget_bytes = 0;

-- query 12
-- @explain_contains=HASH JOIN (PARTITIONED, INNER
-- @explain_contains=PARTITION: HASH_PARTITIONED
-- @statement_stage_exists=nodes>=2,processedRows>0
-- @order_sensitive=true
WITH p AS (
    SELECT id, CAST(input AS NUMBER) AS n FROM ${case_db}.number_inputs
    WHERE id IN (5, 8, 10)
),
b AS (
    SELECT id, CAST(input AS NUMBER) AS n FROM ${case_db}.number_inputs
    WHERE id IN (6, 9, 10)
)
SELECT p.id AS probe_id, b.id AS build_id, CAST(p.n AS VARCHAR) AS number_text
FROM p JOIN b ON p.n IS NOT DISTINCT FROM b.n
ORDER BY p.id;

-- query 13
-- @order_sensitive=true
SELECT id, is_finite(n) AS finite, is_infinite(n) AS infinite, is_nan(n) AS not_a_number
FROM (SELECT id, CAST(input AS NUMBER) AS n FROM ${case_db}.number_inputs) t
ORDER BY id;

-- query 14
-- @skip_result_check=true
DROP TABLE ${case_db}.number_inputs;
