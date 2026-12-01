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
SELECT CAST(CAST(JSON '{"a":[3],"n":null}' AS VARIANT)['a'][1] AS BIGINT) AS item,
       CAST(JSON '{"a":[3]}' AS VARIANT)['missing'] IS NULL AS missing,
       variant_is_null(CAST(JSON '{"n":null}' AS VARIANT)['n']) AS embedded_null,
       variant_is_null(CAST(NULL AS VARIANT)) AS sql_null,
       typeof(CAST(JSON '[3]' AS VARIANT)[1]) AS child_type;

-- query 2
SELECT CAST(CAST('{"a":1}' AS VARIANT) AS VARCHAR) AS escaped_text,
       CAST(CAST(JSON '{"a":1}' AS VARIANT)['a'] AS BIGINT) AS from_json,
       json_format(CAST(CAST(REAL '0.1' AS VARIANT) AS JSON)) AS real_text,
       CAST(CAST(CAST(REAL '0.1' AS VARIANT) AS JSON) AS DOUBLE) AS real_value,
       json_format(CAST(CAST(DECIMAL '0.00000001' AS VARIANT) AS JSON)) AS decimal_text,
       json_format(CAST(DECIMAL '0.00000001' AS JSON)) AS ordinary_decimal_text;

-- query 3
SELECT TRY(CAST(CAST(JSON '[3]' AS VARIANT)[0] AS BIGINT)) IS NULL AS caught,
       TRY_CAST(CAST(JSON '{"a":1}' AS VARIANT) AS BIGINT) IS NULL AS rejected_shape,
       TRY_CAST(JSON '100000000000000000000000000000000000000' AS VARIANT) IS NULL AS rejected_width,
       CASE WHEN false THEN CAST(CAST(JSON '[3]' AS VARIANT)[0] AS BIGINT) ELSE 3 END AS guarded;

-- query 4
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT TRY_CAST(CAST(JSON '[3]' AS VARIANT)[0] AS BIGINT);

-- query 5
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT CAST(JSON 'null' AS VARIANT)['a'];

-- query 6
-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT CAST(JSON '100000000000000000000000000000000000000' AS VARIANT);

-- query 7
SELECT CAST(DOUBLE '0.5' AS VARIANT) = CAST(DECIMAL '0.5' AS VARIANT) AS exact_equal,
       CAST(DOUBLE '0.1' AS VARIANT) = CAST(DECIMAL '0.1' AS VARIANT) AS approximate_equal,
       CAST(JSON '{"b":2,"a":1}' AS VARIANT) = CAST(JSON '{"a":1,"b":2}' AS VARIANT) AS object_equal,
       CAST(CAST('NaN' AS DOUBLE) AS VARIANT) IN (CAST(CAST('NaN' AS DOUBLE) AS VARIANT)) AS nan_match,
       CAST(CAST('NaN' AS DOUBLE) AS VARIANT) IN (CAST(CAST('NaN' AS DOUBLE) AS VARIANT), CAST(NULL AS VARIANT)) AS unknown_match;

-- query 8
WITH source(id,v) AS (
   SELECT n, CASE WHEN n = 1 THEN CAST(JSON '{"x":[3]}' AS VARIANT)
                 ELSE CAST(JSON '[4]' AS VARIANT) END
   FROM (VALUES (0)) AS seed(dummy)
   CROSS JOIN UNNEST(ARRAY[1,2]) AS t(n)
)
SELECT id, CASE WHEN id = 1 THEN CAST(v['x'][1] AS BIGINT)
                ELSE CAST(v[1] AS BIGINT) END AS guarded
FROM source ORDER BY id;
