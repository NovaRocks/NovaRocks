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

-- @order_sensitive=false
-- Test Objective: Keep unaliased UNNEST fields anonymous and accept explicit relation column names for the existing scalar array shape.

-- query 1
SELECT * FROM (VALUES ROW([CAST(1 AS integer)])) AS t (a) CROSS JOIN UNNEST(a);

-- query 2
SELECT x FROM (VALUES ROW([CAST(1 AS integer)])) AS t (a) CROSS JOIN UNNEST(a) AS u (x);

-- query 3
SELECT * FROM UNNEST((SELECT ARRAY[1,2]));

-- query 4
SELECT * FROM UNNEST(ARRAY[7], ARRAY[8]) WITH ORDINALITY;

-- query 5
SELECT count(*) AS rows_out FROM UNNEST((SELECT ARRAY[1,2] WHERE false)) AS u(x);

-- query 6
SELECT * FROM (VALUES 1,1) AS t(id)
LEFT JOIN UNNEST((SELECT ARRAY[1,2] WHERE false)) WITH ORDINALITY AS u(x,p) ON TRUE;

-- query 7
SELECT count(*) AS rows_out FROM UNNEST((SELECT CAST(NULL AS ARRAY(INTEGER)))) AS u(x);

-- query 8
SELECT x,y,p FROM UNNEST((SELECT ARRAY[1] WHERE false), ARRAY[8,9])
WITH ORDINALITY AS u(x,y,p) ORDER BY p;

-- query 9
-- @expect_error=[query.execution.invalid_data] Data failure (reason 7:316)
SELECT * FROM UNNEST((SELECT a FROM (VALUES (ARRAY[1]),(ARRAY[2])) AS t(a))) AS u(x);

-- query 10
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
SELECT * FROM UNNEST(missing_array) AS u(x);

-- query 11
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
SELECT (SELECT x FROM UNNEST(t.a) AS u(x)) FROM (VALUES (ARRAY[1])) AS t(a);

-- query 12
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
SELECT * FROM UNNEST(42) AS u(x);
