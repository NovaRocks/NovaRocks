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
-- 1. BETWEEN SYMMETRIC accepts its bounds in either order.
-- 2. A NULL bound gives NULL unless both orders are already false.
-- 3. Every operand is computed exactly once.

-- query 1
SELECT
  1 NOT BETWEEN SYMMETRIC 2 AND 0 AS negated,
  CAST(NULL AS integer) BETWEEN SYMMETRIC 1 AND 2 AS null_value,
  1 BETWEEN SYMMETRIC NULL AND 0 AS null_low,
  5 BETWEEN SYMMETRIC NULL AND 3 AS null_low_and_smaller_high,
  5 BETWEEN ASYMMETRIC 1 AND 9 AS asymmetric,
  5 BETWEEN ASYMMETRIC 9 AND 1 AS asymmetric_reversed;

-- query 2
-- @skip_result_check=true
CREATE TABLE ${case_db}.readings (
  id INTEGER,
  v INTEGER,
  low INTEGER,
  high INTEGER,
  price DECIMAL(10, 2),
  name VARCHAR,
  ts TIMESTAMP(6)
) WITH (format_version = 3);
INSERT INTO ${case_db}.readings VALUES
  (1, 5, 1, 9, DECIMAL '1.50', 'b', TIMESTAMP '2024-01-01 12:00:00.000001'),
  (2, 5, 9, 1, DECIMAL '2.00', 'c', TIMESTAMP '2024-01-02 00:00:00'),
  (3, 5, 6, 9, DECIMAL '2.01', 'd', TIMESTAMP '2024-01-03 00:00:00'),
  (4, 5, NULL, 5, NULL, NULL, NULL),
  (5, NULL, 1, 9, DECIMAL '-1.00', 'a', TIMESTAMP '2023-12-31 23:59:59.999999');

-- query 3
SELECT id, v BETWEEN SYMMETRIC low AND high AS inside, v NOT BETWEEN SYMMETRIC low AND high AS outside
FROM ${case_db}.readings
ORDER BY id;

-- query 4
SELECT id FROM ${case_db}.readings WHERE v BETWEEN SYMMETRIC low AND high ORDER BY id;

-- query 5
SELECT id FROM ${case_db}.readings WHERE v NOT BETWEEN SYMMETRIC low AND high ORDER BY id;

-- query 6
SELECT id FROM ${case_db}.readings WHERE v BETWEEN SYMMETRIC 9 AND 5 ORDER BY id;

-- query 7
SELECT id FROM ${case_db}.readings WHERE price BETWEEN SYMMETRIC DECIMAL '2.00' AND 1 ORDER BY id;

-- query 8
SELECT id FROM ${case_db}.readings WHERE name BETWEEN SYMMETRIC 'c' AND 'b' ORDER BY id;

-- query 9
SELECT id FROM ${case_db}.readings
WHERE ts BETWEEN SYMMETRIC TIMESTAMP '2024-01-02 00:00:00' AND DATE '2024-01-01'
ORDER BY id;

-- query 10
-- The bounds take the common type of all three operands.
SELECT
  2 BETWEEN SYMMETRIC DOUBLE '2.5' AND DECIMAL '1.5' AS mixed_numbers,
  BIGINT '3000000000' BETWEEN SYMMETRIC 1 AND DOUBLE '4e9' AS wide_value;

-- query 11
SELECT id,
  CASE v + 1 WHEN BETWEEN SYMMETRIC high AND low THEN 'inside' WHEN IS NULL THEN 'missing' ELSE 'outside' END AS place
FROM ${case_db}.readings
ORDER BY id;

-- query 12
-- The value would leave the interval if either order drew another number.
SELECT count(*) AS n
FROM UNNEST(sequence(1, 1000)) AS t(x)
WHERE random() BETWEEN SYMMETRIC 1 AND 0;

-- query 13
SELECT count(*) AS n
FROM ${case_db}.readings l JOIN ${case_db}.readings r ON l.id BETWEEN SYMMETRIC r.low AND r.high;

-- query 14
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT 1/0 BETWEEN SYMMETRIC NULL AND NULL;

-- query 15
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT 1 BETWEEN SYMMETRIC 1/0 AND NULL;

-- query 16
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT 1 BETWEEN SYMMETRIC 'a' AND 2;

-- query 17
-- @skip_result_check=true
DROP TABLE ${case_db}.readings;
