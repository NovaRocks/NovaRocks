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

-- Migrated from dev/test/sql/test_array_fn/R/test_array_intersect
-- Test Objective:
-- Preserve array test coverage migrated from dev/test.
-- query 1
-- @skip_result_check=true
USE ${case_db};

-- name: test_array_intersect @mac
-- query 2
-- @skip_result_check=true
USE ${case_db};
CREATE TABLE test_array_intersect (
    id INT,
    array_boolean ARRAY<BOOLEAN>,
    array_tinyint ARRAY<TINYINT>,
    array_smallint ARRAY<SMALLINT>,
    array_int ARRAY<INT>,
    array_bigint ARRAY<BIGINT>,
    array_largeint ARRAY<DECIMAL(38, 0)>,
    array_float ARRAY<REAL>,
    array_double ARRAY<DOUBLE>,
    array_decimalv2 ARRAY<DECIMAL(27, 9)>,
    array_decimal32 ARRAY<DECIMAL(10, 2)>,
    array_decimal64 ARRAY<DECIMAL(18, 4)>,
    array_decimal128 ARRAY<DECIMAL(27, 9)>,
    array_varchar ARRAY<VARCHAR(50)>,
    array_date ARRAY<DATE>,
    array_datetime ARRAY<TIMESTAMP(6)>
) WITH (format_version = 3);

-- query 3
-- @skip_result_check=true
USE ${case_db};
INSERT INTO test_array_intersect VALUES
ROW(1, [true, false], [1, 2, 3], [100, 200, 300], [1000, 2000, 3000], [10000, 20000, 30000],
 [CAST('123456789012345678901234567890' AS DECIMAL(38,0)), CAST('123456789012345678901234567891' AS DECIMAL(38,0))], [1.1, 2.2, 3.3],
 [10.11, 20.22, 30.33], [123.45, 456.78, 789.01], [123.45, 890.12], [1234.5678, 2345.6789],
 [1234567890.123456789, 3344556677.889900112], ['apple', 'banana', 'cherry'], 
 [DATE '2025-01-01', DATE '2025-01-08'], [TIMESTAMP '2025-01-01 12:00:00.000000', TIMESTAMP '2025-01-08 19:00:00.000000']),
ROW(2, [false], [5, 6, 7], [400, 500, 600], [4000, 5000, 6000], [40000, 50000, 60000],
 [CAST('123456789012345678901234567892' AS DECIMAL(38,0)), CAST('123456789012345678901234567893' AS DECIMAL(38,0))], [4.4, 5.5, 6.6],
 [40.44, 50.55, 60.66], [987.65, 543.21, 123.45], [567.89, 234.56], [9876.5432, 1234.5678],
 [9876543210.987654321, 1122334455.667788990], ['grape', 'melon', 'pear'], 
 [DATE '2025-01-02', DATE '2025-01-09'], [TIMESTAMP '2025-01-02 13:00:00.000000', TIMESTAMP '2025-01-09 20:00:00.000000']),
ROW(3, [true, true], [8, 9], [700, 800], [7000, 8000], [70000, 80000],
 [CAST('123456789012345678901234567894' AS DECIMAL(38,0))], [7.7, 8.8], [70.77, 80.88], [246.80, 369.12],
 [678.90, 987.65], [3456.7890, 4567.8901], [4567890123.456789012], 
 ['peach', 'plum'], [DATE '2025-01-03'], [TIMESTAMP '2025-01-03 14:00:00.000000']);

-- query 4
USE ${case_db};
SELECT id, array_intersect(array_boolean, [true, false]) AS intersect_boolean FROM test_array_intersect order by id;

-- query 5
USE ${case_db};
SELECT id, array_intersect(array_tinyint, [2, 8, 10]) AS intersect_tinyint FROM test_array_intersect order by id;

-- query 6
USE ${case_db};
SELECT id, array_intersect(array_smallint, [100, 300, 900]) AS intersect_smallint FROM test_array_intersect order by id;

-- query 7
USE ${case_db};
SELECT id, array_intersect(array_int, [123, 303, 707]) AS intersect_int FROM test_array_intersect order by id;

-- query 8
USE ${case_db};
SELECT id, array_intersect(array_bigint, [1000000000, 6000000000, 10000000000]) AS intersect_bigint FROM test_array_intersect order by id;

-- query 9
USE ${case_db};
SELECT id, array_intersect(array_largeint, [1234, 5678]) AS intersect_largeint FROM test_array_intersect order by id;

-- query 10
USE ${case_db};
SELECT id, array_intersect(array_float, [1.1, 3.3, 9.9]) AS intersect_float FROM test_array_intersect order by id;

-- query 11
USE ${case_db};
SELECT id, array_intersect(array_double, [1.11, 4.44, 10.01]) AS intersect_double FROM test_array_intersect order by id;

-- query 12
USE ${case_db};
SELECT id, array_intersect(array_decimalv2, [123.45, 456.78, 789.01]) AS intersect_decimalv2 FROM test_array_intersect order by id;

-- query 13
USE ${case_db};
SELECT id, array_intersect(array_decimal32, [123.45, 890.12]) AS intersect_decimal32 FROM test_array_intersect order by id;

-- query 14
USE ${case_db};
SELECT id, array_intersect(array_decimal64, [123.4567, 345.6789]) AS intersect_decimal64 FROM test_array_intersect order by id;

-- query 15
USE ${case_db};
SELECT id, array_intersect(array_decimal128, [1234567890.1234567890, 3344556677.8899001122]) AS intersect_decimal128 FROM test_array_intersect order by id;

-- query 16
USE ${case_db};
SELECT id, array_intersect(array_varchar, ['apple', 'banana', 'cherry']) AS intersect_varchar FROM test_array_intersect order by id;

-- query 17
USE ${case_db};
SELECT id, array_intersect(array_date, [DATE '2025-01-01', DATE '2025-01-08']) AS intersect_date FROM test_array_intersect order by id;

-- query 18
USE ${case_db};
SELECT id, array_intersect(array_datetime, [TIMESTAMP '2025-01-01 12:00:00.000000', TIMESTAMP '2025-01-08 19:00:00.000000']) AS intersect_datetime FROM test_array_intersect order by id;

-- query 19
-- @skip_result_check=true
-- A catalog that cannot hold views cannot answer view enumeration, so
-- DROP DATABASE ... FORCE is refused here rather than silently assuming
-- the namespace holds none. Drop the tables explicitly instead.
USE ${case_db};
DROP TABLE IF EXISTS test_array_intersect;

-- query 20
-- @non_trino=Trino limits the array_intersect hash set to 4 MiB.
-- Trino 484 exceeds its 4 MiB output check. All four values fit the host budget.
SELECT cardinality(array_intersect(a, a)) AS intersect_count
FROM (
    SELECT array_agg(rpad(CAST(x AS VARCHAR), 1048572, 'x') ORDER BY x) AS a
    FROM TABLE(sequence(1, 4)) AS input(x)
) AS t;

-- query 21
SELECT array_intersect(ARRAY[2, 1, NULL], ARRAY[NULL, 1, 2]) AS tied_left_order,
       array_intersect(ARRAY[2, NULL], ARRAY[NULL, 2, 2, 1]) AS longer_right_order,
       array_intersect(ARRAY[CAST('-0.0' AS DOUBLE), CAST('NaN' AS DOUBLE), 0e0],
                       ARRAY[0e0, CAST('NaN' AS DOUBLE)]) AS float_representatives;
