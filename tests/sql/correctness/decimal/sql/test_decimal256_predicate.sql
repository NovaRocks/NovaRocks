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

-- Test Objective:
-- 1. Validate equality, >, <, >=, <=, IN, NOT IN, BETWEEN, NOT BETWEEN predicates on decimal(38,15),
--    decimal(38,20), and decimal(38,0) columns.
-- 2. Validate AND/OR predicate combinations (two-condition, three-condition, cross-column, mixed, nested).
-- 3. Validate IS NULL / IS NOT NULL predicates (single column, two columns, three columns, combined with range/equality).
-- 4. Validate NULL handling in aggregate functions (COUNT, SUM, AVG, MIN, MAX) and GROUP BY / HAVING.
-- 5. Validate ORDER BY with NULL values including NULLS FIRST / NULLS LAST.
-- Migrated from dev/test/sql/test_decimal/T/test_decimal256_predicate

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.decimal_test (
    id int,
    big_decimal decimal(38,15),
    huge_decimal decimal(38,20),
    max_decimal decimal(38,0)
) WITH (format_version = 3);

-- Insert test data with strict precision limits
INSERT INTO ${case_db}.decimal_test VALUES
-- id=1: normal values
ROW(1, 123456789012.123456789012345,
    1234567890.12345678901234567890,
    12345678901234),

-- id=2: another set of values
ROW(2, 876543210987.987654321098765,
    8765432109.98765432109876543210,
    87654321098765),

-- id=3: repeating digits
ROW(3, 555555555555.555555555555555,
    5555555555.55555555555555555555,
    55555555555555),

-- id=4: all ones
ROW(4, 111111111111.111111111111111,
    1111111111.11111111111111111111,
    11111111111111),

-- id=5: near maximum values
ROW(5, 999999999999.999999999999999,
    9999999999.99999999999999999999,
    99999999999999),

-- id=6: minimum positive numbers
ROW(6, 0.000000000000001,
    0.00000000000000000001,
    1),

-- id=7: negative numbers
ROW(7, (- (DECIMAL '123456789012.123456789012345')),
    (- (DECIMAL '1234567890.12345678901234567890')),
    -12345678901234),

-- id=8: large negative numbers
ROW(8, (- (DECIMAL '999999999999.999999999999999')),
    (- (DECIMAL '9999999999.99999999999999999999')),
    -99999999999999),

-- id=9: NULL values
ROW(9, NULL, NULL, NULL),

-- id=10: sevens pattern
ROW(10, 777777777777.777777777777777,
     7777777777.77777777777777777777,
     77777777777777);

-- Insert boundary test values for each column
INSERT INTO ${case_db}.decimal_test VALUES
-- id=11: maximum positive values for each column
ROW(11, 999999999999.999999999999999,
     9999999999.99999999999999999999,
     99999999999999),

-- id=12: maximum negative values for each column
ROW(12, (- (DECIMAL '999999999999.999999999999999')),
     (- (DECIMAL '9999999999.99999999999999999999')),
     -99999999999999),

-- id=13: zero values
ROW(13, 0.000000000000000,
     0.00000000000000000000,
     0),

-- id=14: minimum precision positive values
ROW(14, 0.000000000000001,
     0.00000000000000000001,
     1),

-- id=15: minimum precision negative values
ROW(15, (- (DECIMAL '0.000000000000001')),
     (- (DECIMAL '0.00000000000000000001')),
     -1);

-- Use Iceberg-compatible boundary values for the compressed decimal storage schema.
INSERT INTO ${case_db}.decimal_test VALUES
ROW(16, 123456789012.123456789012345,
     1234567890.12345678901234567890,
     12345678901234);

-- Insert various NULL combination test data
INSERT INTO ${case_db}.decimal_test VALUES
-- id=17: only big_decimal is NULL
ROW(17, NULL,
     1234567890.12345678901234567890,
     12345678901234),

-- id=18: only huge_decimal is NULL
ROW(18, 123456789012.123456789012345,
     NULL,
     12345678901234),

-- id=19: only max_decimal is NULL
ROW(19, 123456789012.123456789012345,
     1234567890.12345678901234567890,
     NULL),

-- id=20: big_decimal and huge_decimal are NULL
ROW(20, NULL, NULL,
     12345678901234),

-- id=21: big_decimal and max_decimal are NULL
ROW(21, NULL,
     1234567890.12345678901234567890,
     NULL),

-- id=22: huge_decimal and max_decimal are NULL
ROW(22, 123456789012.123456789012345,
     NULL, NULL),

-- id=23: alternating NULL (columns 1 and 3)
ROW(23, NULL,
     1234567890.12345678901234567890,
     NULL),

-- id=24: alternating NULL (column 2)
ROW(24, 123456789012.123456789012345,
     NULL,
     12345678901234),

-- id=25: all columns NULL except id
ROW(25, NULL, NULL, NULL);

-- query 2
SELECT
    id,
    big_decimal,
    huge_decimal,
    max_decimal
FROM ${case_db}.decimal_test
ORDER BY id;

-- query 3
SELECT
    id,
    TYPEOF(big_decimal) as big_decimal_type,
    TYPEOF(huge_decimal) as huge_decimal_type,
    TYPEOF(max_decimal) as max_decimal_type
FROM ${case_db}.decimal_test
WHERE id = 1
ORDER BY id;

-- query 4
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal = 123456789012.123456789012345 ORDER BY id;

-- query 5
SELECT * FROM ${case_db}.decimal_test WHERE huge_decimal = 1234567890.12345678901234567890 ORDER BY id;

-- query 6
SELECT * FROM ${case_db}.decimal_test WHERE max_decimal = 12345678901234 ORDER BY id;

-- query 7
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal > 500000000000.000000000000000 ORDER BY id;

-- query 8
SELECT * FROM ${case_db}.decimal_test WHERE huge_decimal > 5000000000.00000000000000000000 ORDER BY id;

-- query 9
SELECT * FROM ${case_db}.decimal_test WHERE max_decimal > 50000000000000 ORDER BY id;

-- query 10
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal < 500000000000.000000000000000 ORDER BY id;

-- query 11
SELECT * FROM ${case_db}.decimal_test WHERE huge_decimal < 5000000000.00000000000000000000 ORDER BY id;

-- query 12
SELECT * FROM ${case_db}.decimal_test WHERE max_decimal < 50000000000000 ORDER BY id;

-- query 13
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal IN (
    123456789012.123456789012345,
    876543210987.987654321098765
) ORDER BY id;

-- query 14
SELECT * FROM ${case_db}.decimal_test WHERE huge_decimal IN (
    1234567890.12345678901234567890,
    8765432109.98765432109876543210
) ORDER BY id;

-- query 15
SELECT * FROM ${case_db}.decimal_test WHERE max_decimal IN (
    12345678901234,
    87654321098765
) ORDER BY id;

-- query 16
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal NOT IN (
    123456789012.123456789012345,
    876543210987.987654321098765
) ORDER BY id;

-- query 17
SELECT * FROM ${case_db}.decimal_test WHERE huge_decimal NOT IN (
    1234567890.12345678901234567890,
    8765432109.98765432109876543210
) ORDER BY id;

-- query 18
SELECT * FROM ${case_db}.decimal_test WHERE max_decimal NOT IN (
    12345678901234,
    87654321098765
) ORDER BY id;

-- query 19
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal BETWEEN
    100000000000.000000000000000 AND
    900000000000.000000000000000 ORDER BY id;

-- query 20
SELECT * FROM ${case_db}.decimal_test WHERE huge_decimal BETWEEN
    1000000000.00000000000000000000 AND
    9000000000.00000000000000000000 ORDER BY id;

-- query 21
SELECT * FROM ${case_db}.decimal_test WHERE max_decimal BETWEEN
    10000000000000 AND
    90000000000000 ORDER BY id;

-- query 22
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal NOT BETWEEN
    100000000000.000000000000000 AND
    900000000000.000000000000000 ORDER BY id;

-- query 23
SELECT * FROM ${case_db}.decimal_test WHERE huge_decimal NOT BETWEEN
    1000000000.00000000000000000000 AND
    9000000000.00000000000000000000 ORDER BY id;

-- query 24
SELECT * FROM ${case_db}.decimal_test WHERE max_decimal NOT BETWEEN
    10000000000000 AND
    90000000000000 ORDER BY id;

-- query 25
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal >= 123456789012.123456789012345 ORDER BY id;

-- query 26
SELECT * FROM ${case_db}.decimal_test WHERE huge_decimal >= 1234567890.12345678901234567890 ORDER BY id;

-- query 27
SELECT * FROM ${case_db}.decimal_test WHERE max_decimal >= 12345678901234 ORDER BY id;

-- query 28
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal >= 999999999999.999999999999999 ORDER BY id;

-- query 29
SELECT * FROM ${case_db}.decimal_test WHERE huge_decimal >= 9999999999.99999999999999999999 ORDER BY id;

-- query 30
SELECT * FROM ${case_db}.decimal_test WHERE max_decimal >= 99999999999999 ORDER BY id;

-- query 31
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal >= 0.000000000000000 ORDER BY id;

-- query 32
SELECT * FROM ${case_db}.decimal_test WHERE huge_decimal >= 0.00000000000000000000 ORDER BY id;

-- query 33
SELECT * FROM ${case_db}.decimal_test WHERE max_decimal >= 0 ORDER BY id;

-- query 34
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal >= -DECIMAL '500000000000.000000000000000' ORDER BY id;

-- query 35
SELECT * FROM ${case_db}.decimal_test WHERE huge_decimal >= -DECIMAL '5000000000.00000000000000000000' ORDER BY id;

-- query 36
SELECT * FROM ${case_db}.decimal_test WHERE max_decimal >= -50000000000000 ORDER BY id;

-- query 37
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal >= 0.000000000000001 ORDER BY id;

-- query 38
SELECT * FROM ${case_db}.decimal_test WHERE huge_decimal >= 0.00000000000000000001 ORDER BY id;

-- query 39
SELECT * FROM ${case_db}.decimal_test WHERE max_decimal >= 1 ORDER BY id;

-- query 40
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal <= 876543210987.987654321098765 ORDER BY id;

-- query 41
SELECT * FROM ${case_db}.decimal_test WHERE huge_decimal <= 8765432109.98765432109876543210 ORDER BY id;

-- query 42
SELECT * FROM ${case_db}.decimal_test WHERE max_decimal <= 87654321098765 ORDER BY id;

-- query 43
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal <= 999999999999.999999999999999 ORDER BY id;

-- query 44
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal <= 0.000000000000000 ORDER BY id;

-- query 45
SELECT * FROM ${case_db}.decimal_test WHERE huge_decimal <= 0.00000000000000000000 ORDER BY id;

-- query 46
SELECT * FROM ${case_db}.decimal_test WHERE max_decimal <= 0 ORDER BY id;

-- query 47
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal <= -DECIMAL '100000000000.000000000000000' ORDER BY id;

-- query 48
SELECT * FROM ${case_db}.decimal_test WHERE huge_decimal <= -DECIMAL '1000000000.00000000000000000000' ORDER BY id;

-- query 49
SELECT * FROM ${case_db}.decimal_test WHERE max_decimal <= -10000000000000 ORDER BY id;

-- query 50
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal <= 500000000000.000000000000000 ORDER BY id;

-- query 51
SELECT * FROM ${case_db}.decimal_test WHERE huge_decimal <= 5000000000.00000000000000000000 ORDER BY id;

-- query 52
SELECT * FROM ${case_db}.decimal_test WHERE max_decimal <= 50000000000000 ORDER BY id;

-- query 53
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal >= 100000000000.000000000000000
    AND big_decimal <= 900000000000.000000000000000 ORDER BY id;

-- query 54
SELECT * FROM ${case_db}.decimal_test WHERE huge_decimal >= 1000000000.00000000000000000000
    AND huge_decimal <= 9000000000.00000000000000000000 ORDER BY id;

-- query 55
SELECT * FROM ${case_db}.decimal_test WHERE max_decimal >= 10000000000000
    AND max_decimal <= 90000000000000 ORDER BY id;

-- query 56
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal >= 100000000000.000000000000000 AND huge_decimal <= 9000000000.00000000000000000000 ORDER BY id;

-- query 57
SELECT * FROM ${case_db}.decimal_test WHERE huge_decimal >= 1000000000.00000000000000000000 AND max_decimal <= 90000000000000 ORDER BY id;

-- query 58
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal >= 0.000000000000000 AND max_decimal >= 0 ORDER BY id;

-- query 59
SELECT * FROM ${case_db}.decimal_test WHERE
    big_decimal >= 100000000000.000000000000000 AND
    huge_decimal >= 1000000000.00000000000000000000 AND
    max_decimal >= 10000000000000 ORDER BY id;

-- query 60
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal > 100000000000.000000000000000 AND huge_decimal <= 9000000000.00000000000000000000 ORDER BY id;

-- query 61
SELECT * FROM ${case_db}.decimal_test WHERE huge_decimal >= 1000000000.00000000000000000000 AND max_decimal < 90000000000000 ORDER BY id;

-- query 62
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal < 900000000000.000000000000000 AND max_decimal >= 10000000000000 ORDER BY id;

-- query 63
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal IS NOT NULL AND huge_decimal IS NOT NULL AND max_decimal IS NOT NULL ORDER BY id;

-- query 64
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal <= 100000000000.000000000000000
    OR big_decimal >= 900000000000.000000000000000 ORDER BY id;

-- query 65
SELECT * FROM ${case_db}.decimal_test WHERE huge_decimal <= 1000000000.00000000000000000000
    OR huge_decimal >= 9000000000.00000000000000000000 ORDER BY id;

-- query 66
SELECT * FROM ${case_db}.decimal_test WHERE max_decimal <= 10000000000000
    OR max_decimal >= 90000000000000 ORDER BY id;

-- query 67
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal >= 900000000000.000000000000000 OR huge_decimal <= 1000000000.00000000000000000000 ORDER BY id;

-- query 68
SELECT * FROM ${case_db}.decimal_test WHERE huge_decimal <= 1000000000.00000000000000000000 OR max_decimal >= 90000000000000 ORDER BY id;

-- query 69
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal <= 0.000000000000000 OR max_decimal >= 90000000000000 ORDER BY id;

-- query 70
SELECT * FROM ${case_db}.decimal_test WHERE
    big_decimal <= 100000000000.000000000000000 OR
    huge_decimal <= 1000000000.00000000000000000000 OR
    max_decimal <= 10000000000000 ORDER BY id;

-- query 71
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal < 100000000000.000000000000000 OR huge_decimal >= 9000000000.00000000000000000000 ORDER BY id;

-- query 72
SELECT * FROM ${case_db}.decimal_test WHERE huge_decimal <= 1000000000.00000000000000000000 OR max_decimal > 90000000000000 ORDER BY id;

-- query 73
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal > 900000000000.000000000000000 OR max_decimal < 10000000000000 ORDER BY id;

-- query 74
SELECT * FROM ${case_db}.decimal_test WHERE
    big_decimal = 999999999999.999999999999999 OR
    big_decimal = -DECIMAL '999999999999.999999999999999' OR
    big_decimal = 0.000000000000000 ORDER BY id;

-- query 75
SELECT * FROM ${case_db}.decimal_test WHERE
    huge_decimal = 9999999999.99999999999999999999 OR
    huge_decimal = -DECIMAL '9999999999.99999999999999999999' OR
    huge_decimal = 0.00000000000000000000 ORDER BY id;

-- query 76
SELECT * FROM ${case_db}.decimal_test WHERE
    max_decimal = 99999999999999 OR
    max_decimal = -99999999999999 OR
    max_decimal = 0 ORDER BY id;

-- query 77
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal IS NULL OR huge_decimal IS NULL OR max_decimal IS NULL ORDER BY id;

-- query 78
SELECT * FROM ${case_db}.decimal_test WHERE
    (big_decimal >= 100000000000.000000000000000 OR huge_decimal <= 1000000000.00000000000000000000) AND
    max_decimal >= 10000000000000 ORDER BY id;

-- query 79
SELECT * FROM ${case_db}.decimal_test WHERE
    ((big_decimal >= 500000000000.000000000000000 OR big_decimal <= 100000000000.000000000000000) AND
     (huge_decimal >= 5000000000.00000000000000000000)) OR
    max_decimal = 0 ORDER BY id;

-- query 80
SELECT * FROM ${case_db}.decimal_test WHERE
    (big_decimal BETWEEN 100000000000.000000000000000 AND 900000000000.000000000000000 AND
     (huge_decimal >= 5000000000.00000000000000000000 OR huge_decimal <= 1000000000.00000000000000000000)) OR
    (max_decimal >= 80000000000000 AND
     big_decimal BETWEEN 100000000000.000000000000000 AND 900000000000.000000000000000) ORDER BY id;

-- query 81
SELECT * FROM ${case_db}.decimal_test WHERE
    (big_decimal >= 0.000000000000000 AND huge_decimal >= 0.00000000000000000000 AND max_decimal >= 0) OR
    (big_decimal <= 0.000000000000000 AND huge_decimal <= 0.00000000000000000000 AND max_decimal <= 0) ORDER BY id;

-- query 82
SELECT * FROM ${case_db}.decimal_test WHERE
    (big_decimal >= 0.000000000000000 OR huge_decimal >= 0.00000000000000000000) AND
    (max_decimal >= 0 OR max_decimal <= -10000000000000) ORDER BY id;

-- query 83
SELECT COUNT(*) FROM ${case_db}.decimal_test WHERE
    big_decimal >= 100000000000.000000000000000 OR
    huge_decimal >= 1000000000.00000000000000000000 OR
    max_decimal >= 10000000000000;

-- query 84
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal IS NULL ORDER BY id;

-- query 85
SELECT * FROM ${case_db}.decimal_test WHERE huge_decimal IS NULL ORDER BY id;

-- query 86
SELECT * FROM ${case_db}.decimal_test WHERE max_decimal IS NULL ORDER BY id;

-- query 87
SELECT COUNT(*) as null_big_decimal_count FROM ${case_db}.decimal_test WHERE big_decimal IS NULL;

-- query 88
SELECT COUNT(*) as null_huge_decimal_count FROM ${case_db}.decimal_test WHERE huge_decimal IS NULL;

-- query 89
SELECT COUNT(*) as null_max_decimal_count FROM ${case_db}.decimal_test WHERE max_decimal IS NULL;

-- query 90
SELECT
    SUM(CASE WHEN big_decimal IS NULL THEN 1 ELSE 0 END) as big_decimal_nulls,
    SUM(CASE WHEN huge_decimal IS NULL THEN 1 ELSE 0 END) as huge_decimal_nulls,
    SUM(CASE WHEN max_decimal IS NULL THEN 1 ELSE 0 END) as max_decimal_nulls
FROM ${case_db}.decimal_test;

-- query 91
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal IS NOT NULL ORDER BY id;

-- query 92
SELECT * FROM ${case_db}.decimal_test WHERE huge_decimal IS NOT NULL ORDER BY id;

-- query 93
SELECT * FROM ${case_db}.decimal_test WHERE max_decimal IS NOT NULL ORDER BY id;

-- query 94
SELECT COUNT(*) as not_null_big_decimal_count FROM ${case_db}.decimal_test WHERE big_decimal IS NOT NULL;

-- query 95
SELECT COUNT(*) as not_null_huge_decimal_count FROM ${case_db}.decimal_test WHERE huge_decimal IS NOT NULL;

-- query 96
SELECT COUNT(*) as not_null_max_decimal_count FROM ${case_db}.decimal_test WHERE max_decimal IS NOT NULL;

-- query 97
SELECT
    SUM(CASE WHEN big_decimal IS NOT NULL THEN 1 ELSE 0 END) as big_decimal_not_nulls,
    SUM(CASE WHEN huge_decimal IS NOT NULL THEN 1 ELSE 0 END) as huge_decimal_not_nulls,
    SUM(CASE WHEN max_decimal IS NOT NULL THEN 1 ELSE 0 END) as max_decimal_not_nulls
FROM ${case_db}.decimal_test;

-- query 98
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal IS NULL AND huge_decimal IS NULL ORDER BY id;

-- query 99
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal IS NULL AND max_decimal IS NULL ORDER BY id;

-- query 100
SELECT * FROM ${case_db}.decimal_test WHERE huge_decimal IS NULL AND max_decimal IS NULL ORDER BY id;

-- query 101
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal IS NULL OR huge_decimal IS NULL ORDER BY id;

-- query 102
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal IS NULL OR max_decimal IS NULL ORDER BY id;

-- query 103
SELECT * FROM ${case_db}.decimal_test WHERE huge_decimal IS NULL OR max_decimal IS NULL ORDER BY id;

-- query 104
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal IS NULL AND huge_decimal IS NULL AND max_decimal IS NULL ORDER BY id;

-- query 105
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal IS NULL OR huge_decimal IS NULL OR max_decimal IS NULL ORDER BY id;

-- query 106
SELECT * FROM ${case_db}.decimal_test WHERE
    big_decimal IS NULL AND
    huge_decimal IS NULL AND
    max_decimal IS NULL ORDER BY id;

-- query 107
SELECT * FROM ${case_db}.decimal_test WHERE
    big_decimal IS NULL OR
    huge_decimal IS NULL OR
    max_decimal IS NULL ORDER BY id;

-- query 108
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal IS NOT NULL AND huge_decimal IS NOT NULL ORDER BY id;

-- query 109
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal IS NOT NULL AND max_decimal IS NOT NULL ORDER BY id;

-- query 110
SELECT * FROM ${case_db}.decimal_test WHERE huge_decimal IS NOT NULL AND max_decimal IS NOT NULL ORDER BY id;

-- query 111
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal IS NOT NULL OR huge_decimal IS NOT NULL ORDER BY id;

-- query 112
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal IS NOT NULL OR max_decimal IS NOT NULL ORDER BY id;

-- query 113
SELECT * FROM ${case_db}.decimal_test WHERE huge_decimal IS NOT NULL OR max_decimal IS NOT NULL ORDER BY id;

-- query 114
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal IS NOT NULL AND huge_decimal IS NOT NULL AND max_decimal IS NOT NULL ORDER BY id;

-- query 115
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal IS NOT NULL OR huge_decimal IS NOT NULL OR max_decimal IS NOT NULL ORDER BY id;

-- query 116
SELECT * FROM ${case_db}.decimal_test WHERE
    (big_decimal IS NULL AND huge_decimal IS NOT NULL) OR
    (max_decimal IS NOT NULL AND big_decimal IS NULL) ORDER BY id;

-- query 117
SELECT * FROM ${case_db}.decimal_test WHERE
    (huge_decimal IS NULL OR max_decimal IS NULL) AND
    (big_decimal IS NOT NULL) ORDER BY id;

-- query 118
SELECT * FROM ${case_db}.decimal_test WHERE
    big_decimal IS NULL AND
    huge_decimal IS NOT NULL AND
    max_decimal IS NULL ORDER BY id;

-- query 119
SELECT * FROM ${case_db}.decimal_test WHERE
    big_decimal IS NOT NULL AND
    huge_decimal IS NULL AND
    max_decimal IS NOT NULL ORDER BY id;

-- query 120
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal IS NULL OR big_decimal = 123456789012.123456789012345 ORDER BY id;

-- query 121
SELECT * FROM ${case_db}.decimal_test WHERE huge_decimal IS NULL OR huge_decimal = 1234567890.12345678901234567890 ORDER BY id;

-- query 122
SELECT * FROM ${case_db}.decimal_test WHERE max_decimal IS NULL OR max_decimal = 12345678901234 ORDER BY id;

-- query 123
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal IS NULL OR (big_decimal >= 100000000000.000000000000000 AND big_decimal <= 900000000000.000000000000000) ORDER BY id;

-- query 124
SELECT * FROM ${case_db}.decimal_test WHERE huge_decimal IS NULL OR (huge_decimal >= 1000000000.00000000000000000000 AND huge_decimal <= 9000000000.00000000000000000000) ORDER BY id;

-- query 125
SELECT * FROM ${case_db}.decimal_test WHERE max_decimal IS NULL OR max_decimal >= 50000000000000 ORDER BY id;

-- query 126
SELECT * FROM ${case_db}.decimal_test WHERE big_decimal IS NOT NULL AND big_decimal >= 500000000000.000000000000000 ORDER BY id;

-- query 127
SELECT * FROM ${case_db}.decimal_test WHERE huge_decimal IS NOT NULL AND huge_decimal <= 5000000000.00000000000000000000 ORDER BY id;

-- query 128
SELECT * FROM ${case_db}.decimal_test WHERE max_decimal IS NOT NULL AND max_decimal BETWEEN 10000000000000 AND 90000000000000 ORDER BY id;

-- query 129
SELECT * FROM ${case_db}.decimal_test WHERE
    (big_decimal IS NULL OR big_decimal >= 500000000000.000000000000000) AND
    (huge_decimal IS NOT NULL AND huge_decimal <= 5000000000.00000000000000000000) ORDER BY id;

-- query 130
SELECT * FROM ${case_db}.decimal_test WHERE
    (max_decimal IS NULL OR max_decimal >= 50000000000000) AND
    (big_decimal IS NOT NULL OR huge_decimal IS NULL) ORDER BY id;

-- query 131
SELECT * FROM ${case_db}.decimal_test WHERE
    big_decimal IS NULL OR
    big_decimal IN (
        123456789012.123456789012345,
        876543210987.987654321098765
    ) ORDER BY id;

-- query 132
SELECT * FROM ${case_db}.decimal_test WHERE
    huge_decimal IS NULL OR
    huge_decimal IN (
        1234567890.12345678901234567890,
        8765432109.98765432109876543210
    ) ORDER BY id;

-- query 133
SELECT * FROM ${case_db}.decimal_test WHERE
    max_decimal IS NULL OR
    max_decimal IN (
        12345678901234,
        87654321098765
    ) ORDER BY id;

-- query 134
SELECT COUNT(*) as total_rows FROM ${case_db}.decimal_test;

-- query 135
SELECT COUNT(big_decimal) as non_null_big_decimal FROM ${case_db}.decimal_test;

-- query 136
SELECT COUNT(huge_decimal) as non_null_huge_decimal FROM ${case_db}.decimal_test;

-- query 137
SELECT COUNT(max_decimal) as non_null_max_decimal FROM ${case_db}.decimal_test;

-- query 138
SELECT SUM(big_decimal) as sum_big_decimal FROM ${case_db}.decimal_test;

-- query 139
SELECT SUM(huge_decimal) as sum_huge_decimal FROM ${case_db}.decimal_test;

-- query 140
SELECT SUM(max_decimal) as sum_max_decimal FROM ${case_db}.decimal_test;

-- query 141
SELECT AVG(big_decimal) as avg_big_decimal FROM ${case_db}.decimal_test;

-- query 142
SELECT AVG(huge_decimal) as avg_huge_decimal FROM ${case_db}.decimal_test;

-- query 143
SELECT AVG(max_decimal) as avg_max_decimal FROM ${case_db}.decimal_test;

-- query 144
SELECT
    MIN(big_decimal) as min_big_decimal, MAX(big_decimal) as max_big_decimal,
    MIN(huge_decimal) as min_huge_decimal, MAX(huge_decimal) as max_huge_decimal,
    MIN(max_decimal) as min_max_decimal, MAX(max_decimal) as max_max_decimal
FROM ${case_db}.decimal_test;

-- query 145
SELECT
    CASE WHEN big_decimal IS NULL THEN 'NULL' ELSE 'NOT NULL' END as big_decimal_status,
    COUNT(*) as count
FROM ${case_db}.decimal_test
GROUP BY CASE WHEN big_decimal IS NULL THEN 'NULL' ELSE 'NOT NULL' END
ORDER BY big_decimal_status;

-- query 146
SELECT
    CASE WHEN huge_decimal IS NULL THEN 'NULL' ELSE 'NOT NULL' END as huge_decimal_status,
    COUNT(*) as count
FROM ${case_db}.decimal_test
GROUP BY CASE WHEN huge_decimal IS NULL THEN 'NULL' ELSE 'NOT NULL' END
ORDER BY huge_decimal_status;

-- query 147
SELECT
    CASE WHEN max_decimal IS NULL THEN 'NULL' ELSE 'NOT NULL' END as max_decimal_status,
    COUNT(*) as count
FROM ${case_db}.decimal_test
GROUP BY CASE WHEN max_decimal IS NULL THEN 'NULL' ELSE 'NOT NULL' END
ORDER BY max_decimal_status;

-- query 148
SELECT
    CASE WHEN big_decimal IS NULL THEN 'NULL' ELSE 'NOT NULL' END as big_decimal_status,
    CASE WHEN huge_decimal IS NULL THEN 'NULL' ELSE 'NOT NULL' END as huge_decimal_status,
    COUNT(*) as count
FROM ${case_db}.decimal_test
GROUP BY
    CASE WHEN big_decimal IS NULL THEN 'NULL' ELSE 'NOT NULL' END,
    CASE WHEN huge_decimal IS NULL THEN 'NULL' ELSE 'NOT NULL' END
ORDER BY big_decimal_status, huge_decimal_status;

-- query 149
SELECT
    CASE WHEN big_decimal IS NULL THEN 'NULL' ELSE 'NOT NULL' END as big_decimal_status,
    CASE WHEN max_decimal IS NULL THEN 'NULL' ELSE 'NOT NULL' END as max_decimal_status,
    COUNT(*) as count
FROM ${case_db}.decimal_test
GROUP BY
    CASE WHEN big_decimal IS NULL THEN 'NULL' ELSE 'NOT NULL' END,
    CASE WHEN max_decimal IS NULL THEN 'NULL' ELSE 'NOT NULL' END
ORDER BY big_decimal_status, max_decimal_status;

-- query 150
SELECT
    CASE WHEN big_decimal IS NULL THEN 'NULL' ELSE 'NOT NULL' END as big_decimal_status,
    CASE WHEN huge_decimal IS NULL THEN 'NULL' ELSE 'NOT NULL' END as huge_decimal_status,
    CASE WHEN max_decimal IS NULL THEN 'NULL' ELSE 'NOT NULL' END as max_decimal_status,
    COUNT(*) as count
FROM ${case_db}.decimal_test
GROUP BY
    CASE WHEN big_decimal IS NULL THEN 'NULL' ELSE 'NOT NULL' END,
    CASE WHEN huge_decimal IS NULL THEN 'NULL' ELSE 'NOT NULL' END,
    CASE WHEN max_decimal IS NULL THEN 'NULL' ELSE 'NOT NULL' END
ORDER BY big_decimal_status, huge_decimal_status, max_decimal_status;

-- query 151
SELECT
    CASE WHEN big_decimal IS NULL THEN 'NULL' ELSE 'NOT NULL' END as big_decimal_status,
    COUNT(*) as count
FROM ${case_db}.decimal_test
GROUP BY CASE WHEN big_decimal IS NULL THEN 'NULL' ELSE 'NOT NULL' END
HAVING COUNT(*) > 1
ORDER BY big_decimal_status;

-- query 152
SELECT
    CASE WHEN huge_decimal IS NULL THEN 'NULL' ELSE 'NOT NULL' END as huge_decimal_status,
    COUNT(*) as count
FROM ${case_db}.decimal_test
GROUP BY CASE WHEN huge_decimal IS NULL THEN 'NULL' ELSE 'NOT NULL' END
HAVING COUNT(*) > 2
ORDER BY huge_decimal_status;

-- query 153
SELECT * FROM ${case_db}.decimal_test ORDER BY big_decimal, id;

-- query 154
SELECT * FROM ${case_db}.decimal_test ORDER BY big_decimal DESC, id;

-- query 155
SELECT * FROM ${case_db}.decimal_test ORDER BY huge_decimal, id;

-- query 156
SELECT * FROM ${case_db}.decimal_test ORDER BY huge_decimal DESC, id;

-- query 157
SELECT * FROM ${case_db}.decimal_test ORDER BY max_decimal, id;

-- query 158
SELECT * FROM ${case_db}.decimal_test ORDER BY max_decimal DESC, id;

-- query 159
SELECT * FROM ${case_db}.decimal_test ORDER BY big_decimal, huge_decimal, id;

-- query 160
SELECT * FROM ${case_db}.decimal_test ORDER BY big_decimal DESC, huge_decimal DESC, id;

-- query 161
SELECT * FROM ${case_db}.decimal_test ORDER BY huge_decimal, max_decimal, id;

-- query 162
SELECT * FROM ${case_db}.decimal_test ORDER BY huge_decimal DESC, max_decimal DESC, id;

-- query 163
SELECT * FROM ${case_db}.decimal_test ORDER BY big_decimal, huge_decimal, max_decimal, id;

-- query 164
SELECT * FROM ${case_db}.decimal_test ORDER BY big_decimal DESC, huge_decimal DESC, max_decimal DESC, id;

-- query 165
SELECT * FROM ${case_db}.decimal_test ORDER BY big_decimal NULLS FIRST, id;

-- query 166
SELECT * FROM ${case_db}.decimal_test ORDER BY big_decimal NULLS LAST, id;

-- query 167
SELECT * FROM ${case_db}.decimal_test ORDER BY huge_decimal NULLS FIRST, id;

-- query 168
SELECT * FROM ${case_db}.decimal_test ORDER BY huge_decimal NULLS LAST, id;

-- query 169
SELECT * FROM ${case_db}.decimal_test ORDER BY max_decimal NULLS FIRST, id;

-- query 170
SELECT * FROM ${case_db}.decimal_test ORDER BY max_decimal NULLS LAST, id;

-- query 171
SELECT * FROM ${case_db}.decimal_test ORDER BY big_decimal NULLS FIRST, huge_decimal NULLS LAST, id;

-- query 172
SELECT * FROM ${case_db}.decimal_test ORDER BY big_decimal NULLS LAST, huge_decimal NULLS FIRST, id;

-- query 173
SELECT * FROM ${case_db}.decimal_test ORDER BY big_decimal DESC NULLS FIRST, huge_decimal ASC NULLS LAST, id;
