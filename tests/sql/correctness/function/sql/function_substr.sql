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

-- Migrated from dev/test/sql/test_function/T/test_substr
-- Test Objective:
-- 1. Validate SUBSTR/SUBSTRING with extreme BIGINT offsets on empty and nonempty strings.
-- 2. Assert an empty string for out-of-range offsets supplied as literals or columns.
-- 3. Cover calls with an offset alone and with an explicit length.

-- query 1
select SUBSTR('', 9223372036854775807) ;

-- query 2
select SUBSTR('', 9223372036854775807, 465254298) ;

-- query 3
select SUBSTR('', -9223372036854775807, 465254298) ;

-- query 4
select SUBSTR('', 9223372036854775806, 465254298) ;

-- query 5
select SUBSTRING('', 9223372036854775807) ;

-- query 6
select SUBSTRING('', 9223372036854775807, 465254298) ;

-- query 7
select SUBSTRING('', -9223372036854775807, 465254298) ;

-- query 8
select SUBSTRING('', 9223372036854775806, 465254298) ;

-- query 9
-- @skip_result_check=true
CREATE TABLE ${case_db}.t1 (id int, v bigint) WITH (format_version = 3);

-- query 10
-- @skip_result_check=true
USE ${case_db};
insert into t1 values ROW(1, 9223372036854775807), ROW(2, -9223372036854775807), ROW(3, 9223372036854775806);

-- query 11
USE ${case_db};
select SUBSTR('', v) from t1;

-- query 12
USE ${case_db};
select SUBSTR('', v, id) from t1;

-- query 13
USE ${case_db};
select SUBSTR('STARROCKS', v, id) from t1;

-- query 14
USE ${case_db};
select SUBSTRING('', v) from t1;

-- query 15
USE ${case_db};
select SUBSTRING('', v, id) from t1;

-- query 16
USE ${case_db};
select SUBSTRING('STARROCKS', v, id) from t1;

-- query 17
-- @result_contains=TAR
select SUBSTRING('STARROCKS' FROM 2 FOR 3) AS substring_result;

-- query 18
-- @result_contains=ROCKS
select SUBSTRING('STARROCKS' FROM 5) AS substring_result;

-- query 19
select SUBSTRING('' FROM 9223372036854775807);

-- query 20
select SUBSTRING('' FROM -9223372036854775807 FOR 1);

-- query 21
SELECT starts_with('中文abc', '中') AS starts_ok, ends_with('中文abc', 'abc') AS ends_ok,
       starts_with('abc', '') AS empty_prefix, ends_with('abc', 'abcd') AS too_long,
       hamming_distance('猫a𐐀', '猫b中') AS mismatches, levenshtein_distance('kitten', 'sitting') AS edits,
       luhn_check('79927398713') AS valid_digits, luhn_check('') AS empty_digits,
       soundex('Robert猫') AS full_code, soundex('ß') AS expanded, soundex('𐐀') AS filtered;

-- query 22
SELECT levenshtein_distance(rpad('a', 2000, 'a'), rpad('a', 501, 'a')) AS at_limit,
       TRY(levenshtein_distance(rpad('a', 9901, 'a'), rpad('a', 102, 'a'))) AS over_limit,
       TRY(hamming_distance('é', 'é')) AS unequal, TRY(soundex('猫')) AS unmapped,
       IF(false, luhn_check('!'), true) AS skipped;

-- query 23
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT hamming_distance('猫', '中文');

-- query 24
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT levenshtein_distance(rpad('a', 9901, 'a'), rpad('a', 102, 'a'));

-- query 25
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT luhn_check('０');

-- query 26
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT soundex('猫');
