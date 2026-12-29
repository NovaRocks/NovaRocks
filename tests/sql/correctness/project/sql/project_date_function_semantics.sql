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
-- Complete years across a leap-day boundary, in both directions.
SELECT
  date_diff('year', DATE '2024-02-29', DATE '2026-02-28') AS years_diff_v,
  date_diff('year', DATE '2026-02-28', DATE '2024-02-29') AS years_diff_neg_v;

-- query 2
-- @skip_result_check=true
CREATE TABLE ${case_db}.month_end_inputs (
    id INTEGER,
    date_value DATE,
    stamp TIMESTAMP(6)
) WITH (format_version = 3);

-- query 3
-- @skip_result_check=true
INSERT INTO ${case_db}.month_end_inputs VALUES
    (1, DATE '2024-02-09', TIMESTAMP '2024-03-01 00:15:00.123456'),
    (2, DATE '2023-02-09', TIMESTAMP '2023-02-09 14:00:00.000001'),
    (3, NULL, NULL),
    (4, DATE '+5881580-07-11', NULL);

-- query 4
SELECT id,
       last_day_of_month(date_value) AS date_month_end,
       last_day_of_month(stamp) AS timestamp_month_end,
       last_day_of_month(at_timezone(with_timezone(stamp, 'UTC'), '-01:00')) AS local_month_end
FROM ${case_db}.month_end_inputs
WHERE id < 4
ORDER BY id;

-- query 5
SELECT last_day_of_month(NULL) AS bare_null_month_end;

-- query 6
-- @non_trino=Trino fails the whole statement when the DATE or data size overflows; NovaRocks reports a row error.
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT last_day_of_month(date_value)
FROM ${case_db}.month_end_inputs
WHERE id = 4;

-- query 7
-- @expect_trino_error=AMBIGUOUS_FUNCTION_CALL,USER_ERROR
SELECT TIMESTAMP '2024-02-09 00:00:00.123' + NULL;

-- query 8
SELECT TIMESTAMP '2024-02-09 00:00:00.123456' + NULL,
       typeof(TIMESTAMP '2024-02-09 00:00:00.123456' + NULL);

-- query 9
SELECT TIMESTAMP '2024-02-09 00:00:00.123' + INTERVAL '1' DAY,
       typeof(TIMESTAMP '2024-02-09 00:00:00.123' + INTERVAL '1' DAY);

-- query 10
SELECT TIMESTAMP '2024-02-09 00:00:00.123' + INTERVAL '1 00:00:00' DAY TO SECOND,
       typeof(TIMESTAMP '2024-02-09 00:00:00.123' + INTERVAL '1 00:00:00' DAY TO SECOND);

-- query 11
SELECT TIMESTAMP '2024-02-09 00:00:00.123456' + INTERVAL '1' DAY,
       typeof(TIMESTAMP '2024-02-09 00:00:00.123456' + INTERVAL '1' DAY);

-- query 12
SELECT DATE '2024-02-09' + INTERVAL '1' DAY,
       typeof(DATE '2024-02-09' + INTERVAL '1' DAY);

-- query 13
SELECT DATE '2024-01-31' + INTERVAL '1' MONTH,
       typeof(DATE '2024-01-31' + INTERVAL '1' MONTH);

-- query 14
SELECT id, date_value + INTERVAL '1' DAY AS d,
       stamp + INTERVAL '1' SECOND AS ts
FROM ${case_db}.month_end_inputs WHERE id < 4 ORDER BY id;

-- query 15
SELECT id, hour(date_value), minute(date_value), second(date_value)
FROM ${case_db}.month_end_inputs WHERE id < 4 ORDER BY id;

-- query 16
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT date_trunc(1,NULL);

-- query 17
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT date_add(1,1,NULL);

-- query 18
-- @expect_trino_error=AMBIGUOUS_FUNCTION_CALL,USER_ERROR
SELECT date_trunc('day',NULL);

-- query 19
-- @expect_trino_error=AMBIGUOUS_FUNCTION_CALL,USER_ERROR
SELECT date_add('day',1,NULL);

-- query 20
SELECT year(INTERVAL '25' MONTH);

-- query 21
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT EXTRACT(HOUR FROM DATE '2024-01-01');

-- query 22
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT EXTRACT(MINUTE FROM DATE '2024-01-01');

-- query 23
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT EXTRACT(SECOND FROM DATE '2024-01-01');

-- query 24
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT at_timezone(TIMESTAMP '2024-01-01 00:00:00 UTC', INTERVAL '60.001' SECOND);

-- query 25
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT TIMESTAMP '2024-01-01 00:00:00 UTC' AT TIME ZONE INTERVAL '60.001' SECOND;

-- query 26
-- @expect_trino_error=AMBIGUOUS_FUNCTION_CALL,USER_ERROR
SELECT TIME '12:00:00' - NULL;

-- query 27
-- @expect_trino_error=AMBIGUOUS_FUNCTION_CALL,USER_ERROR
SELECT TIMESTAMP '2024-01-01 00:00:00' - NULL;

-- query 28
-- @expect_trino_error=AMBIGUOUS_FUNCTION_CALL,USER_ERROR
SELECT TIME '12:00:00+08:00' - NULL;

-- query 29
-- @expect_trino_error=AMBIGUOUS_FUNCTION_CALL,USER_ERROR
SELECT TIME '12:00:00.000' - NULL;

-- query 30
-- @expect_trino_error=AMBIGUOUS_FUNCTION_CALL,USER_ERROR
SELECT TIME '12:00:00.000+08:00' - NULL;

-- query 31
-- @expect_trino_error=AMBIGUOUS_FUNCTION_CALL,USER_ERROR
SELECT TIME '12:00:00.000000' - NULL;

-- query 32
-- @expect_trino_error=AMBIGUOUS_FUNCTION_CALL,USER_ERROR
SELECT TIME '12:00:00.000000+08:00' - NULL;

-- query 33
SELECT NULL - TIME '12:00:00',
       TIME '12:00:00' - CAST(NULL AS TIME(0)),
       CAST(NULL AS TIME(0)) - TIME '12:00:00',
       TIME '12:00:00' - CAST(NULL AS INTERVAL DAY TO SECOND),
       DATE '2024-01-01' - NULL;

-- query 34
SELECT NULL - TIME '12:00:00+08:00',
       TIME '12:00:00+08:00' - CAST(NULL AS TIME(0) WITH TIME ZONE),
       CAST(NULL AS TIME(0) WITH TIME ZONE) - TIME '12:00:00+08:00',
       TIME '12:00:00+08:00' - CAST(NULL AS INTERVAL DAY TO SECOND);

-- query 35
SELECT NULL - TIME '12:00:00.000',
       TIME '12:00:00.000' - CAST(NULL AS TIME(3)),
       CAST(NULL AS TIME(3)) - TIME '12:00:00.000',
       TIME '12:00:00.000' - CAST(NULL AS INTERVAL DAY TO SECOND);

-- query 36
SELECT NULL - TIME '12:00:00.000+08:00',
       TIME '12:00:00.000+08:00' - CAST(NULL AS TIME(3) WITH TIME ZONE),
       CAST(NULL AS TIME(3) WITH TIME ZONE) - TIME '12:00:00.000+08:00',
       TIME '12:00:00.000+08:00' - CAST(NULL AS INTERVAL DAY TO SECOND);

-- query 37
SELECT NULL - TIME '12:00:00.000000',
       TIME '12:00:00.000000' - CAST(NULL AS TIME(6)),
       CAST(NULL AS TIME(6)) - TIME '12:00:00.000000',
       TIME '12:00:00.000000' - CAST(NULL AS INTERVAL DAY TO SECOND);

-- query 38
SELECT NULL - TIME '12:00:00.000000+08:00',
       TIME '12:00:00.000000+08:00' - CAST(NULL AS TIME(6) WITH TIME ZONE),
       CAST(NULL AS TIME(6) WITH TIME ZONE) - TIME '12:00:00.000000+08:00',
       TIME '12:00:00.000000+08:00' - CAST(NULL AS INTERVAL DAY TO SECOND);

-- query 39
SELECT DATE '+5881580-07-11',
       TRY(DATE '+5881580-07-11'),
       DATE '-5877641-06-23',
       TRY(DATE '-5877641-06-23');

-- query 40
-- @non_trino=Trino fails the whole statement when the DATE or data size overflows; NovaRocks reports a row error.
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT date_trunc('week', DATE '-5877641-06-23');

-- query 41
-- @non_trino=Trino fails the whole statement when the DATE or data size overflows; NovaRocks reports a row error.
SELECT TRY(date_trunc('week', DATE '-5877641-06-23'));

-- query 42
-- @non_trino=Trino fails the whole statement when the DATE or data size overflows; NovaRocks reports a row error.
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT last_day_of_month(DATE '+5881580-07-11');

-- query 43
-- @non_trino=Trino fails the whole statement when the DATE or data size overflows; NovaRocks reports a row error.
SELECT TRY(last_day_of_month(DATE '+5881580-07-11'));

-- query 44
-- @non_trino=Trino fails the whole statement when the DATE or data size overflows; NovaRocks reports a row error.
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT date_add('day', 1, DATE '+5881580-07-11');

-- query 45
-- @non_trino=Trino fails the whole statement when the DATE or data size overflows; NovaRocks reports a row error.
SELECT TRY(date_add('day', 1, DATE '+5881580-07-11'));

-- query 46
-- @non_trino=Trino fails the whole statement when the DATE or data size overflows; NovaRocks reports a row error.
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT date_add('month', 1, DATE '+5881580-07-11');

-- query 47
-- @non_trino=Trino fails the whole statement when the DATE or data size overflows; NovaRocks reports a row error.
SELECT TRY(date_add('month', 1, DATE '+5881580-07-11'));

-- query 48
-- @non_trino=Trino fails the whole statement when the DATE or data size overflows; NovaRocks reports a row error.
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT date_add('year', 1, DATE '+5881580-07-11');

-- query 49
-- @non_trino=Trino fails the whole statement when the DATE or data size overflows; NovaRocks reports a row error.
SELECT TRY(date_add('year', 1, DATE '+5881580-07-11'));

-- query 50
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT CAST(DATE '+5881580-07-11' AS TIMESTAMP(0));

-- query 51
-- @non_trino=Trino fails the whole statement when the DATE or data size overflows; NovaRocks reports a row error.
SELECT TRY(CAST(DATE '+5881580-07-11' AS TIMESTAMP(0)));

-- query 52
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT hour(DATE '+5881580-07-11');

-- query 53
-- @non_trino=Trino fails the whole statement when the DATE or data size overflows; NovaRocks reports a row error.
SELECT TRY(hour(DATE '+5881580-07-11'));

-- query 54
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT minute(DATE '+5881580-07-11');

-- query 55
-- @non_trino=Trino fails the whole statement when the DATE or data size overflows; NovaRocks reports a row error.
SELECT TRY(minute(DATE '+5881580-07-11'));

-- query 56
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT second(DATE '+5881580-07-11');

-- query 57
-- @non_trino=Trino fails the whole statement when the DATE or data size overflows; NovaRocks reports a row error.
SELECT TRY(second(DATE '+5881580-07-11'));

-- query 58
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT CAST(date_value AS TIMESTAMP(0))
FROM ${case_db}.month_end_inputs WHERE id = 4;

-- query 59
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT hour(date_value) FROM ${case_db}.month_end_inputs WHERE id = 4;

-- query 60
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT IF(id = 4, hour(date_value), CAST(-1 AS bigint))
FROM ${case_db}.month_end_inputs ORDER BY id;

-- query 61
-- @non_trino=Trino fails the whole statement when the DATE or data size overflows; NovaRocks reports a row error.
SELECT id, TRY(last_day_of_month(date_value)), TRY(date_add('day', 1, date_value)),
       TRY(CAST(date_value AS TIMESTAMP(0))), TRY(hour(date_value)),
       TRY_CAST(date_value AS TIMESTAMP(9))
FROM ${case_db}.month_end_inputs ORDER BY id;

-- query 62
-- @non_trino=Trino fails the whole statement when the DATE or data size overflows; NovaRocks reports a row error.
SELECT id, IF(id < 4, hour(date_value), CAST(-1 AS bigint)),
       IF(id = 4, TRY(hour(date_value)), CAST(-1 AS bigint))
FROM ${case_db}.month_end_inputs ORDER BY id;

-- query 63
-- @skip_result_check=true
SET SESSION novarocks_disable_optimizer_rules = 'RewriteCalendarPreimage';

-- query 64
-- @non_trino=SQL does not fix the order in which predicates are evaluated.
SELECT TRY(CAST(date_value AS TIMESTAMP(0)) > TIMESTAMP '1995-01-01 12:00:00') AS guarded,
       IF(TRY(CAST(date_value AS TIMESTAMP(0)) > TIMESTAMP '1995-01-01 12:00:00'), 1 / (4 - id), 0) AS chosen
FROM ${case_db}.month_end_inputs WHERE id = 4;

-- query 65
-- @explain_contains=year(date_value)
SELECT id, TRY(year(date_value) = 1995) AS in_year
FROM ${case_db}.month_end_inputs ORDER BY id;

-- query 66
SELECT id,
       year(date_value) = 2024 AS this_year,
       date_trunc('month', date_value) = DATE '2024-02-15' AS impossible,
       NOT (date_trunc('month', date_value) = DATE '2024-02-15') AS possible,
       year(date_value) NOT IN (2024, NULL) AS excluded
FROM ${case_db}.month_end_inputs ORDER BY id;

-- query 67
-- @non_trino=SQL does not fix the order in which predicates are evaluated.
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT id FROM ${case_db}.month_end_inputs
WHERE date_trunc('month', date_trunc('hour', date_value)) = DATE '2024-02-15';

-- query 68
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT id FROM ${case_db}.month_end_inputs
WHERE date_trunc('hour', date_value) IS NULL;

-- query 69
-- @non_trino=Trino fails the whole statement when the DATE or data size overflows; NovaRocks reports a row error.
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT CAST(date_value AS TIMESTAMP(0)) > TIMESTAMP '1995-01-01 12:00:00' AS ordinary
FROM ${case_db}.month_end_inputs WHERE id = 4;

-- query 70
-- @skip_result_check=true
SET SESSION novarocks_disable_optimizer_rules = '';

-- query 71
-- @non_trino=SQL does not fix the order in which predicates are evaluated.
SELECT TRY(CAST(date_value AS TIMESTAMP(0)) > TIMESTAMP '1995-01-01 12:00:00') AS guarded,
       IF(TRY(CAST(date_value AS TIMESTAMP(0)) > TIMESTAMP '1995-01-01 12:00:00'), 1 / (4 - id), 0) AS chosen
FROM ${case_db}.month_end_inputs WHERE id = 4;

-- query 72
-- @explain_not_contains=year(
-- @explain_contains=1995-01-01 <= date_value
-- @explain_contains=date_value < 1996-01-01
SELECT id, TRY(year(date_value) = 1995) AS in_year
FROM ${case_db}.month_end_inputs ORDER BY id;

-- query 73
SELECT id,
       year(date_value) = 2024 AS this_year,
       date_trunc('month', date_value) = DATE '2024-02-15' AS impossible,
       NOT (date_trunc('month', date_value) = DATE '2024-02-15') AS possible,
       year(date_value) NOT IN (2024, NULL) AS excluded
FROM ${case_db}.month_end_inputs ORDER BY id;

-- query 74
-- @non_trino=SQL does not fix the order in which predicates are evaluated.
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT id FROM ${case_db}.month_end_inputs
WHERE date_trunc('month', date_trunc('hour', date_value)) = DATE '2024-02-15';

-- query 75
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT id FROM ${case_db}.month_end_inputs
WHERE date_trunc('hour', date_value) IS NULL;

-- The same comparison can use the date range outside TRY. Its protected
-- occurrence must still evaluate the overflowing midnight cast.

-- query 76
-- @non_trino=NovaRocks evaluates the expression inside TRY as written.
-- @explain_contains=1995-01-02 <= date_value
SELECT CAST(date_value AS TIMESTAMP(0)) > TIMESTAMP '1995-01-01 12:00:00' AS ordinary,
       TRY(CAST(date_value AS TIMESTAMP(0)) > TIMESTAMP '1995-01-01 12:00:00') AS guarded
FROM ${case_db}.month_end_inputs WHERE id = 4;
