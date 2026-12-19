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
SELECT
    typeof(TIMESTAMP '2023-03-07 11:22:33.1234567'),
    typeof(TIMESTAMP '2023-03-07 11:22:33.123 UTC'),
    typeof(TIME '11:22:33.1234567 +05:30');

-- query 2
-- @skip_result_check=true
CREATE TABLE ${case_db}.temporal_typeof_input (
    local_value TIMESTAMP(6),
    zoned_value TIMESTAMP(6) WITH TIME ZONE
) WITH (format_version = 3);
INSERT INTO ${case_db}.temporal_typeof_input VALUES ROW(
    TIMESTAMP '2023-03-07 11:22:33.123456',
    TIMESTAMP '2023-03-07 11:22:33.123456 UTC'
);

-- query 3
SELECT typeof(local_value) AS local_type, typeof(zoned_value) AS zoned_type
FROM ${case_db}.temporal_typeof_input;

-- query 4
SELECT with_timezone(NULL, 'UTC'),
       typeof(with_timezone(NULL, 'UTC')),
       typeof(with_timezone(DATE '2024-01-01', 'UTC')),
       typeof(with_timezone(CAST(NULL AS TIMESTAMP(0)), 'UTC'));

-- query 5
SELECT at_timezone(NULL, 'UTC'),
       at_timezone(NULL, INTERVAL '1' HOUR),
       at_timezone(CAST(NULL AS TIMESTAMP(0) WITH TIME ZONE), INTERVAL '1' HOUR),
       CAST(NULL AS TIMESTAMP(0) WITH TIME ZONE) AT TIME ZONE INTERVAL '1' HOUR;

-- query 6
SELECT at_timezone(TIMESTAMP '2024-01-01 00:00:00 UTC', INTERVAL '1' HOUR),
       TIMESTAMP '2024-01-01 00:00:00 UTC' AT TIME ZONE INTERVAL '1' HOUR;

-- query 7
SELECT date_diff('day', TIMESTAMP '2024-01-01 00:00:00', NULL),
       date_diff('day', NULL, TIMESTAMP '2024-01-01 00:00:00'),
       date_diff('day', NULL, NULL),
       date_diff('hour', TIME '12:00:00', NULL), date_diff('hour', NULL, TIME '12:00:00'),
       date_diff('hour', TIME '12:00:00+08:00', NULL), date_diff('hour', NULL, TIME '12:00:00+08:00'),
       date_diff('hour', CAST(NULL AS TIME(0)), TIME '12:00:00'),
       date_diff('hour', CAST(NULL AS TIME(0) WITH TIME ZONE), TIME '12:00:00+08:00');

-- query 8
SELECT to_unixtime(NULL), to_unixtime(CAST(NULL AS TIMESTAMP(0) WITH TIME ZONE)),
       date_format(NULL, '%Y'), date_format(CAST(NULL AS TIMESTAMP(0)), '%Y'),
       date_parse(NULL, '%Y'), date_parse(CAST(NULL AS VARCHAR(1)), '%Y');

-- query 9
SELECT current_timezone(), timezone(TIME '00:00:00+00:00'), timezone(TIMESTAMP '2021-01-01 00:00:00 UTC'),
       timezone_hour(TIME '12:00:00-03:30'), timezone_minute(TIME '12:00:00-03:30'),
       year_of_week(DATE '2021-01-01'), yow(DATE '2021-01-01'),
       year_of_week(TIMESTAMP '2021-01-04 00:30:00'), yow(TIMESTAMP '2021-01-04 00:30:00');

-- query 10
SELECT millisecond(TIME '23:59:59.123456789123'), millisecond(TIME '23:59:59.123456789123-00:30'),
       millisecond(TIMESTAMP '1969-12-31 23:59:59.999999999999'),
       millisecond(INTERVAL '-1.123' SECOND), to_milliseconds(INTERVAL '-1.123' SECOND),
       millisecond(INTERVAL '-0.000999999999' SECOND(1,12)),
       to_milliseconds(INTERVAL '-0.000999999999' SECOND(1,12));

-- query 11
SELECT typeof(parse_duration('42.8ms')), to_milliseconds(parse_duration('1Dms')),
       TRY(parse_duration('1Dms ')), to_milliseconds(parse_duration('0.49999999999999994ms')),
       human_readable_seconds(DOUBLE '0.49999999999999994'), human_readable_seconds(-0.5),
       human_readable_seconds(3661), human_readable_seconds(1e100);

-- query 12
-- @skip_result_check=true
CREATE TABLE ${case_db}.event_times (event_epoch BIGINT, region VARCHAR, elapsed VARCHAR) WITH (format_version = 3);
INSERT INTO ${case_db}.event_times VALUES
    (-2208988800, 'Africa/Accra', '42.8ms'),
    (1704067200, 'America/St_Johns', '1e3ms');
INSERT INTO ${case_db}.event_times VALUES
    (1719792000, 'America/St_Johns', '0x1.8p1ms'),
    (1609716600, 'Asia/Tokyo', '7fortnights');

-- query 13
-- @statement_stats=processedRows>0,internalNetworkInputBytes>0
SELECT timezone(t) AS region_name, timezone_hour(t) AS hh, timezone_minute(t) AS mm,
       year_of_week(t) AS week_year, yow(t) AS alias_year,
       sum(TRY(to_milliseconds(parse_duration(elapsed)))) AS ms
FROM (SELECT from_unixtime(event_epoch, region) AS t, elapsed FROM ${case_db}.event_times) v
GROUP BY 1, 2, 3, 4, 5
ORDER BY 1, 2;

-- query 14
SELECT millisecond(local_value), millisecond(zoned_value),
       IF(false, to_milliseconds(parse_duration('bad')), BIGINT '43'),
       TRY(parse_duration('9223372036855s')), millisecond(NULL), timezone(NULL), year_of_week(NULL)
FROM ${case_db}.temporal_typeof_input;

-- query 15
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT parse_duration('7fortnights');

-- query 16
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT parse_duration('9223372036855s');

-- query 17
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT parse_duration('99999999999999999999999999d');

-- query 18
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT human_readable_seconds(DOUBLE 'NaN');

-- query 19
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT to_milliseconds(INTERVAL '1' MONTH);
