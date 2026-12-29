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

-- Migrated from dev/test/sql/test_datetime/T/test_to_datetime
-- Epoch conversions at a fixed +08:00 offset, including exact microseconds
-- and the explicit scale selection required by the migrated caller.

-- query 1
-- @skip_result_check=true

-- query 2
-- @skip_result_check=true

-- query 3

-- query 4
SELECT CAST(from_unixtime(DOUBLE '1598306400', '+08:00') AS TIMESTAMP(6));

-- query 5
SELECT to_unixtime(from_unixtime(DOUBLE '1598306400', '+08:00'));

-- query 6
SELECT CAST(from_unixtime(DOUBLE '1598306400.123', '+08:00') AS TIMESTAMP(6));

-- query 7
SELECT TIMESTAMP '1970-01-01 08:00:00.000000'
       + BIGINT '1598306400123456' * INTERVAL '0.000001' SECOND(13, 6);

-- query 8
SELECT CAST(from_unixtime(DOUBLE '0', '+08:00') AS TIMESTAMP(6));

-- query 9
SELECT CAST(from_unixtime(DOUBLE '253402243199', '+08:00') AS TIMESTAMP(6));

-- query 10
SELECT CASE WHEN 10 IN (0, 3, 6) THEN CAST(from_unixtime(DOUBLE '1598306400', '+08:00') AS TIMESTAMP(6)) END;

-- query 11
SELECT CASE WHEN CAST(NULL AS INTEGER) IN (0, 3, 6) THEN CAST(from_unixtime(DOUBLE '1598306400', '+08:00') AS TIMESTAMP(6)) END;

-- query 12
SELECT CAST(from_unixtime(CAST(NULL AS DOUBLE), '+08:00') AS TIMESTAMP(6));

-- query 13
-- @order_sensitive=true
SELECT CASE sc_val
       WHEN 0 THEN CAST(from_unixtime(CAST(ts_val AS DOUBLE), '+08:00') AS TIMESTAMP(6))
       WHEN 3 THEN CAST(from_unixtime(CAST(ts_val AS DOUBLE) / DOUBLE '1000', '+08:00') AS TIMESTAMP(6))
       WHEN 6 THEN TIMESTAMP '1970-01-01 08:00:00.000000'
                   + ts_val * INTERVAL '0.000001' SECOND(13, 6)
       END AS dyn_scale_timezone_aware
FROM (VALUES
        ROW(1, BIGINT '1598306400123456', 6),
        ROW(2, BIGINT '1598306400123',    3),
        ROW(3, BIGINT '1598306400',       0),
        ROW(4, BIGINT '-1001',            3),
        ROW(5, CAST(NULL AS BIGINT),      0),
        ROW(6, BIGINT '1598306400',       CAST(NULL AS INTEGER))
     ) AS t(ord, ts_val, sc_val)
ORDER BY ord;

-- query 14
SELECT from_iso8601_date('2020-001'), from_iso8601_date('2020-W53-5'),
       from_iso8601_date('2024-02'), TRY(from_iso8601_date('2023-02-29')),
       to_iso8601(DATE '2024-02-29'), typeof(to_iso8601(DATE '2024-02-29'));

-- query 15
SELECT from_iso8601_timestamp('2024-02-29'),
       from_iso8601_timestamp('2024-02-29T14:25:36.123456789-03:30'),
       from_iso8601_timestamp('T01:30Z'),
       TRY(from_iso8601_timestamp_nanos('2024-02-29')),
       from_iso8601_timestamp_nanos('2024-02-29T01:30');

-- query 16
SELECT to_iso8601(TIMESTAMP '2024-02-29 00:00:00'),
       to_iso8601(TIMESTAMP '2020-01-02 03:04:05.120'),
       to_iso8601(TIMESTAMP '1969-12-31 23:59:59.999999999999'),
       to_iso8601(TIMESTAMP '2024-01-02 03:04:05.123456789123 -03:30'),
       to_iso8601(from_iso8601_timestamp_nanos('2020-01-02T03:04:05.123456789Z'));

-- query 17
SELECT typeof(to_iso8601(TIMESTAMP '2020-01-02 03:04:05')),
       typeof(to_iso8601(TIMESTAMP '2020-01-02 03:04:05.000')),
       typeof(to_iso8601(TIMESTAMP '2020-01-02 03:04:05.123456789 UTC')),
       typeof(to_iso8601(TIMESTAMP '2020-01-02 03:04:05.123456789123 +01:30'));

-- query 18
SELECT from_unixtime_nanos(BIGINT '-1'), from_unixtime_nanos(DECIMAL '-0.5'),
       from_unixtime_nanos(DECIMAL '0.5'), from_unixtime_nanos(DECIMAL '-1000000000.5'),
       from_unixtime_nanos(DECIMAL '18446744073709551616000000000'),
       from_unixtime_nanos(DECIMAL '-18446744073709551616000000000');

-- query 19
SELECT from_iso8601_timestamp_nanos('2024-10-27T02:30:00.123456789+01:00[Europe/Paris]'),
       to_iso8601(from_iso8601_timestamp_nanos('2024-10-27T02:30:00.123456789+01:00[Europe/Paris]')),
       to_iso8601(from_iso8601_timestamp_nanos('2024-10-27T02:30:00.123456789+02:00[Europe/Paris]'));

-- query 20
SELECT format_datetime(TIMESTAMP '2024-02-29 15:03:04.567890', 'EEEE, MMMM d yyyy hh:mm:ss.SSS a'),
       format_datetime(TIMESTAMP '2024-03-01 00:00:00', '''Z'' yyyy-MM-dd'),
       format_datetime(TIMESTAMP '2024-07-01 15:03:04.123 Europe/Paris', 'z zzzz Z ZZ ZZZ'),
       parse_datetime('01 March 2024 -03:30', 'dd MMMM yyyy ZZ'),
       parse_datetime('2024-03-01 01:02:03', 'yyyy-MM-dd HH:mm:ss');

-- query 21
SELECT IF(false, to_iso8601(from_unixtime(DOUBLE '-2208988800', 'Africa/Accra')), 'ok'),
       TRY(format_datetime(TIMESTAMP '2024-03-01 12:00:00', 'ZZ')),
       TRY(parse_datetime('2024-02-30','yyyy-MM-dd')),
       TRY(from_unixtime_nanos(DECIMAL '9223372036854775807000000000')),
       to_iso8601(CAST(NULL AS DATE)), from_iso8601_timestamp_nanos(CAST(NULL AS VARCHAR));

-- query 22
-- @skip_result_check=true
CREATE TABLE ${case_db}.temporal_input (id INTEGER, raw_value VARCHAR, pattern VARCHAR, zone_name VARCHAR, epoch BIGINT) WITH (format_version = 3);
INSERT INTO ${case_db}.temporal_input VALUES
    (1, '2024-02-29', 'yyyy-MM-dd', 'Africa/Accra', -2208988800),
    (2, '2024-07-03', 'yyyy-MM-dd', 'America/St_Johns', 1719792000);
INSERT INTO ${case_db}.temporal_input VALUES
    (3, '2024-01-10', 'yyyy-MM-dd', 'UTC', -1),
    (4, 'not-a-date', 'yyyy-MM-dd', 'Asia/Tokyo', 0);

-- query 23
-- @order_sensitive=true
-- @statement_stats=processedRows>0,internalNetworkInputBytes>0
SELECT id, TRY(from_iso8601_date(raw_value)), TRY(parse_datetime(raw_value, pattern)),
       format_datetime(from_unixtime(epoch,zone_name),pattern),
       IF(id = 1, 'skipped', to_iso8601(from_unixtime(epoch,zone_name))),
       to_iso8601(from_unixtime_nanos(epoch))
FROM ${case_db}.temporal_input ORDER BY id;

-- query 24
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
SELECT to_iso8601(from_unixtime(DOUBLE '-2208988800', 'Africa/Accra'));

-- query 25
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
SELECT TRY(to_iso8601(from_unixtime(DOUBLE '-2208988800', 'Africa/Accra')));

-- query 26
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
SELECT TRY(to_iso8601(CAST(from_unixtime(epoch,zone_name) AS TIMESTAMP(9) WITH TIME ZONE)))
FROM ${case_db}.temporal_input;

-- query 27
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT format_datetime(TIMESTAMP '2024-03-01 12:00:00','ZZ');

-- query 28
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT from_unixtime_nanos(DECIMAL '9223372036854775807000000000');

-- query 29
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT TRY(from_iso8601_timestamp_nanos('2024-01-01T01:02:03+15:00'));

-- query 30
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT TRY(parse_datetime('2024-03-01 +15:00','yyyy-MM-dd ZZ'));

-- query 31
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT parse_datetime('2024-02-30', 'yyyy-MM-dd');

-- query 32
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT from_iso8601_timestamp('invalid');

-- query 33
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
SELECT to_iso8601(from_unixtime(epoch,zone_name)) FROM ${case_db}.temporal_input;

-- query 34
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT TRY(from_unixtime_nanos(DECIMAL '2251799813685248000000'));

-- query 35
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT TRY(parse_datetime('2024 UTC','yyyy zzzz'));

-- Date32 overflow follows ADR-0332 even when the reference fails in result materialization.
-- query 36
-- @non_trino=Trino fails the whole statement when the DATE or data size overflows; NovaRocks reports a row error.
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT from_iso8601_date('+6000000-01-01');

-- query 37
-- @non_trino=Trino fails the whole statement when the DATE or data size overflows; NovaRocks reports a row error.
SELECT TRY(from_iso8601_date('+6000000-01-01')),
       TRY(from_iso8601_date('+999999999-01-01')),
       to_iso8601(from_iso8601_date('-0001-01-01')),
       to_iso8601(from_iso8601_timestamp('+12345-01-01T00:00:00Z')),
       to_iso8601(from_iso8601_timestamp_nanos('+12345-01-01T00:00:00Z'));

-- query 38
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.temporal_input;
