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
