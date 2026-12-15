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
