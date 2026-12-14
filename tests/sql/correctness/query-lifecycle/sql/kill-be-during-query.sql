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

-- @sequential=true
-- Kill only after the worker applied a Task for the original submission.
-- The unread aggregate must fail even though healthy workers remain.

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.resilience_series (
  id BIGINT,
  delay_s BIGINT
) WITH (format_version = 3);
INSERT INTO ${case_db}.resilience_series
VALUES ROW(1, 1);
INSERT INTO ${case_db}.resilience_series
VALUES ROW(2, 1);
INSERT INTO ${case_db}.resilience_series
VALUES ROW(3, 1);

-- query 2
-- @kill_be_after_be_log_contains=1,NOVAROCKS_TASK_CREATE_APPLIED
-- @native_observation_attempts=1
-- @be_log_count_at_least=NOVAROCKS_TASK_CREATE_APPLIED,1
-- @expect_trino_error=REMOTE_HOST_GONE,INTERNAL_ERROR
SELECT COUNT(*)
FROM ${case_db}.resilience_series
WHERE sleep(delay_s);

-- query 3
-- Allow the existing heartbeat to withdraw the dead worker before a new POST.
-- @heartbeat_delay_ms=3000
-- @result_contains=3
SELECT COUNT(*)
FROM ${case_db}.resilience_series
WHERE sleep(delay_s);

-- query 4
-- @result_contains=1000000
SELECT COUNT() FROM TABLE(sequence(1, 1000000)) AS generate_series(generate_series);

-- query 5
-- @cleanup=true
-- @kill_be_index=1
-- @restart_be_delay_ms=0
-- @heartbeat_delay_ms=3000
-- @skip_result_check=true
SELECT 1;
