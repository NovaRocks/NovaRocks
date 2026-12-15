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
-- The original EstablishParticipation is held on the selected worker until
-- its process exits. A verified new process cannot take over this request.

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.be_restart (
  id BIGINT,
  delay_s BIGINT
) WITH (format_version = 3);

-- query 2
-- @skip_result_check=true
INSERT INTO ${case_db}.be_restart VALUES ROW(1, 3);

-- query 3
-- @skip_result_check=true
INSERT INTO ${case_db}.be_restart VALUES ROW(2, 3);

-- query 4
-- @skip_result_check=true
INSERT INTO ${case_db}.be_restart VALUES ROW(3, 3);

-- query 5
-- @restart_be_after_establish_participation_index=1
-- @native_observation_attempts=1
-- @be_log_count_at_least=NOVAROCKS_PARTICIPATION_ESTABLISH_OBSERVED,1
-- @be_log_count_at_least=NOVAROCKS_PARTICIPATION_ESTABLISH_APPLIED,1
-- @expect_trino_error=REMOTE_HOST_GONE,INTERNAL_ERROR
SELECT COUNT(*)
FROM ${case_db}.be_restart
WHERE sleep(delay_s);

-- query 6
-- @result_contains=3
SELECT COUNT(*)
FROM ${case_db}.be_restart
WHERE sleep(delay_s);
