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

-- Drop the original stream before it delivers the first selected event.
-- The same node execution must catch up on a later generation and finish the scan.

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.subscription_recovery (
  id BIGINT,
  delay_s BIGINT
) WITH (format_version = 3);

-- query 2
-- @skip_result_check=true
INSERT INTO ${case_db}.subscription_recovery VALUES ROW(1, 15);

-- query 3
-- @query_lifecycle_fault=task-status-subscription-drop,0
-- @skip_result_check=true
-- @be_log_count_at_least=NOVAROCKS_TASK_STATUS_SUBSCRIPTION_DROPPED,1
-- @be_log_count_at_least=NOVAROCKS_TASK_STATUS_SUBSCRIPTION_RECOVERED,1
-- @be_log_count_at_least=NOVAROCKS_TASK_TERMINAL_RETAINED,1
SELECT COUNT(*)
FROM ${case_db}.subscription_recovery
WHERE sleep(delay_s);

-- query 4
-- @result_contains=1
SELECT COUNT(*) FROM ${case_db}.subscription_recovery;
