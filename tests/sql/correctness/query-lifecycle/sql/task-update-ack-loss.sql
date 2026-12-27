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

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.task_update_ack_loss (id BIGINT) WITH (format_version = 3, partitioning = ARRAY['id']);

-- Produce nine data files in one manifest. Progressive discovery can deliver
-- separate manifests in separate batches and seal the selected BE with an
-- empty update, which cannot exercise the nonempty terminal replay.
-- query 2
-- @skip_result_check=true
INSERT INTO ${case_db}.task_update_ack_loss VALUES
    ROW(1), ROW(2), ROW(3), ROW(4), ROW(5), ROW(6), ROW(7), ROW(8), ROW(9);

-- query 3
-- Baseline: each backend receives a real remote split assignment before the
-- acknowledgement-loss scenario asks one backend to replay it.
-- @result_contains=45
-- @statement_stats=nodes>=3
-- @be_log_be_count_at_least=NOVAROCKS_TASK_SPLIT_ASSIGNMENT_ACCEPTED,3
SELECT SUM(id) AS total FROM ${case_db}.task_update_ack_loss;

-- query 4
-- The selected BE accepts its nonempty terminal assignment, loses only the
-- reply, then receives the exact immutable retransmission at RPC ingress. The
-- result must remain complete and the retry must not re-enqueue a split.
-- A finished result withdraws updates that are still waiting to be resent. Each
-- row sleeps for longer than the resend backoff, so the accepted splits keep
-- the query running until the retransmission arrives.
-- @query_lifecycle_fault=task-update-terminal-ack-drop,0
-- @hold_task_status_until_replay=true
-- @result_contains=45
-- @statement_stats=nodes>=3
SELECT SUM(id) AS total FROM ${case_db}.task_update_ack_loss WHERE sleep(1);

-- query 5
-- The one-shot fault must not poison later TaskUpdate delivery.
-- @result_contains=9
SELECT COUNT(*) FROM ${case_db}.task_update_ack_loss;
