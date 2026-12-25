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

-- A statement that needs workers fails when too few are active. System tables
-- and statements without a relation need one worker at most, so they succeed.

-- query 1
-- @skip_result_check=true
-- @result_contains=required_workers_count	1	1	integer
-- @result_contains=required_workers_max_wait_time	5.00m	5.00m	varchar
SHOW SESSION;

-- query 2
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION required_workers_count = 0;

-- query 3
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION required_workers_max_wait_time = '-1s';

-- query 4
-- @skip_result_check=true
CREATE TABLE ice_rest.${case_db}.required_workers_input (v BIGINT);

-- query 5
-- @skip_result_check=true
INSERT INTO ice_rest.${case_db}.required_workers_input VALUES (41), (43);

-- query 6
SET SESSION required_workers_count = 1000;

-- query 7
SET SESSION required_workers_max_wait_time = '0s';

-- query 8
-- @expect_trino_error=GENERIC_INSUFFICIENT_RESOURCES,INSUFFICIENT_RESOURCES
-- @expect_error=Insufficient active worker nodes. Waited 0.00s for at least 1000 workers, but only
SELECT v FROM ice_rest.${case_db}.required_workers_input;

-- query 9
-- @expect_trino_error=GENERIC_INSUFFICIENT_RESOURCES,INSUFFICIENT_RESOURCES
-- @expect_error=Insufficient active worker nodes. Waited 0.00s for at least 1000 workers, but only
INSERT INTO ice_rest.${case_db}.required_workers_input VALUES (47);

-- query 10
SELECT count(*) FILTER (WHERE coordinator) AS coordinators FROM system.runtime.nodes;

-- query 11
SELECT BIGINT '234' AS value;

-- query 12
RESET SESSION required_workers_count;

-- query 13
-- The refused INSERT must leave the table unchanged.
SELECT v FROM ice_rest.${case_db}.required_workers_input ORDER BY v;

-- query 14
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ice_rest.${case_db}.required_workers_input;
