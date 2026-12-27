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
-- @skip_result_check=true
-- @result_contains=join_distribution_type	AUTOMATIC	AUTOMATIC	varchar
-- @result_contains=join_max_broadcast_table_size	100MB	100MB	varchar
-- @result_not_contains=cost_estimation_worker_count
SHOW SESSION;

-- query 2
SET SESSION join_distribution_type = 'brOadcast';

-- query 3
SET SESSION join_max_broadcast_table_size = '0B';

-- query 4
SET SESSION cost_estimation_worker_count = 16;

-- query 5
-- @skip_result_check=true
-- @result_contains=join_distribution_type	brOadcast	AUTOMATIC	varchar
-- @result_contains=join_max_broadcast_table_size	0B	100MB	varchar
-- @result_not_contains=cost_estimation_worker_count
SHOW SESSION;

-- query 6
SET SESSION join_distribution_type = 'partitioned';

-- query 7
SET SESSION join_max_broadcast_table_size = '1.5MB';

-- query 8
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION join_distribution_type = 'SHUFFLE';

-- query 9
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION join_max_broadcast_table_size = '-1MB';

-- query 10
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION join_max_broadcast_table_size = '10';

-- query 11
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION cost_estimation_worker_count = 0;

-- query 12
-- Failed settings must leave the last successful values in place.
-- @skip_result_check=true
-- @result_contains=join_distribution_type	partitioned	AUTOMATIC	varchar
-- @result_contains=join_max_broadcast_table_size	1.5MB	100MB	varchar
-- @result_not_contains=cost_estimation_worker_count
SHOW SESSION;

-- query 13
-- @expect_update_count=NULL
RESET SESSION join_distribution_type;

-- query 14
-- @expect_update_count=NULL
RESET SESSION join_max_broadcast_table_size;

-- query 15
-- @expect_update_count=NULL
RESET SESSION cost_estimation_worker_count;

-- query 16
-- @skip_result_check=true
-- @result_contains=join_distribution_type	AUTOMATIC	AUTOMATIC	varchar
-- @result_contains=join_max_broadcast_table_size	100MB	100MB	varchar
-- @result_not_contains=cost_estimation_worker_count
SHOW SESSION;
