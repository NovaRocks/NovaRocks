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
-- @result_contains=join_reordering_strategy	AUTOMATIC	AUTOMATIC	varchar
-- @result_contains=max_reordered_joins	8	8	integer
SHOW SESSION;

-- query 2
SET SESSION join_reordering_strategy = 'eliminate_Cross_joins';

-- query 3
SET SESSION max_reordered_joins = 62;

-- query 4
SET SESSION novarocks_disable_optimizer_rules = ' EliminateCrossJoins , JoinCommutativity ';

-- query 5
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION join_reordering_strategy = 'COST_BASED';

-- query 6
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION max_reordered_joins = 1;

-- query 7
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION max_reordered_joins = 63;

-- query 8
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION novarocks_disable_optimizer_rules = 'JoinCommutativity,NoSuchRule';

-- query 9
-- Failed settings must leave the last successful values in place.
-- @skip_result_check=true
-- @result_contains=join_reordering_strategy	eliminate_Cross_joins	AUTOMATIC	varchar
-- @result_contains=max_reordered_joins	62	8	integer
-- @result_contains=EliminateCrossJoins , JoinCommutativity
-- @result_not_contains=NoSuchRule
SHOW SESSION;

-- query 10
SET SESSION novarocks_disable_optimizer_rules = '';

-- query 11
-- @expect_update_count=NULL
RESET SESSION join_reordering_strategy;

-- query 12
-- @expect_update_count=NULL
RESET SESSION max_reordered_joins;

-- query 13
-- @skip_result_check=true
-- @result_contains=join_reordering_strategy	AUTOMATIC	AUTOMATIC	varchar
-- @result_contains=max_reordered_joins	8	8	integer
-- @result_not_contains=JoinCommutativity
SHOW SESSION;

-- query 14
SET SESSION novarocks_disable_optimizer_rules = 'ReorderSemiAntiJoins,ChooseHashJoinBuildSide';

-- query 15
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION novarocks_disable_optimizer_rules = 'ReorderJoins';

-- query 16
-- @skip_result_check=true
-- @result_contains=ReorderSemiAntiJoins,ChooseHashJoinBuildSide
-- @result_contains=join_reordering_strategy	AUTOMATIC	AUTOMATIC	varchar
SHOW SESSION;

-- query 17
-- @expect_update_count=NULL
RESET SESSION novarocks_disable_optimizer_rules;

-- query 18
-- @skip_result_check=true
-- @result_not_contains=ReorderSemiAntiJoins
-- @result_not_contains=ChooseHashJoinBuildSide
SHOW SESSION;
