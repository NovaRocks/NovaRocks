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
-- The client keeps the prepared statement after a failed session change.

-- query 1
-- @skip_result_check=true
PREPARE session_identity FROM
SELECT n, CURRENT_USER IS NOT NULL AS has_user, current_groups() AS caller_groups
FROM (VALUES 1, 2) AS t(n) ORDER BY n;

-- query 2
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION no_such_property = 1;

-- query 3
-- The default self-reported caller has no group provider.
EXECUTE session_identity;

-- query 4
EXPLAIN (TYPE VALIDATE) EXECUTE session_identity;

-- query 5
-- @skip_result_check=true
DEALLOCATE PREPARE session_identity;
