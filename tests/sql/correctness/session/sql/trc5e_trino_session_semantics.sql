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
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
WITH SESSION no_such_property = true SELECT CAST(1 AS integer);

-- query 2
-- @expect_trino_error=CATALOG_NOT_FOUND,USER_ERROR
WITH SESSION unknown_catalog.any_property = true SELECT CAST(1 AS integer);

-- query 3
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
EXPLAIN WITH SESSION no_such_property = true SELECT CAST(1 AS integer);

-- query 4
-- @expect_trino_error=NOT_IN_TRANSACTION,USER_ERROR
COMMIT;

-- query 5
-- @expect_trino_error=NOT_IN_TRANSACTION,USER_ERROR
ROLLBACK;

-- query 6
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION no_such_property = 1;

-- query 7
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
RESET SESSION no_such_property;

-- query 8
-- The parser treats hint-shaped block comments as ordinary comments.
SELECT /*+ example(1) */ 1;

-- query 9
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION catalog = default_catalog;

-- query 10
-- @skip_result_check=true
CREATE SCHEMA ice_rest.trc5e_session;
USE ice_rest.trc5e_session;

-- query 11
-- @skip_result_check=true
SET SESSION ice_rest.incremental_refresh_enabled = false;

-- query 12
WITH SESSION ice_rest.incremental_refresh_enabled = true SELECT CAST(17 AS integer) AS result;

-- query 13
-- @result_contains=result
EXPLAIN WITH SESSION ice_rest.incremental_refresh_enabled = true SELECT CAST(17 AS integer) AS result;

-- query 14
-- @skip_result_check=true
RESET SESSION ice_rest.incremental_refresh_enabled;

-- query 15
-- @cleanup=true
-- @skip_result_check=true
DROP SCHEMA IF EXISTS ice_rest.trc5e_session;
