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
-- @expect_trino_error=PROCEDURE_NOT_FOUND,USER_ERROR
CALL novarocks_mv_management_status('retired_catalog', 'retired_schema', 'retired_mv');

-- query 2
-- @expect_trino_error=PROCEDURE_NOT_FOUND,USER_ERROR
CALL novarocks_mv_resume_management('retired_catalog', 'retired_schema', 'retired_mv', 'retired_token');

-- query 3
-- @expect_trino_error=PROCEDURE_NOT_FOUND,USER_ERROR
CALL novarocks_mv_set_owner('retired_catalog', 'retired_schema', 'retired_mv', 'retired_owner');

-- query 4
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER MATERIALIZED VIEW ice_rest.${case_db}.retired_mv EXECUTE rebuild;

-- query 5
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER MATERIALIZED VIEW ice_rest.${case_db}.retired_mv EXECUTE rebuild(1);

-- query 6
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER MATERIALIZED VIEW ice_rest.${case_db}.retired_mv EXECUTE rebuild WHERE true;
