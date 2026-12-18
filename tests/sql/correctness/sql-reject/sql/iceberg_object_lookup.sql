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
-- @expect_trino_error=NOT_FOUND,USER_ERROR
USE ice_rest.cfg3i_schema_that_does_not_exist;

-- query 2
-- @expect_trino_error=CATALOG_NOT_FOUND,USER_ERROR
USE cfg3i_catalog_that_does_not_exist.namespace;

-- query 3
-- @expect_trino_error=CATALOG_NOT_FOUND,USER_ERROR
SELECT * FROM cfg3i_catalog_that_does_not_exist.namespace.items;

-- query 4
-- @expect_trino_error=SCHEMA_NOT_FOUND,USER_ERROR
SELECT * FROM ice_rest.cfg3i_schema_that_does_not_exist.items;

-- query 5
-- @expect_trino_error=TABLE_NOT_FOUND,USER_ERROR
SELECT * FROM ice_rest.${case_db}.cfg3i_absent_items;

-- query 6
-- @statement_stats=nodes=0
-- @expect_trino_error=PROCEDURE_NOT_FOUND,USER_ERROR
CALL ice_rest.system.unknown_proc(1 + 2);

-- query 7
SELECT 1 AS still_serving;
