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

-- Test Objective: reject uncaptured VIEW/MV semantic settings before replay.
-- Session views use the explicit default catalog; the shared REST fixture has no VIEW capability.
-- @order_sensitive=true

-- @skip_trino=The case checks how NovaRocks saves novarocks_sql_mode in view definitions.

-- query 1
-- @skip_result_check=true
CREATE VIEW default_catalog.${case_db}.v_persisted_mode AS SELECT 7 AS value;
SET SESSION novarocks_sql_mode = 'ERROR_IF_OVERFLOW';

-- query 2
-- @expect_sql_code=sql.admit.persisted_definition_semantics_unsupported
-- @expect_sql_phase=Admit
-- @expect_error=sql.admit.persisted_definition_semantics_unsupported
CREATE VIEW default_catalog.${case_db}.v_forbidden_mode AS SELECT 1;

-- query 3
-- @expect_error=ERROR_IF_OVERFLOW is not captured
SELECT * FROM default_catalog.${case_db}.v_persisted_mode;

-- query 4
WITH SESSION novarocks_sql_mode = '32' SELECT /*+ SET_VAR(sql_mode='32') */ value FROM default_catalog.${case_db}.v_persisted_mode;

-- query 5
-- @expect_error=ERROR_IF_OVERFLOW is not captured
EXPLAIN SELECT * FROM default_catalog.${case_db}.v_persisted_mode;

-- query 6
-- @expect_sql_code=sql.admit.persisted_definition_semantics_unsupported
-- @expect_sql_phase=Admit
-- @expect_error=sql.admit.persisted_definition_semantics_unsupported
CREATE MATERIALIZED VIEW ${case_db}.mv_forbidden_mode AS SELECT k FROM definitely_missing_table;

-- query 7
-- @expect_sql_code=sql.admit.persisted_definition_semantics_unsupported
-- @expect_sql_phase=Admit
-- @expect_error=sql.admit.persisted_definition_semantics_unsupported
REFRESH MATERIALIZED VIEW ${case_db}.definitely_missing_mv;

-- query 8
SELECT LISTAGG('ab', ',') WITHIN GROUP (ORDER BY 1) AS value;

-- query 9
-- @skip_result_check=true
SET SESSION novarocks_sql_mode = '32';

-- query 10
SELECT value FROM default_catalog.${case_db}.v_persisted_mode;

-- query 11
-- @expect_error=ERROR_IF_OVERFLOW is not captured
-- The root policy reaches VIEW replay; SELECT-local overrides are retired.
WITH SESSION novarocks_sql_mode = 'ERROR_IF_OVERFLOW' SELECT /*+ SET_VAR(sql_mode='ERROR_IF_OVERFLOW') */ * FROM (SELECT * FROM default_catalog.${case_db}.v_persisted_mode) d;

-- query 12
-- @expect_sql_code=sql.admit.persisted_definition_semantics_unsupported
-- @expect_sql_phase=Admit
-- @expect_error=sql.admit.persisted_definition_semantics_unsupported
SET SESSION novarocks_sql_mode = 'ERROR_IF_OVERFLOW';
CREATE OR REPLACE VIEW default_catalog.${case_db}.v_persisted_mode AS SELECT /*+ SET_VAR(sql_mode='ERROR_IF_OVERFLOW') */ 9 AS value;

-- query 13
SET SESSION novarocks_sql_mode = '32';
SELECT value FROM default_catalog.${case_db}.v_persisted_mode;

-- query 14
-- @skip_result_check=true
DROP VIEW default_catalog.${case_db}.v_persisted_mode;


-- query 15
-- @skip_result_check=true
CREATE VIEW default_catalog.${case_db}.v_listagg AS
SELECT LISTAGG(v, '|') WITHIN GROUP (ORDER BY v) AS value
FROM (VALUES ('b'), ('a')) t(v);

-- query 16
SELECT value FROM default_catalog.${case_db}.v_listagg;

-- query 17
-- @cleanup=true
-- @skip_result_check=true
DROP VIEW default_catalog.${case_db}.v_listagg;
