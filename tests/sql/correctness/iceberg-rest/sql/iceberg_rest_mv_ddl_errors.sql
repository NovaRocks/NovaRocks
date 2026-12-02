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
-- Trino 484 task diagnostics for public materialized-view DDL.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest_mv.mv_ddl_${uuid0};
CREATE SCHEMA ice_rest_mv.mv_ddl_other_${uuid0};
CREATE TABLE ice_rest_mv.mv_ddl_${uuid0}.base_table (id INTEGER) WITH (format_version = 3);
CREATE VIEW ice_rest_mv.mv_ddl_${uuid0}.plain_view AS SELECT id FROM ice_rest_mv.mv_ddl_${uuid0}.base_table;
CREATE MATERIALIZED VIEW ice_rest_mv.mv_ddl_${uuid0}.source_mv AS SELECT id FROM ice_rest_mv.mv_ddl_${uuid0}.base_table;
CREATE MATERIALIZED VIEW ice_rest_mv.mv_ddl_${uuid0}.occupied_mv AS SELECT id FROM ice_rest_mv.mv_ddl_${uuid0}.base_table;

-- query 2
-- @expect_trino_error=ALREADY_EXISTS,USER_ERROR
-- @expect_error=Materialized view 'ice_rest_mv.mv_ddl_${uuid0}.source_mv' already exists
CREATE MATERIALIZED VIEW ice_rest_mv.mv_ddl_${uuid0}.source_mv AS SELECT id FROM ice_rest_mv.mv_ddl_${uuid0}.base_table;

-- query 3
-- @skip_result_check=true
CREATE MATERIALIZED VIEW IF NOT EXISTS ice_rest_mv.mv_ddl_${uuid0}.source_mv AS SELECT id FROM ice_rest_mv.mv_ddl_${uuid0}.base_table;

-- query 4
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
-- @expect_error=[sql.admit.unsupported_statement] 'CREATE OR REPLACE' and 'IF NOT EXISTS' clauses can not be used together at line 1 column 1
CREATE OR REPLACE MATERIALIZED VIEW IF NOT EXISTS ice_rest_mv.mv_ddl_${uuid0}.source_mv AS SELECT id FROM ice_rest_mv.mv_ddl_${uuid0}.base_table;

-- query 5
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
-- @expect_error=Existing object is not a Materialized View
CREATE MATERIALIZED VIEW IF NOT EXISTS ice_rest_mv.mv_ddl_${uuid0}.plain_view AS SELECT id FROM ice_rest_mv.mv_ddl_${uuid0}.base_table;

-- query 6
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
-- @expect_error=Existing table is not a Materialized View
CREATE OR REPLACE MATERIALIZED VIEW ice_rest_mv.mv_ddl_${uuid0}.base_table AS SELECT id FROM ice_rest_mv.mv_ddl_${uuid0}.base_table;

-- query 7
-- @expect_trino_error=GENERIC_USER_ERROR,USER_ERROR
-- @expect_error=Materialized view 'ice_rest_mv.mv_ddl_${uuid0}.plain_view' does not exist, but a view with that name exists. Did you mean DROP VIEW ice_rest_mv.mv_ddl_${uuid0}.plain_view?
DROP MATERIALIZED VIEW IF EXISTS ice_rest_mv.mv_ddl_${uuid0}.plain_view;

-- query 8
-- @expect_trino_error=GENERIC_USER_ERROR,USER_ERROR
-- @expect_error=Materialized view 'ice_rest_mv.mv_ddl_${uuid0}.base_table' does not exist, but a table with that name exists. Did you mean DROP TABLE ice_rest_mv.mv_ddl_${uuid0}.base_table?
DROP MATERIALIZED VIEW IF EXISTS ice_rest_mv.mv_ddl_${uuid0}.base_table;

-- query 9
-- @expect_trino_error=GENERIC_USER_ERROR,USER_ERROR
-- @expect_error=Materialized view 'ice_rest_mv.mv_ddl_${uuid0}.absent' does not exist
DROP MATERIALIZED VIEW ice_rest_mv.mv_ddl_${uuid0}.absent;

-- query 10
-- @expect_trino_error=TABLE_NOT_FOUND,USER_ERROR
-- @expect_error=Materialized View 'ice_rest_mv.mv_ddl_${uuid0}.plain_view' does not exist, but a view with that name exists. Did you mean ALTER VIEW ice_rest_mv.mv_ddl_${uuid0}.plain_view RENAME TO ...?
ALTER MATERIALIZED VIEW IF EXISTS ice_rest_mv.mv_ddl_${uuid0}.plain_view RENAME TO unused;

-- query 11
-- @expect_trino_error=TABLE_NOT_FOUND,USER_ERROR
-- @expect_error=Materialized View 'ice_rest_mv.mv_ddl_${uuid0}.base_table' does not exist, but a table with that name exists. Did you mean ALTER TABLE ice_rest_mv.mv_ddl_${uuid0}.base_table RENAME TO ...?
ALTER MATERIALIZED VIEW IF EXISTS ice_rest_mv.mv_ddl_${uuid0}.base_table RENAME TO unused;

-- query 12
-- @expect_trino_error=TABLE_ALREADY_EXISTS,USER_ERROR
-- @expect_error=Target materialized view 'ice_rest_mv.mv_ddl_${uuid0}.occupied_mv' already exists
ALTER MATERIALIZED VIEW ice_rest_mv.mv_ddl_${uuid0}.source_mv RENAME TO ice_rest_mv.mv_ddl_${uuid0}.occupied_mv;

-- query 13
-- @expect_trino_error=TABLE_ALREADY_EXISTS,USER_ERROR
-- @expect_error=Target materialized view 'ice_rest_mv.mv_ddl_${uuid0}.plain_view' does not exist, but a view with that name exists.
ALTER MATERIALIZED VIEW ice_rest_mv.mv_ddl_${uuid0}.source_mv RENAME TO ice_rest_mv.mv_ddl_${uuid0}.plain_view;

-- query 14
-- @expect_trino_error=TABLE_ALREADY_EXISTS,USER_ERROR
-- @expect_error=Target materialized view 'ice_rest_mv.mv_ddl_${uuid0}.base_table' does not exist, but a table with that name exists.
ALTER MATERIALIZED VIEW ice_rest_mv.mv_ddl_${uuid0}.source_mv RENAME TO ice_rest_mv.mv_ddl_${uuid0}.base_table;

-- query 15
-- @expect_trino_error=CATALOG_NOT_FOUND,USER_ERROR
-- @expect_error=Target catalog 'mv_ddl_missing' not found
ALTER MATERIALIZED VIEW ice_rest_mv.mv_ddl_${uuid0}.source_mv RENAME TO mv_ddl_missing.mv_ddl_${uuid0}.unused;

-- query 16
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
-- @expect_error=Materialized View rename across catalogs is not supported
ALTER MATERIALIZED VIEW ice_rest_mv.mv_ddl_${uuid0}.source_mv RENAME TO ice_rest_stock.mv_ddl_${uuid0}.unused;

-- query 17
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
-- @expect_error=Cross-schema materialized view renames are not supported
ALTER MATERIALIZED VIEW ice_rest_mv.mv_ddl_${uuid0}.source_mv RENAME TO ice_rest_mv.mv_ddl_other_${uuid0}.unused;

-- query 18
-- @expect_trino_error=TABLE_NOT_FOUND,USER_ERROR
-- @expect_error=Materialized view 'ice_rest_mv.mv_ddl_${uuid0}.plain_view' does not exist, but a view with that name exists. Did you mean COMMENT ON VIEW ice_rest_mv.mv_ddl_${uuid0}.plain_view IS ...?
COMMENT ON MATERIALIZED VIEW ice_rest_mv.mv_ddl_${uuid0}.plain_view IS 'wrong';

-- query 19
-- @expect_trino_error=TABLE_NOT_FOUND,USER_ERROR
-- @expect_error=Materialized view 'ice_rest_mv.mv_ddl_${uuid0}.base_table' does not exist, but a table with that name exists. Did you mean COMMENT ON TABLE ice_rest_mv.mv_ddl_${uuid0}.base_table IS ...?
COMMENT ON MATERIALIZED VIEW ice_rest_mv.mv_ddl_${uuid0}.base_table IS 'wrong';

-- query 20
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
-- @expect_error=Column does not exist: missing
COMMENT ON COLUMN ice_rest_mv.mv_ddl_${uuid0}.source_mv.missing IS 'wrong';

-- query 21
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS ice_rest_mv.mv_ddl_${uuid0}.source_mv;
DROP MATERIALIZED VIEW IF EXISTS ice_rest_mv.mv_ddl_${uuid0}.occupied_mv;
DROP VIEW IF EXISTS ice_rest_mv.mv_ddl_${uuid0}.plain_view;
DROP TABLE IF EXISTS ice_rest_mv.mv_ddl_${uuid0}.base_table;
DROP SCHEMA IF EXISTS ice_rest_mv.mv_ddl_${uuid0};
DROP SCHEMA IF EXISTS ice_rest_mv.mv_ddl_other_${uuid0};
