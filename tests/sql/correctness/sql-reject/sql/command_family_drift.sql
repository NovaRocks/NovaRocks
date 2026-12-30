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

-- Distinguish incomplete syntax from parsed statements rejected at admission.

-- query 1
-- @non_trino=Trino refuses this with MISSING_SCHEMA_NAME.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
-- @expect_error=[sql.admit.unsupported_statement] 'CREATE OR REPLACE' and 'IF NOT EXISTS' clauses can not be used together
CREATE OR REPLACE MATERIALIZED VIEW IF NOT EXISTS reject_mv AS SELECT 1 AS id;

-- query 2
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
ALTER MATERIALIZED VIEW reject_mv SET FOO;

-- query 3
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
REFRESH MATERIALIZED VIEW reject_mv WITH BROKEN;

-- query 4
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
CALL ice.system.proc(id => );

-- query 5
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
DROP CATALOG;

-- query 6
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
CREATE CATALOG reject_scope USING trc5e_reject_connector AUTHORIZATION USER operator;

-- query 7
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
DROP CATALOG reject_scope CASCADE;

-- query 8
-- @non_trino=Trino refuses this with CATALOG_NOT_FOUND.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
CREATE SCHEMA reject_ice.p14_schema_authorization_witness AUTHORIZATION ROLE operator;

-- query 9
-- @non_trino=Trino refuses this with SCHEMA_NOT_FOUND.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER SCHEMA reject_ice.reject_ns RENAME TO next_ns;

-- query 10
-- @non_trino=Trino refuses this with TABLE_NOT_FOUND.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
COMMENT ON TABLE reject_ice.reject_ns.t IS NULL;

-- query 11
-- @non_trino=Trino refuses this with TABLE_NOT_FOUND.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
COMMENT ON VIEW reject_ice.reject_ns.v IS 'note';

-- query 12
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
COMMENT ON MATERIALIZED VIEW reject_ice.reject_ns.mv 'note';

-- query 13
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
COMMENT ON COLUMN reject_ice.reject_ns.t.id IS 42;

-- query 14
-- @non_trino=Trino looks up the missing source before checking the cross-catalog rename.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER TABLE reject_ice.reject_ns.t RENAME TO other_ice.reject_ns.t2;

-- query 15
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER TABLE IF EXISTS reject_ice.reject_ns.t ADD COLUMN extra bigint;

-- query 16
-- @non_trino=Trino refuses this with TABLE_NOT_FOUND.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER TABLE reject_ice.reject_ns.t ADD COLUMN IF NOT EXISTS extra bigint;

-- query 17
-- @non_trino=Trino refuses this with TABLE_NOT_FOUND.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER TABLE reject_ice.reject_ns.t RENAME COLUMN IF EXISTS id TO new_id;

-- query 18
-- @non_trino=Trino refuses this with TABLE_NOT_FOUND.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER TABLE reject_ice.reject_ns.t DROP COLUMN IF EXISTS id;

-- query 19
-- @non_trino=Trino refuses this with TABLE_NOT_FOUND.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER TABLE reject_ice.reject_ns.t ALTER COLUMN id SET DEFAULT 1;

-- query 20
-- @non_trino=Trino refuses this with TABLE_NOT_FOUND.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER TABLE reject_ice.reject_ns.t ALTER COLUMN id DROP DEFAULT;

-- query 21
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER TABLE IF EXISTS reject_ice.reject_ns.t ALTER COLUMN id SET DATA TYPE bigint;

-- query 22
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER TABLE IF EXISTS reject_ice.reject_ns.t ALTER COLUMN id DROP NOT NULL;

-- query 23
-- @non_trino=Trino refuses this with CATALOG_NOT_FOUND.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER TABLE reject_ice.reject_ns.t SET AUTHORIZATION ROLE reader;

-- query 24
-- @non_trino=Trino refuses this with MISSING_SCHEMA_NAME.
-- @expect_trino_error=INVALID_GRACE_PERIOD,USER_ERROR
CREATE MATERIALIZED VIEW reject_mv GRACE PERIOD INTERVAL - '1' DAY AS SELECT 1 AS x;

-- query 25
-- @non_trino=Trino refuses this with MISSING_SCHEMA_NAME.
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
CREATE MATERIALIZED VIEW reject_mv GRACE PERIOD INTERVAL '1' MONTH WHEN STALE FAIL AS SELECT 1 AS x;

-- query 26
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
CREATE MATERIALIZED VIEW reject_mv COMMENT 42 AS SELECT 1 AS x;

-- query 27
-- @non_trino=Trino refuses this with MISSING_SCHEMA_NAME.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
CREATE VIEW reject_view WITH (a = DEFAULT) AS SELECT 1 AS x;

-- query 28
-- @expect_trino_error=MISSING_SCHEMA_NAME,USER_ERROR
-- @expect_error=[sql.admit.mv_rename_missing_schema] Schema must be specified when session schema is not set
ALTER MATERIALIZED VIEW IF EXISTS reject_mv RENAME TO reject_mv2;

-- query 29
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
ALTER MATERIALIZED VIEW reject_mv EXECUTE optimize WHERE;

-- query 30
-- @non_trino=Trino refuses this with MISSING_SCHEMA_NAME.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER VIEW v RENAME TO w;

-- query 31
-- @non_trino=Trino refuses this with MISSING_SCHEMA_NAME.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER VIEW v REFRESH;

-- query 32
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
CREATE OR REPLACE FUNCTION f(x bigint) RETURNS bigint RETURN x;

-- query 33
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
DROP FUNCTION IF EXISTS f(x bigint);

-- query 34
-- @non_trino=Trino refuses this with TABLE_NOT_FOUND.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
CREATE BRANCH dev IN TABLE reject_ice.reject_ns.t FROM work;

-- query 35
-- @non_trino=Trino refuses this with TABLE_NOT_FOUND.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER BRANCH work IN TABLE reject_ice.reject_ns.t FAST FORWARD TO dev;

-- query 36
-- @non_trino=Trino refuses this with CATALOG_NOT_FOUND.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SHOW BRANCHES FROM TABLE reject_ice.reject_ns.t;

-- query 37
-- @non_trino=Trino refuses this with CATALOG_NOT_FOUND.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
CREATE ROLE reader WITH ADMIN CURRENT_USER IN reject_ice;

-- query 38
-- @non_trino=Trino refuses this with CATALOG_NOT_FOUND.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
DROP ROLE IF EXISTS reader IN reject_ice;

-- query 39
-- @non_trino=Trino refuses this with ROLE_NOT_FOUND.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
GRANT r TO USER u;

-- query 40
-- @non_trino=Trino refuses this with TABLE_NOT_FOUND.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
GRANT SELECT ON TABLE reject_ice.reject_ns.t TO USER u;

-- query 41
-- @non_trino=Trino refuses this with ROLE_NOT_FOUND.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
REVOKE r FROM USER u;

-- query 42
-- @non_trino=Trino refuses this with TABLE_NOT_FOUND.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
REVOKE SELECT ON TABLE reject_ice.reject_ns.t FROM USER u;

-- query 43
-- @non_trino=Trino refuses this with TABLE_NOT_FOUND.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
DENY SELECT ON TABLE reject_ice.reject_ns.t TO USER u;

-- query 44
-- @non_trino=Trino refuses this with TABLE_NOT_FOUND.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SHOW GRANTS ON TABLE reject_ice.reject_ns.t;

-- query 45
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
EXPLAIN (FORMAT GRAPHVIZ) SELECT 1 AS answer;

-- query 46
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
EXPLAIN (FORMAT JSON) INSERT INTO t SELECT 1 AS answer;

-- query 47
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
EXPLAIN (TYPE VALIDATE) DROP TABLE t;

-- query 48
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
EXPLAIN (TYPE IO, FORMAT GRAPHVIZ) SELECT 1 AS answer;

-- query 49
-- @expect_trino_error=MISSING_CATALOG_NAME,USER_ERROR
-- @expect_error=[sql.admit.mv_rename_missing_catalog] Catalog must be specified when session catalog is not set
ALTER MATERIALIZED VIEW IF EXISTS reject_ns.reject_mv RENAME TO reject_mv2;
