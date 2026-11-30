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
-- @order_sensitive=true
-- @tags=iceberg,mv,content_apply,enumeration_coverage

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
USE ice_rest.ns_${uuid0};
SET SESSION enable_materialized_view_rewrite = false;
CREATE TABLE source_rows (
  rid BIGINT NOT NULL, k BIGINT, include_row BOOLEAN, payload VARCHAR
) WITH (format_version = 3);
INSERT INTO source_rows
SELECT -id, CAST(NULL AS BIGINT), false, to_hex(sha256(to_utf8(CAST(id AS VARCHAR))))
FROM TABLE(sequence(1, 4096)) AS cold(id);
INSERT INTO source_rows VALUES ROW(1, 10, true, 'old'), ROW(2, 20, true, 'kept');
CREATE MATERIALIZED VIEW verified_mv AS SELECT k FROM source_rows WHERE include_row;
REFRESH MATERIALIZED VIEW verified_mv;

-- query 2
-- @skip_result_check=true
DELETE FROM source_rows WHERE rid = 1;
INSERT INTO source_rows VALUES ROW(3, 30, true, 'lost');

-- query 3
-- @skip_result_check=true
-- @result_contains=MV refresh: ContentLocate
EXPLAIN REFRESH MATERIALIZED VIEW verified_mv;

-- query 4
-- @retry_count=1
-- @query_lifecycle_fault=mv-content-target-enumeration-close,0
-- @expect_error=MV refresh did not prove complete scan enumeration and delivery
REFRESH MATERIALIZED VIEW verified_mv;

-- query 5
SELECT k FROM verified_mv ORDER BY k;

-- query 6
-- @skip_result_check=true
-- @result_contains=MV refresh: StrictRecovery
EXPLAIN REFRESH MATERIALIZED VIEW verified_mv;

-- query 7
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW verified_mv;

-- query 8
-- @imv_equivalence_check=verified_mv
SELECT k FROM verified_mv ORDER BY k;

-- query 9
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS verified_mv;
DROP TABLE IF EXISTS source_rows;
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0};
