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

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
USE ice_rest.ns_${uuid0};
SET SESSION novarocks_enable_materialized_view_rewrite = false;
CREATE TABLE source_rows (
  rid BIGINT NOT NULL, k BIGINT, include_row BOOLEAN, payload VARCHAR
) WITH (format_version = 3);
-- Keep unchanged excluded rows in separate files from the small change window.
INSERT INTO source_rows
SELECT -id, CAST(NULL AS BIGINT), false, to_hex(sha256(to_utf8(CAST(id AS VARCHAR))))
FROM TABLE(sequence(1, 4096)) AS cold(id);
INSERT INTO source_rows VALUES
  ROW(1, NULL, true, 'delete-null'), ROW(2, 11, true, 'delete-11'),
  ROW(3, NULL, true, 'keep-null'), ROW(4, 42, true, 'keep-42');
CREATE MATERIALIZED VIEW projected_rows AS
SELECT k FROM source_rows WHERE include_row;

-- query 2
-- @result_contains=MV refresh: FirstRefresh
EXPLAIN REFRESH MATERIALIZED VIEW projected_rows;

-- query 3
-- @skip_result_check=true
-- @expect_update_count=4
-- @mv_rest_document_graph=ns_${uuid0}.projected_rows,publications=1,view=true,table-commits=2,full-refreshes=1,source=source_rows,logical-rows=4
REFRESH MATERIALIZED VIEW projected_rows;

-- query 4
-- An unchanged source and definition produce a no-op refresh.
-- @result_contains=MV refresh: NoChange
EXPLAIN REFRESH MATERIALIZED VIEW projected_rows;

-- query 5
-- @skip_result_check=true
-- @expect_update_count=0
-- @mv_rest_document_graph=ns_${uuid0}.projected_rows,publications=1,view=true,table-commits=2,full-refreshes=1,source=source_rows,logical-rows=4
REFRESH MATERIALIZED VIEW projected_rows;

-- query 6
-- @skip_result_check=true
DELETE FROM source_rows WHERE rid IN (1, 2);
INSERT INTO source_rows VALUES ROW(5, 17, true, 'insert-17');

-- query 7
-- @result_contains=MV refresh: ContentLocate
-- @result_contains=ContentLocate estimate:
-- @result_contains=deployment query memory budget:
-- @result_not_contains=ContentLocate unavailable:
EXPLAIN REFRESH MATERIALIZED VIEW projected_rows;

-- query 8
-- @result_contains=MV refresh: FullReplace
-- @result_not_contains=ContentLocate estimate:
SET SESSION ice_rest.incremental_refresh_enabled = false;
EXPLAIN REFRESH MATERIALIZED VIEW projected_rows;

-- query 9
-- @result_contains=MV refresh: ContentLocate
RESET SESSION ice_rest.incremental_refresh_enabled;
EXPLAIN REFRESH MATERIALIZED VIEW projected_rows;

-- query 10
-- @expect_update_count=3
-- @mv_rest_document_graph=ns_${uuid0}.projected_rows,publications=2,view=true,table-commits=3,full-refreshes=1,source=source_rows,logical-rows=3
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW projected_rows;

-- query 11
SELECT k FROM projected_rows ORDER BY k NULLS LAST;

-- query 12
SELECT k FROM source_rows WHERE include_row ORDER BY k NULLS LAST;

-- query 13
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS projected_rows;
DROP TABLE IF EXISTS source_rows;
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0};
