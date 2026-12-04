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
-- @tags=iceberg,mv,content_apply,runtime_filter

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
USE ice_rest.ns_${uuid0};
SET SESSION novarocks_enable_materialized_view_rewrite = false;
CREATE TABLE source_rows (
  rid BIGINT NOT NULL, k BIGINT, include_row BOOLEAN, payload VARCHAR
) WITH (format_version = 3);
INSERT INTO source_rows
SELECT -id, CAST(NULL AS BIGINT), false, to_hex(sha256(to_utf8(CAST(id AS VARCHAR))))
FROM TABLE(sequence(1, 4096)) AS cold(id);
INSERT INTO source_rows VALUES
  ROW(1, NULL, true, 'delete-null'), ROW(2, 11, true, 'delete-11'),
  ROW(3, NULL, true, 'keep-null'), ROW(4, 42, true, 'keep-42');
-- The unpartitioned source cannot supply an aligned partition replacement.
-- The targets' identity partitions write the 42 and NULL keys in different files.
CREATE MATERIALIZED VIEW with_demand WITH (partitioning = ARRAY['k']) AS
SELECT k FROM source_rows WHERE include_row;
CREATE MATERIALIZED VIEW without_demand WITH (partitioning = ARRAY['k']) AS
SELECT k FROM source_rows WHERE include_row;
REFRESH MATERIALIZED VIEW with_demand;
REFRESH MATERIALIZED VIEW without_demand;

-- query 2
-- @skip_result_check=true
DELETE FROM source_rows WHERE rid IN (1, 2);
INSERT INTO source_rows VALUES ROW(5, 17, true, 'insert-17');

-- query 3
-- @skip_result_check=true
-- @result_contains=MV refresh: ContentLocate
-- @result_contains=MV optimizer cost ContentLocate:
-- @result_contains=exact change-window volume, source and target manifests
-- @result_contains=MV optimizer cost FullReplace:
-- @result_contains=complete source manifests
-- @result_contains=deployment query memory budget:
EXPLAIN REFRESH MATERIALIZED VIEW with_demand;

-- query 4
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW with_demand;

-- query 5
-- @imv_equivalence_check=with_demand
SELECT k FROM with_demand ORDER BY k NULLS FIRST;

-- query 6
-- @skip_result_check=true
-- @result_contains=MV refresh: ContentLocate
EXPLAIN REFRESH MATERIALIZED VIEW without_demand;

-- query 7
-- @skip_result_check=true
-- The single original reducer can publish from any of the live backend slots.
-- @query_lifecycle_fault=runtime-filter-feedback-unavailable,0
-- @query_lifecycle_fault=runtime-filter-feedback-unavailable,1
-- @query_lifecycle_fault=runtime-filter-feedback-unavailable,2
-- @be_log_contains=NOVAROCKS_TASK_RUNTIME_FILTER_FEEDBACK_UNAVAILABLE
REFRESH MATERIALIZED VIEW without_demand;

-- query 8
-- @imv_equivalence_check=without_demand
SELECT k FROM without_demand ORDER BY k NULLS FIRST;

-- query 9
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS without_demand;
DROP MATERIALIZED VIEW IF EXISTS with_demand;
DROP TABLE IF EXISTS source_rows;
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0};
