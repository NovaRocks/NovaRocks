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
-- @tags=mv,iceberg,visible_bag,recursive_schema,required,map_order
-- This case proves recursive schema bindings and ordered content bags.
-- Dictionary/plain page evidence belongs to the separate original encoding case.
-- Source and target content bags are independently checked in Spark, including
-- nullable/empty recursive values and array order; native refresh owns apply.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA IF NOT EXISTS ice_rest_mv.${case_db};

-- query 2
-- @skip_result_check=true
-- @result_contains=RECURSIVE_SOURCE_READY
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
"$workspace/tests/sql/fixtures/mv-visible-content-encodings/run.sh" \
  recursive initialize "${case_db}" "$workspace/logs/sql-mv-content-interop/${uuid0}" "${iceberg_rest_mv_uri}"

-- query 3
-- @skip_result_check=true
USE ice_rest_mv.${case_db};
SET SESSION novarocks_enable_materialized_view_rewrite = false;
CREATE MATERIALIZED VIEW recursive_mv AS
SELECT label, payload, ordered FROM recursive_source;
REFRESH MATERIALIZED VIEW recursive_mv;

-- query 4
-- @skip_result_check=true
-- @result_contains=RECURSIVE_MV_OBSERVED
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
"$workspace/tests/sql/fixtures/mv-visible-content-encodings/run.sh" \
  recursive initial "${case_db}" "$workspace/logs/sql-mv-content-interop/${uuid0}" "${iceberg_rest_mv_uri}"

-- query 5
-- @skip_result_check=true
-- @result_contains=RECURSIVE_SOURCE_CHANGED
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
"$workspace/tests/sql/fixtures/mv-visible-content-encodings/run.sh" \
  recursive mutate "${case_db}" "$workspace/logs/sql-mv-content-interop/${uuid0}" "${iceberg_rest_mv_uri}"

-- query 6
-- @skip_result_check=true
-- @result_contains=MV refresh: ContentLocate
EXPLAIN REFRESH MATERIALIZED VIEW recursive_mv;
REFRESH MATERIALIZED VIEW recursive_mv;

-- query 7
-- @skip_result_check=true
-- @result_contains=RECURSIVE_MV_OBSERVED
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
"$workspace/tests/sql/fixtures/mv-visible-content-encodings/run.sh" \
  recursive incremental "${case_db}" "$workspace/logs/sql-mv-content-interop/${uuid0}" "${iceberg_rest_mv_uri}"

-- query 8
-- @result_contains=MV_SOURCE_ENDPOINT_ADVANCED
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
"$workspace/tests/sql/fixtures/mv-visible-content-encodings/run.sh" \
  recursive advance-source "${case_db}" "$workspace/logs/sql-mv-content-interop/${uuid0}" "${iceberg_rest_mv_uri}"

-- query 9
-- @skip_result_check=true
-- @result_contains=MV refresh: FullReplace
SET SESSION "ice_rest_mv".incremental_refresh_enabled = false;
EXPLAIN REFRESH MATERIALIZED VIEW recursive_mv;
REFRESH MATERIALIZED VIEW recursive_mv;
RESET SESSION "ice_rest_mv".incremental_refresh_enabled;

-- query 10
-- @skip_result_check=true
-- @result_contains=RECURSIVE_MV_OBSERVED
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
"$workspace/tests/sql/fixtures/mv-visible-content-encodings/run.sh" \
  recursive full "${case_db}" "$workspace/logs/sql-mv-content-interop/${uuid0}" "${iceberg_rest_mv_uri}"

-- query 11
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS ice_rest_mv.${case_db}.recursive_mv;
DROP TABLE IF EXISTS ice_rest_mv.${case_db}.recursive_source;
DROP SCHEMA IF EXISTS ice_rest_mv.${case_db};
