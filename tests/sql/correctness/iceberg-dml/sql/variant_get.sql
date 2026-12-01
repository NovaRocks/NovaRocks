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
-- Test native Variant lookup, conversion, and failure over dynamic row selections.
-- The setup and cleanup use the original empty Iceberg v3 fixture.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA IF NOT EXISTS ice_rest.${case_db};

-- query 2
-- @result_contains=IRU9_EMPTY_INT_OK
shell: set -eu
receipt_parent="${XDG_STATE_HOME:-$HOME/.local/state}/novarocks/experiments/iceberg-variant"
mkdir -p "$receipt_parent"
receipt_dir="$(mktemp -d "$receipt_parent/$(date -u +%Y%m%dT%H%M%SZ)-XXXXXX")"
"${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg-variant/run.sh" --mode empty-int --namespace ${case_db} --table t_variant_get --output "$receipt_dir" >"$receipt_dir/run.log"
cat "$receipt_dir/run.log" >&2
grep -E '^IRU9_(EMPTY_INT_OK|FIXTURE_COMPLETE)' "$receipt_dir/run.log"

-- query 3
-- typed extraction; missing path / SQL NULL / unconvertible-cast
-- rows are NULL; the UNION assigns the SQL NULL the other rows' Variant type.
-- Numeric conversion rounds 1.5 to 2.
WITH source_values AS (
  SELECT 1 AS id, CAST(JSON '{"a":1,"b":"x"}' AS VARIANT) AS v
  UNION ALL SELECT 2, CAST(JSON '{"a":99,"b":"y"}' AS VARIANT)
  UNION ALL SELECT 3, CAST(JSON '{"b":"no-a"}' AS VARIANT)
  UNION ALL SELECT 4, CAST(JSON '{"a":1.5}' AS VARIANT)
  UNION ALL SELECT 5, NULL
  UNION ALL SELECT 6, CAST(JSON '{"a":"abc"}' AS VARIANT)
)
SELECT id, TRY(CAST(v['a'] AS BIGINT)) AS extracted_value FROM source_values ORDER BY id;

-- query 4
-- Strict extraction rounds the double value and excludes the invalid row.
WITH source_values AS (
  SELECT 1 AS id, CAST(JSON '{"a":1,"b":"x"}' AS VARIANT) AS v
  UNION ALL SELECT 2, CAST(JSON '{"a":99,"b":"y"}' AS VARIANT)
  UNION ALL SELECT 3, CAST(JSON '{"b":"no-a"}' AS VARIANT)
  UNION ALL SELECT 4, CAST(JSON '{"a":1.5}' AS VARIANT)
  UNION ALL SELECT 5, NULL
  UNION ALL SELECT 6, CAST(JSON '{"a":"abc"}' AS VARIANT)
)
SELECT id, CAST(v['a'] AS BIGINT) AS extracted_value FROM source_values WHERE id <= 4 ORDER BY id;

-- query 5
-- strict extraction over a genuinely unconvertible row must fail.
-- @expect_error=cast
WITH source_values AS (
  SELECT 1 AS id, CAST(JSON '{"a":1,"b":"x"}' AS VARIANT) AS v
  UNION ALL SELECT 2, CAST(JSON '{"a":99,"b":"y"}' AS VARIANT)
  UNION ALL SELECT 3, CAST(JSON '{"b":"no-a"}' AS VARIANT)
  UNION ALL SELECT 4, CAST(JSON '{"a":1.5}' AS VARIANT)
  UNION ALL SELECT 5, NULL
  UNION ALL SELECT 6, CAST(JSON '{"a":"abc"}' AS VARIANT)
)
SELECT CAST(v['a'] AS BIGINT) FROM source_values WHERE id = 6;

-- query 6
-- Filter through a guarded conversion of a Variant child.
WITH source_values AS (
  SELECT 1 AS id, CAST(JSON '{"a":1,"b":"x"}' AS VARIANT) AS v
  UNION ALL SELECT 2, CAST(JSON '{"a":99,"b":"y"}' AS VARIANT)
  UNION ALL SELECT 3, CAST(JSON '{"b":"no-a"}' AS VARIANT)
  UNION ALL SELECT 4, CAST(JSON '{"a":1.5}' AS VARIANT)
  UNION ALL SELECT 5, NULL
  UNION ALL SELECT 6, CAST(JSON '{"a":"abc"}' AS VARIANT)
)
SELECT id FROM source_values WHERE TRY(CAST(v['a'] AS BIGINT)) = 99 ORDER BY id;

-- query 7
-- A selected Variant child retains its nominal type.
WITH source_values AS (
  SELECT 1 AS id, CAST(JSON '{"a":1,"b":"x"}' AS VARIANT) AS v
  UNION ALL SELECT 2, CAST(JSON '{"a":99,"b":"y"}' AS VARIANT)
  UNION ALL SELECT 3, CAST(JSON '{"b":"no-a"}' AS VARIANT)
  UNION ALL SELECT 4, CAST(JSON '{"a":1.5}' AS VARIANT)
  UNION ALL SELECT 5, NULL
  UNION ALL SELECT 6, CAST(JSON '{"a":"abc"}' AS VARIANT)
)
SELECT id, typeof(v['a']) AS child_type FROM source_values WHERE id <= 2 ORDER BY id;

-- query 8
-- Guarded predicate over missing-path and SQL NULL rows.
WITH source_values AS (
  SELECT 1 AS id, CAST(JSON '{"a":1,"b":"x"}' AS VARIANT) AS v
  UNION ALL SELECT 2, CAST(JSON '{"a":99,"b":"y"}' AS VARIANT)
  UNION ALL SELECT 3, CAST(JSON '{"b":"no-a"}' AS VARIANT)
  UNION ALL SELECT 4, CAST(JSON '{"a":1.5}' AS VARIANT)
  UNION ALL SELECT 5, NULL
  UNION ALL SELECT 6, CAST(JSON '{"a":"abc"}' AS VARIANT)
)
SELECT id FROM source_values WHERE TRY(CAST(v['a'] AS BIGINT)) > 5 ORDER BY id;

-- query 9
-- string extraction.
WITH source_values AS (
  SELECT 1 AS id, CAST(JSON '{"a":1,"b":"x"}' AS VARIANT) AS v
  UNION ALL SELECT 2, CAST(JSON '{"a":99,"b":"y"}' AS VARIANT)
  UNION ALL SELECT 3, CAST(JSON '{"b":"no-a"}' AS VARIANT)
  UNION ALL SELECT 4, CAST(JSON '{"a":1.5}' AS VARIANT)
  UNION ALL SELECT 5, NULL
  UNION ALL SELECT 6, CAST(JSON '{"a":"abc"}' AS VARIANT)
)
SELECT id, CAST(v['b'] AS VARCHAR) AS string_value FROM source_values WHERE id <= 3 ORDER BY id;

-- query 10
-- @skip_result_check=true
DROP TABLE ice_rest.${case_db}.t_variant_get ;
DROP SCHEMA ice_rest.${case_db};
