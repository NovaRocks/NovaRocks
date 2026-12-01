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
-- Variant writes fail before staging; scalar expressions retain their value domains.
-- query 1
-- @skip_result_check=true
CREATE SCHEMA IF NOT EXISTS ice_rest.${case_db};

-- query 2
-- @result_contains=IRU9_EMPTY_INT_OK
shell: set -eu
receipt_parent="${XDG_STATE_HOME:-$HOME/.local/state}/novarocks/experiments/iceberg-variant"
mkdir -p "$receipt_parent"
receipt_dir="$(mktemp -d "$receipt_parent/$(date -u +%Y%m%dT%H%M%SZ)-XXXXXX")"
"${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg-variant/run.sh" --mode empty-int --namespace ${case_db} --table t_v3_variant --output "$receipt_dir" >"$receipt_dir/run.log"
cat "$receipt_dir/run.log" >&2
grep -E '^IRU9_(EMPTY_INT_OK|FIXTURE_COMPLETE)' "$receipt_dir/run.log"

-- query 3
-- @expect_error_tier=drift
-- @expect_error=Iceberg Variant writes are not supported
INSERT INTO ice_rest.${case_db}.t_v3_variant VALUES
  ROW(1, CAST(JSON '{"a":1,"b":"x"}' AS VARIANT)),
  ROW(2, CAST(JSON '[10,20,30]' AS VARIANT)),
  ROW(3, CAST(JSON 'null' AS VARIANT)),
  ROW(4, NULL);

-- query 4
SELECT json_format(CAST(CAST(JSON '{"a":1}' AS VARIANT) AS JSON)) AS object_value,
       json_format(CAST(CAST(JSON '[10,20,30]' AS VARIANT) AS JSON)) AS array_value,
       variant_is_null(CAST(JSON 'null' AS VARIANT)) AS embedded_null,
       variant_is_null(CAST(NULL AS VARIANT)) AS sql_null_value,
       CAST(JSON 'null' AS VARIANT) IS NULL AS variant_is_sql_null,
       CAST(NULL AS VARIANT) IS NULL AS sql_is_null;

-- query 5
SELECT get_json_string(json_parse('{"a":1,"b":"x"}'), '$.b') AS b;

-- query 6
SELECT COUNT(*) AS remaining_rows FROM ice_rest.${case_db}.t_v3_variant;

-- query 7
-- @skip_result_check=true
DROP TABLE ice_rest.${case_db}.t_v3_variant ;
DROP SCHEMA ice_rest.${case_db};
