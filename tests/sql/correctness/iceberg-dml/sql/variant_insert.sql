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

-- query 2
-- @result_contains=IRU9_EMPTY_INT_OK
shell: set -eu
receipt_parent="${XDG_STATE_HOME:-$HOME/.local/state}/novarocks/experiments/iceberg-variant"
mkdir -p "$receipt_parent"
receipt_dir="$(mktemp -d "$receipt_parent/$(date -u +%Y%m%dT%H%M%SZ)-XXXXXX")"
"${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg-variant/run.sh" --mode empty-int --namespace iru9_${uuid0} --table t_v3_variant --output "$receipt_dir" >"$receipt_dir/run.log"
cat "$receipt_dir/run.log" >&2
grep -E '^IRU9_(EMPTY_INT_OK|FIXTURE_COMPLETE)' "$receipt_dir/run.log"

-- query 3
-- @expect_error_tier=drift
-- @expect_error=Iceberg Variant writes are not supported
INSERT INTO ice_rest.iru9_${uuid0}.t_v3_variant VALUES
  ROW(1, json_parse('{"a":1,"b":"x"}')),
  ROW(2, json_parse('[10,20,30]')),
  ROW(3, json_parse('null')),
  ROW(4, NULL);

-- query 4
SELECT variant_typeof(json_parse('{"a":1}')) AS object_kind,
       variant_typeof(json_parse('[10,20,30]')) AS array_kind,
       variant_typeof(json_parse('null')) AS variant_null_kind,
       variant_typeof(CAST(NULL AS VARIANT)) AS sql_null_kind,
       json_parse('null') IS NULL AS variant_is_sql_null,
       CAST(NULL AS VARIANT) IS NULL AS sql_is_null;

-- query 5
SELECT get_json_string(json_parse('{"a":1,"b":"x"}'), '$.b') AS b;

-- query 6
SELECT COUNT(*) AS remaining_rows FROM ice_rest.iru9_${uuid0}.t_v3_variant;

-- query 7
-- @skip_result_check=true
DROP TABLE ice_rest.iru9_${uuid0}.t_v3_variant ;
