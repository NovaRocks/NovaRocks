-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements. See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership. The ASF licenses this file
-- to you under the Apache License, Version 2.0 (the
-- "License"); you may not use this file except in compliance
-- with the License. You may obtain a copy of the License at
--
-- http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing,
-- software distributed under the License is distributed on an
-- "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
-- KIND, either express or implied. See the License for the
-- specific language governing permissions and limitations
-- under the License.

-- @order_sensitive=true
-- @sequential=true
-- @expect_error_tier=drift

-- query 1
-- @result_contains=IRU9_NESTED_OK
shell: set -eu
receipt_parent="${XDG_STATE_HOME:-$HOME/.local/state}/novarocks/experiments/iceberg-variant"
mkdir -p "$receipt_parent"
receipt_dir="$(mktemp -d "$receipt_parent/$(date -u +%Y%m%dT%H%M%SZ)-XXXXXX")"
"${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg-variant/run.sh" --mode nested --namespace ${case_db} --table java_variant_nested_${uuid0} --output "$receipt_dir"

-- query 2
SELECT id FROM ice_rest_add_files.${case_db}.java_variant_nested_${uuid0} ORDER BY id;

-- query 3
SELECT id, CAST(st.v AS INTEGER) AS n FROM ice_rest_add_files.${case_db}.java_variant_nested_${uuid0} ORDER BY id;

-- query 4
-- @skip_result_check=true
INSERT INTO ice_rest_add_files.${case_db}.java_variant_nested_${uuid0} VALUES ROW(2,NULL);
UPDATE ice_rest_add_files.${case_db}.java_variant_nested_${uuid0} SET id=11 WHERE id=1;

-- query 5
SELECT id, CAST(st.v AS INTEGER) AS n FROM ice_rest_add_files.${case_db}.java_variant_nested_${uuid0} ORDER BY id;

-- query 6
-- @result_contains=IRU9_NESTED_READBACK_OK
shell: set -eu
receipt_parent="${XDG_STATE_HOME:-$HOME/.local/state}/novarocks/experiments/iceberg-variant"
mkdir -p "$receipt_parent"
receipt_dir="$(mktemp -d "$receipt_parent/$(date -u +%Y%m%dT%H%M%SZ)-XXXXXX")"
"${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg-variant/run.sh" --mode observe --namespace ${case_db} --table java_variant_nested_${uuid0} --output "$receipt_dir"

-- query 7
-- @skip_result_check=true
DROP TABLE ice_rest_add_files.${case_db}.java_variant_nested_${uuid0} ;
