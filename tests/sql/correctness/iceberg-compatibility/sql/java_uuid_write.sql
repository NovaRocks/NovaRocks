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
-- @result_contains=IRU9_UUID_OK
shell: set -eu
receipt_parent="${XDG_STATE_HOME:-$HOME/.local/state}/novarocks/experiments/iceberg-variant"
mkdir -p "$receipt_parent"
receipt_dir="$(mktemp -d "$receipt_parent/$(date -u +%Y%m%dT%H%M%SZ)-XXXXXX")"
"${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg-variant/run.sh" --mode uuid --namespace ${case_db} --table java_uuid_input_${uuid0} --output "$receipt_dir"

-- query 2
SELECT id,k IS NULL AS key_is_null,k AS uuid_key FROM ice_rest_add_files.${case_db}.java_uuid_input_${uuid0} ORDER BY id;

-- query 3
-- @expect_error=uuid
ALTER TABLE ice_rest_add_files.${case_db}.java_uuid_input_${uuid0} EXECUTE add_equality_delete(columns => ARRAY['k'], rows => ARRAY[ROW(NULL)]);

-- query 4
-- @result_contains=IRU9_UNCHANGED_OK
shell: set -eu
receipt_parent="${XDG_STATE_HOME:-$HOME/.local/state}/novarocks/experiments/iceberg-variant"
mkdir -p "$receipt_parent"
receipt_dir="$(mktemp -d "$receipt_parent/$(date -u +%Y%m%dT%H%M%SZ)-XXXXXX")"
"${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg-variant/run.sh" --mode unchanged --namespace ${case_db} --table java_uuid_input_${uuid0} --output "$receipt_dir"

-- query 5
-- The same UUID is stored in both files and must form a single group.
SELECT k AS uuid_key, COUNT(*) AS key_rows
FROM ice_rest_add_files.${case_db}.java_uuid_input_${uuid0}
GROUP BY k ORDER BY key_rows DESC;

-- query 6
SELECT p.record_count, typeof(p.data.k.min) AS uuid_stat_type
FROM ice_rest_add_files.${case_db}."java_uuid_input_${uuid0}$partitions" p;

-- query 7
-- @skip_result_check=true
INSERT INTO ice_rest_add_files.${case_db}.java_uuid_input_${uuid0} VALUES ROW(4,UUID '00112233-4455-6677-8899-aabbccddeeff');
UPDATE ice_rest_add_files.${case_db}.java_uuid_input_${uuid0} SET id=99 WHERE id=1;

-- query 8
SELECT id,k IS NULL AS key_is_null,k AS uuid_key FROM ice_rest_add_files.${case_db}.java_uuid_input_${uuid0} ORDER BY id;

-- query 9
-- @result_contains=IRU9_UUID_READBACK_OK
shell: set -eu
receipt_parent="${XDG_STATE_HOME:-$HOME/.local/state}/novarocks/experiments/iceberg-variant"
mkdir -p "$receipt_parent"
receipt_dir="$(mktemp -d "$receipt_parent/$(date -u +%Y%m%dT%H%M%SZ)-XXXXXX")"
"${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg-variant/run.sh" --mode observe --namespace ${case_db} --table java_uuid_input_${uuid0} --output "$receipt_dir"

-- query 10
-- @skip_result_check=true
DELETE FROM ice_rest_add_files.${case_db}.java_uuid_input_${uuid0} WHERE id IN (99,3,4);
ALTER TABLE ice_rest_add_files.${case_db}.java_uuid_input_${uuid0} EXECUTE add_equality_delete(columns => ARRAY['id'], rows => ARRAY[ROW(2)]);

-- query 11
SELECT COUNT(*) AS remaining_rows FROM ice_rest_add_files.${case_db}.java_uuid_input_${uuid0};

-- query 12
-- @skip_result_check=true
DROP TABLE ice_rest_add_files.${case_db}.java_uuid_input_${uuid0} ;
