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
-- @sequential=true
-- NovaRocks writes the original file and the REST catalog evolves the nested schema.
-- The registered copy and the original file are read by the same native reader.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA IF NOT EXISTS ice_rest_add_files.${case_db};
CREATE TABLE ice_rest_add_files.${case_db}.rwm17c_names_${uuid0} (info ROW(city BIGINT)) WITH (format_version = 2);
CREATE TABLE ice_rest_add_files.${case_db}.rwm17c_old_${uuid0} (id BIGINT, details ROW(flag INTEGER, note VARCHAR, obsolete VARCHAR)) WITH (format_version = 2);
CREATE TABLE ice_rest_add_files.${case_db}.rwm17c_registered_${uuid0} (id BIGINT, details ROW(flag INTEGER, note VARCHAR, obsolete VARCHAR)) WITH (format_version = 2);
CREATE TABLE ice_rest_add_files.${case_db}.rwm17c_required_add_${uuid0} (id BIGINT, details ROW(flag INTEGER, note VARCHAR, obsolete VARCHAR)) WITH (format_version = 2);
CREATE TABLE ice_rest_add_files.${case_db}.rwm17c_required_read_${uuid0} (id BIGINT, details ROW(flag INTEGER, note VARCHAR, obsolete VARCHAR)) WITH (format_version = 2);
CREATE TABLE ice_rest_add_files.${case_db}.rwm17c_mixed_add_${uuid0} (id BIGINT, note VARCHAR) WITH (format_version = 2);
INSERT INTO ice_rest_add_files.${case_db}.rwm17c_old_${uuid0} VALUES
  ROW(1, CAST(ROW(17, 'alpha', 'a') AS ROW(flag INTEGER, note VARCHAR, obsolete VARCHAR))),
  ROW(2, CAST(ROW(22, 'beta', 'b') AS ROW(flag INTEGER, note VARCHAR, obsolete VARCHAR)));
INSERT INTO ice_rest_add_files.${case_db}.rwm17c_required_read_${uuid0} VALUES
  ROW(1, CAST(ROW(17, 'alpha', 'a') AS ROW(flag INTEGER, note VARCHAR, obsolete VARCHAR))),
  ROW(2, CAST(ROW(22, 'beta', 'b') AS ROW(flag INTEGER, note VARCHAR, obsolete VARCHAR)));

-- query 2
-- @result_contains=OBJECTS_READY
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
fixtures="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures"
root='${iceberg_test_warehouse}/rwm17c-nested-${uuid0}'
table() { target="rwm17c_$1_${uuid0}"; shift; python3 "$fixtures/iceberg_table.py" '${iceberg_rest_uri}' '${case_db}' "$target" "$@"; }
store() { python3 "$fixtures/object_store.py" "$@"; }
store copy "$(table old location)/data/" "$root/registered.parquet" "$root/required-add.parquet"
store put --base64 "$fixtures/iceberg-add-files/mixed-field-id.parquet.b64" "$root/mixed-add.parquet"
store put --base64 "$fixtures/iceberg-add-files/names-nested.parquet.b64" "$root/nested.parquet"
store put --base64 "$fixtures/iceberg-add-files/names-dotted.parquet.b64" "$root/dotted.parquet"
for name in old registered; do
  table "$name" move-first details.note
  table "$name" drop-column details.obsolete
  table "$name" add-column details.fresh string
done
for name in required_add required_read; do
  table "$name" add-column details.required_child string!
done

-- query 3
SELECT id, details
FROM ice_rest_add_files.${case_db}.rwm17c_old_${uuid0}
ORDER BY id;

-- query 4
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_registered_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-nested-${uuid0}/registered.parquet', format => 'PARQUET');

-- query 5
SELECT id, details
FROM ice_rest_add_files.${case_db}.rwm17c_registered_${uuid0}
ORDER BY id;

-- query 6
-- @expect_trino_error=CONSTRAINT_VIOLATION,USER_ERROR
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_required_add_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-nested-${uuid0}/required-add.parquet', format => 'PARQUET');

-- query 7
-- @expect_trino_error=GENERIC_USER_ERROR,USER_ERROR
SELECT details FROM ice_rest_add_files.${case_db}.rwm17c_required_read_${uuid0};

-- query 8
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_mixed_add_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-nested-${uuid0}/mixed-add.parquet', format => 'PARQUET');

-- query 9
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_names_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-nested-${uuid0}/dotted.parquet', format => 'PARQUET');

-- query 10
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_names_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-nested-${uuid0}/nested.parquet', format => 'PARQUET');

-- query 11
SELECT info, info.city AS city FROM ice_rest_add_files.${case_db}.rwm17c_names_${uuid0} ORDER BY city NULLS LAST;

-- query 12
SELECT info.city AS city FROM ice_rest_add_files.${case_db}.rwm17c_names_${uuid0} WHERE info.city = 7;

-- query 13
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_names_${uuid0};
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_old_${uuid0};
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_registered_${uuid0};
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_required_add_${uuid0};
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_required_read_${uuid0};
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_mixed_add_${uuid0};
