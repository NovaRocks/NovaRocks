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
-- Copies of a field-ID-bearing file lie under fixed source keys. ADD FILES owns
-- its registered paths after commit and the independent targets never share paths.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA IF NOT EXISTS ice_rest_add_files.${case_db};
CREATE TABLE ice_rest_add_files.${case_db}.rwm17c_source_${uuid0} (id BIGINT, note VARCHAR) WITH (format_version = 2);
INSERT INTO ice_rest_add_files.${case_db}.rwm17c_source_${uuid0} VALUES ROW(11, 'alpha'), ROW(22, 'beta');
CREATE TABLE ice_rest_add_files.${case_db}.rwm17c_null_source_${uuid0} (id BIGINT, note VARCHAR) WITH (format_version = 2);
INSERT INTO ice_rest_add_files.${case_db}.rwm17c_null_source_${uuid0} VALUES ROW(NULL, 'null-value');
CREATE TABLE ice_rest_add_files.${case_db}.rwm17c_date_source_${uuid0} (v DATE) WITH (format_version = 2);
INSERT INTO ice_rest_add_files.${case_db}.rwm17c_date_source_${uuid0} VALUES DATE '2000-02-29';
CREATE TABLE ice_rest_add_files.${case_db}.rwm17c_int_source_${uuid0} (v INT) WITH (format_version = 2);
INSERT INTO ice_rest_add_files.${case_db}.rwm17c_int_source_${uuid0} VALUES 42;

-- query 2
-- @result_contains=OBJECTS_READY
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
fixtures="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures"
root='${iceberg_test_warehouse}/rwm17c-rest-${uuid0}'
table() { python3 "$fixtures/iceberg_table.py" '${iceberg_rest_uri}' '${case_db}' "$@"; }
store() { python3 "$fixtures/object_store.py" "$@"; }
store copy "$(table rwm17c_source_${uuid0} location)/data/" \
  "$root/flat/top.data" "$root/single/_one.parquet" \
  "$root/include/top.parquet" "$root/include/nested/more.parquet" \
  "$root/skip/top.parquet" "$root/skip/nested/more.parquet" \
  "$root/fail/top.parquet" "$root/fail/nested/more.parquet" \
  "$root/legacy/01-embedded.parquet" "$root/partial/01-valid.parquet" \
  "$root/identity/01-embedded.parquet" "$root/mixed/z/nested.parquet" "$root/v1/top.parquet" \
  "$root/foreign/top.parquet" "$root/incompatible/top.parquet" "$root/missing-column/top.parquet"
store copy "$(table rwm17c_null_source_${uuid0} location)/data/" "$root/nullable/top.parquet"
store copy "$(table rwm17c_date_source_${uuid0} location)/data/" "$root/date/top.parquet"
store copy "$(table rwm17c_int_source_${uuid0} location)/data/" "$root/int/top.parquet"
invalid="$(mktemp "${TMPDIR:-/tmp}/novarocks-add-files-XXXXXX")"
trap 'rm -f "$invalid"' EXIT
printf 'not Parquet' > "$invalid"
store put "$invalid" \
  "$root/flat/_SUCCESS" "$root/include/_temporary/hidden.bin" "$root/include/.dot" \
  "$root/include/nested/_temporary/hidden" "$root/empty/_SUCCESS" \
  "$root/bad/top.parquet" "$root/mixed/a.bad"
store put --base64 "$fixtures/iceberg-add-files/no-field-id.parquet.b64" "$root/no-id/part.parquet" "$root/identity/02-unmapped.parquet" \
  "$root/legacy/02-unmapped.parquet" "$root/first/plain.parquet"
store put --base64 "$fixtures/iceberg-add-files/mixed-field-id.parquet.b64" "$root/partial/02-partial.parquet"
store put --base64 "$fixtures/iceberg-add-files/names-lower.parquet.b64" "$root/evolve/a.parquet" "$root/missing/a.parquet"
store put --base64 "$fixtures/iceberg-add-files/names-renamed.parquet.b64" "$root/evolve/b.parquet" "$root/missing/b.parquet"
store put --base64 "$fixtures/iceberg-add-files/names-upper.parquet.b64" "$root/case/first.parquet" "$root/case/again.parquet"
table rwm17c_missing_${uuid0} create b long --property format-version=2 \
  --property 'schema.name-mapping.default=[{"field-id":1,"names":["a"]},{"names":["unused"]}]'
table rwm17c_main_${uuid0} create id long note string --property format-version=2 \
  --property 'schema.name-mapping.default=[{"field-id":1,"names":["id","old_id"]},{"field-id":2,"names":["note","old_note"]}]'

-- query 3
-- @skip_result_check=true
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_source_${uuid0};
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_null_source_${uuid0};
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_date_source_${uuid0};
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_int_source_${uuid0};
CREATE TABLE ice_rest_add_files.${case_db}.rwm17c_timestamp_${uuid0} (v TIMESTAMP(6)) WITH (format_version = 2);
CREATE TABLE ice_rest_add_files.${case_db}.rwm17c_long_${uuid0} (v BIGINT) WITH (format_version = 2);

-- query 4
CREATE TABLE ice_rest_add_files.${case_db}.rwm17c_write_control_${uuid0} (id BIGINT) WITH (format_version = 2);

-- query 5
-- @statement_stats=nodes>=1
-- @statement_stats=physicalWrittenBytes>0
-- @expect_update_count=1
INSERT INTO ice_rest_add_files.${case_db}.rwm17c_write_control_${uuid0} VALUES ROW(1);

-- query 6
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_write_control_${uuid0};

-- query 7


-- query 8
-- @expect_trino_error=PERMISSION_DENIED,USER_ERROR
ALTER TABLE ice_rest.${case_db}.rwm17c_main_${uuid0} EXECUTE add_files();

-- query 9
-- @expect_trino_error=INVALID_PROCEDURE_ARGUMENT,USER_ERROR
ALTER TABLE ice_rest.${case_db}.rwm17c_main_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/flat/', format => 'TEXTFILE');

-- query 10


-- query 11
-- @expect_trino_error=INVALID_PROCEDURE_ARGUMENT,USER_ERROR
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_main_${uuid0} EXECUTE add_files();

-- query 12
-- @expect_trino_error=INVALID_PROCEDURE_ARGUMENT,USER_ERROR
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_main_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/does-not-exist');

-- query 13
-- @expect_trino_error=INVALID_PROCEDURE_ARGUMENT,USER_ERROR
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_main_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/flat', format => 'argl');

-- query 14
-- @expect_trino_error=INVALID_PROCEDURE_ARGUMENT,USER_ERROR
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_main_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/flat', format => 'TEXTFILE');

-- query 15
-- @expect_trino_error=INVALID_PROCEDURE_ARGUMENT,USER_ERROR
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_main_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/flat', format => 'PARQUET', recursive_directory => 'invalid');

-- query 16
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_main_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/does-not-exist', format => 'ORC');

-- query 17
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_main_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/does-not-exist', format => 'AVRO');

-- query 18
CREATE TABLE ice_rest_add_files.${case_db}.rwm17c_partitioned_${uuid0} (id BIGINT, note VARCHAR) WITH (format_version = 2, partitioning = ARRAY['id']);
CREATE TABLE ice_rest_add_files.${case_db}.rwm17c_single_${uuid0} (id BIGINT, note VARCHAR) WITH (format_version = 2);
CREATE TABLE ice_rest_add_files.${case_db}.rwm17c_include_${uuid0} (id BIGINT, note VARCHAR) WITH (format_version = 2);
CREATE TABLE ice_rest_add_files.${case_db}.rwm17c_skip_${uuid0} (id BIGINT, note VARCHAR) WITH (format_version = 2);
CREATE TABLE ice_rest_add_files.${case_db}.rwm17c_fail_${uuid0} (id BIGINT, note VARCHAR) WITH (format_version = 2);
CREATE TABLE ice_rest_add_files.${case_db}.rwm17c_bad_${uuid0} (id BIGINT, note VARCHAR) WITH (format_version = 2);
CREATE TABLE ice_rest_add_files.${case_db}.rwm17c_mixed_${uuid0} (id BIGINT, note VARCHAR) WITH (format_version = 2);
CREATE TABLE ice_rest_add_files.${case_db}.rwm17c_empty_${uuid0} (id BIGINT, note VARCHAR) WITH (format_version = 2);
CREATE TABLE ice_rest_add_files.${case_db}.rwm17c_not_null_${uuid0} (id BIGINT NOT NULL, note VARCHAR) WITH (format_version = 2);
CREATE TABLE ice_rest_add_files.${case_db}.rwm17c_missing_column_${uuid0} (id BIGINT, note VARCHAR, required_col BIGINT NOT NULL) WITH (format_version = 2);
CREATE TABLE ice_rest_add_files.${case_db}.rwm17c_incompatible_${uuid0} (id VARCHAR, note VARCHAR) WITH (format_version = 2);
CREATE TABLE ice_rest_add_files.${case_db}.rwm17c_v1_${uuid0} (id BIGINT, note VARCHAR) WITH (format_version = 1);
CREATE TABLE ice_rest_add_files.${case_db}.rwm17c_evolve_${uuid0} (a BIGINT) WITH (format_version = 2);
CREATE TABLE ice_rest_add_files.${case_db}.rwm17c_case_${uuid0} (a BIGINT) WITH (format_version = 1);

-- query 19
-- @expect_trino_error=INVALID_PROCEDURE_ARGUMENT,USER_ERROR
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_partitioned_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/flat', format => 'PARQUET');

-- query 20
-- @expect_trino_error=NOT_FOUND,USER_ERROR
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_main_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/does-not-exist', format => 'PARQUET');

-- query 21
-- @statement_stats=nodes=0
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_main_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/no-id', format => 'PARQUET');

-- query 22
-- @statement_stats=nodes=0
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_main_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/flat/', format => 'PARQUET');

-- query 23
SELECT id, note FROM ice_rest_add_files.${case_db}.rwm17c_main_${uuid0} ORDER BY id, note;

-- query 24
-- @expect_trino_error=ICEBERG_COMMIT_ERROR,EXTERNAL
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_main_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/flat', format => 'PARQUET');

-- query 25
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_single_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/single/_one.parquet', format => 'PARQUET');

-- query 26
SELECT id, note FROM ice_rest_add_files.${case_db}.rwm17c_single_${uuid0} ORDER BY id, note;

-- query 27
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_include_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/include/', format => 'PARQUET', recursive_directory => 'TRUE');

-- query 28
SELECT id, note FROM ice_rest_add_files.${case_db}.rwm17c_include_${uuid0} ORDER BY id, note;

-- query 29
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_skip_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/skip/', format => 'PARQUET', recursive_directory => 'FALSE');

-- query 30
SELECT id, note FROM ice_rest_add_files.${case_db}.rwm17c_skip_${uuid0} ORDER BY id, note;

-- query 31
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_fail_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/fail/', format => 'PARQUET', recursive_directory => 'FAIL');

-- query 32
-- @expect_trino_error=ICEBERG_COMMIT_ERROR,EXTERNAL
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_mixed_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/mixed/', format => 'PARQUET', recursive_directory => 'FAIL');

-- query 33
-- @expect_trino_error=ICEBERG_COMMIT_ERROR,EXTERNAL
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_bad_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/bad', format => 'PARQUET');

-- query 34
-- @expect_trino_error=CONSTRAINT_VIOLATION,USER_ERROR
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_not_null_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/nullable', format => 'PARQUET');

-- query 35
-- @expect_trino_error=CONSTRAINT_VIOLATION,USER_ERROR
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_missing_column_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/missing-column', format => 'PARQUET');

-- query 36
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_incompatible_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/incompatible', format => 'PARQUET');

-- query 37
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_empty_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/empty/', format => 'PARQUET');

-- query 38
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_v1_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/v1', format => 'PARQUET');

-- query 39
SELECT id, note FROM ice_rest_add_files.${case_db}.rwm17c_v1_${uuid0} ORDER BY id, note;

-- query 40
SELECT (SELECT count(*) FROM ice_rest_add_files.${case_db}.rwm17c_fail_${uuid0}) AS fail_rows, (SELECT count(*) FROM ice_rest_add_files.${case_db}.rwm17c_mixed_${uuid0}) AS mixed_rows, (SELECT count(*) FROM ice_rest_add_files.${case_db}.rwm17c_bad_${uuid0}) AS bad_rows, (SELECT count(*) FROM ice_rest_add_files.${case_db}.rwm17c_not_null_${uuid0}) AS null_rows, (SELECT count(*) FROM ice_rest_add_files.${case_db}.rwm17c_missing_column_${uuid0}) AS missing_rows, (SELECT count(*) FROM ice_rest_add_files.${case_db}.rwm17c_incompatible_${uuid0}) AS incompatible_rows;

-- query 41
-- @result_contains=RWM17C_REST_MAPPING_AND_EMPTY_APPEND_VERIFIED
shell: python3 - '${iceberg_rest_uri}/v1/namespaces/${case_db}/tables' '${uuid0}' <<'PYTHON'
import json
import sys
from urllib.request import urlopen


def metadata(name):
    with urlopen(f"{sys.argv[1]}/rwm17c_{name}_{sys.argv[2]}", timeout=15) as response:
        return json.load(response)["metadata"]


assert json.loads(metadata("main")["properties"]["schema.name-mapping.default"]) == [
    {"field-id": 1, "names": ["id", "old_id"]}, {"field-id": 2, "names": ["note", "old_note"]}]
key = "schema.name-mapping.default"
assert json.loads(metadata("empty")["properties"][key]) == [
    {"field-id": 1, "names": ["id"]}, {"field-id": 2, "names": ["note"]}]
assert json.loads(metadata("v1")["properties"][key])[0]["names"] == ["id"]
creation, append = metadata("empty")["snapshots"]
assert creation.get("parent-snapshot-id") is None
assert append["parent-snapshot-id"] == creation["snapshot-id"]
assert append["summary"]["operation"] == "append"
assert append["summary"]["total-data-files"] == append["summary"]["total-records"] == "0"
print("RWM17C_REST_MAPPING_AND_EMPTY_APPEND_VERIFIED")
PYTHON

-- query 42
-- @skip_result_check=true
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_main_${uuid0} RENAME COLUMN id TO renamed;
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_main_${uuid0} ADD COLUMN fee INTEGER;
CREATE TABLE ice_rest_add_files.${case_db}.rwm17c_foreign_${uuid0} (id BIGINT) WITH (format_version = 2);

-- query 43
SELECT renamed, note, fee FROM ice_rest_add_files.${case_db}.rwm17c_main_${uuid0} ORDER BY renamed;

-- query 44
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_foreign_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/foreign', format => 'PARQUET');

-- query 45
-- @statement_stats=nodes=0
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_bad_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/identity', format => 'PARQUET');

-- query 46
-- @statement_stats=nodes=0
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_main_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/legacy', format => 'PARQUET');

-- query 47
-- @result_contains=MAPPING_EVOLUTION_OK
shell: python3 - '${iceberg_rest_uri}/v1/namespaces/${case_db}/tables' '${uuid0}' <<'PYTHON'
import json
import sys
from urllib.request import urlopen

def metadata(name):
    with urlopen(f"{sys.argv[1]}/rwm17c_{name}_{sys.argv[2]}", timeout=15) as response:
        return json.load(response)["metadata"]

fresh = metadata("bad")
assert len(fresh["snapshots"]) == 2
assert fresh["snapshots"][-1]["summary"]["total-data-files"] == "2"
assert json.loads(fresh["properties"]["schema.name-mapping.default"])[0]["names"] == ["id"]
main = metadata("main")
assert main["snapshots"][0]["summary"]["total-data-files"] == "1"
mapping = json.loads(main["properties"]["schema.name-mapping.default"])
assert {f["field-id"]: set(f["names"]) for f in mapping} == {
    1: {"id", "old_id", "renamed"}, 2: {"note", "old_note"}, 3: {"fee"}}
assert len(main["snapshots"]) == 3
assert main["snapshots"][-1]["summary"]["total-data-files"] == "4"
creation, = metadata("foreign")["snapshots"]
assert creation["summary"]["total-data-files"] == creation["summary"]["total-records"] == "0"
print("MAPPING_EVOLUTION_OK")
PYTHON

-- query 48
-- After ID 2 is assigned and retired, the original file must still be available.
-- @skip_result_check=true
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_foreign_${uuid0} ADD COLUMN note VARCHAR;
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_foreign_${uuid0} DROP COLUMN note;
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_foreign_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/foreign', format => 'PARQUET');
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_foreign_${uuid0} ADD COLUMN fee VARCHAR;

-- query 49
SELECT id, fee FROM ice_rest_add_files.${case_db}.rwm17c_foreign_${uuid0} ORDER BY id;

-- query 50
-- @skip_trino=Trino 484 path-based add_files does not check the physical DATE against the timestamp target before publication.
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_timestamp_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/date', format => 'PARQUET');

-- query 51
SELECT (SELECT count(*) FROM ice_rest_add_files.${case_db}."rwm17c_timestamp_${uuid0}$snapshots") AS snapshots,
       (SELECT count(*) FROM ice_rest_add_files.${case_db}."rwm17c_timestamp_${uuid0}$files") AS files,
       (SELECT count(*) FROM ice_rest_add_files.${case_db}.rwm17c_timestamp_${uuid0}) AS rows_seen;

-- query 52
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_long_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/int', format => 'PARQUET');

-- query 53
SELECT v FROM ice_rest_add_files.${case_db}.rwm17c_long_${uuid0};

-- query 54
-- @result_contains=REGISTRATION_SOURCES_RETAINED
shell: set -eu
root='${iceberg_test_warehouse}/rwm17c-rest-${uuid0}'
python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/object_store.py" present \
  "$root/date/top.parquet" "$root/no-id/part.parquet" \
  "$root/legacy/01-embedded.parquet" "$root/partial/01-valid.parquet" \
  "$root/identity/01-embedded.parquet" "$root/identity/02-unmapped.parquet"
echo REGISTRATION_SOURCES_RETAINED

-- query 55
SELECT renamed, note FROM ice_rest_add_files.${case_db}.rwm17c_main_${uuid0} ORDER BY renamed;

-- query 56
-- @expect_trino_error=NOT_FOUND,USER_ERROR
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_fail_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/does-not-exist', format => 'PARQUET');

-- query 57
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_fail_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/partial', format => 'PARQUET');

-- query 58
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_empty_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/empty/', format => 'PARQUET');

-- query 59
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_evolve_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/evolve/a.parquet', format => 'PARQUET');

-- query 60
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_case_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/case/first.parquet', format => 'PARQUET');

-- query 61
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_case_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/case/again.parquet', format => 'PARQUET');

-- query 62
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_missing_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/missing/a.parquet', format => 'PARQUET');

-- query 63
-- @result_contains=REGISTRATION_MAPPING_INSTALLED
shell: python3 - '${iceberg_rest_uri}/v1/namespaces/${case_db}/tables' '${uuid0}' <<'PYTHON'
import json
import sys
from urllib.request import urlopen

def metadata(name):
    with urlopen(f"{sys.argv[1]}/rwm17c_{name}_{sys.argv[2]}", timeout=15) as response:
        return json.load(response)["metadata"]

key = "schema.name-mapping.default"
assert len(metadata("fail")["snapshots"]) == 1 and key not in metadata("fail")["properties"]
assert len(metadata("empty")["snapshots"]) == 3
for name in ("evolve", "case"):
    assert json.loads(metadata(name)["properties"][key]) == [{"field-id": 1, "names": ["a"]}]
print("REGISTRATION_MAPPING_INSTALLED")
PYTHON

-- query 64
-- @skip_result_check=true
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_evolve_${uuid0} EXECUTE create_tag(name => 'first_file', replace => false, if_not_exists => false);
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_evolve_${uuid0} RENAME COLUMN a TO b;
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_v1_${uuid0} RENAME COLUMN id TO renamed;

-- query 65
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_evolve_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/evolve/b.parquet', format => 'PARQUET');

-- query 66
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_v1_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/first/plain.parquet', format => 'PARQUET');

-- query 67
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER TABLE ice_rest_add_files.${case_db}.rwm17c_missing_${uuid0} EXECUTE add_files(location => '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/missing/b.parquet', format => 'PARQUET');

-- query 68
SELECT b FROM ice_rest_add_files.${case_db}.rwm17c_missing_${uuid0} ORDER BY b;

-- query 69
SELECT b FROM ice_rest_add_files.${case_db}.rwm17c_evolve_${uuid0} ORDER BY b;

-- query 70
SELECT b FROM ice_rest_add_files.${case_db}.rwm17c_evolve_${uuid0} WHERE b = 7;

-- query 71
SELECT b FROM ice_rest_add_files.${case_db}.rwm17c_evolve_${uuid0} WHERE b = 8;

-- query 72
SELECT * FROM ice_rest_add_files.${case_db}.rwm17c_evolve_${uuid0} FOR VERSION AS OF 'first_file';

-- query 73
SELECT a FROM ice_rest_add_files.${case_db}.rwm17c_case_${uuid0} ORDER BY a;

-- query 74
SELECT a FROM ice_rest_add_files.${case_db}.rwm17c_case_${uuid0} WHERE a=7;

-- query 75
SELECT renamed,note FROM ice_rest_add_files.${case_db}.rwm17c_v1_${uuid0} ORDER BY renamed;

-- query 76
SELECT renamed FROM ice_rest_add_files.${case_db}.rwm17c_v1_${uuid0} WHERE renamed=33;

-- query 77
SELECT f.lower_bounds."1" AS lo, f.upper_bounds."1" AS hi
FROM ice_rest_add_files.${case_db}."rwm17c_case_${uuid0}$files" AS f ORDER BY lo;

-- query 78
SELECT f.lower_bounds."1" AS lo, f.upper_bounds."1" AS hi
FROM ice_rest_add_files.${case_db}."rwm17c_evolve_${uuid0}$files" AS f ORDER BY lo;

-- query 79
SELECT f.lower_bounds."1" AS lo, f.upper_bounds."1" AS hi
FROM ice_rest_add_files.${case_db}."rwm17c_v1_${uuid0}$files" AS f ORDER BY lo;

-- query 80
SELECT count(*) AS originals FROM ice_rest_add_files.${case_db}."rwm17c_evolve_${uuid0}$files" WHERE file_path IN
('${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/evolve/a.parquet', '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}/evolve/b.parquet');

-- query 81
-- @result_contains=REGISTRATION_ALIASES_RETAINED
shell: python3 - '${iceberg_rest_uri}/v1/namespaces/${case_db}/tables' '${uuid0}' <<'PYTHON'
import json
import sys
from urllib.request import urlopen

def metadata(name):
    with urlopen(f"{sys.argv[1]}/rwm17c_{name}_{sys.argv[2]}", timeout=15) as response:
        return json.load(response)["metadata"]

key = "schema.name-mapping.default"
assert set(json.loads(metadata("evolve")["properties"][key])[0]["names"]) == {"a", "b"}
assert set(json.loads(metadata("v1")["properties"][key])[0]["names"]) == {"id", "renamed"}
assert [s["summary"]["total-data-files"] for s in metadata("v1")["snapshots"][-2:]] == ["1", "2"]
missing = metadata("missing")
assert len(missing["snapshots"]) == 1
assert json.loads(missing["properties"][key]) == [{"field-id": 1, "names": ["a"]}, {"names": ["unused"]}]
print("REGISTRATION_ALIASES_RETAINED")
PYTHON

-- query 82
-- @result_contains=UNPUBLISHED_BYTES_INTACT
shell: python3 - "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures" '${iceberg_test_warehouse}/rwm17c-rest-${uuid0}' <<'PYTHON'
import base64
import sys
import tempfile
from pathlib import Path
sys.path.insert(0, sys.argv[1])
import object_store as store

for key, fixture in [("partial/02-partial.parquet", "mixed-field-id"), ("missing/b.parquet", "names-renamed")]:
    uri = f"{sys.argv[2]}/{key}"
    if store.OSS:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "object"
            store.oss("get", uri, "--output", path)
            data = path.read_bytes()
    else:
        data = store.call("GET", uri)
    assert data == base64.b64decode((Path(sys.argv[1]) / "iceberg-add-files" / f"{fixture}.parquet.b64").read_bytes())
assert store.exists(f"{sys.argv[2]}/partial/01-valid.parquet")
print("UNPUBLISHED_BYTES_INTACT")
PYTHON

-- query 83
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_timestamp_${uuid0};
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_long_${uuid0};
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_foreign_${uuid0};
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_main_${uuid0};
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_partitioned_${uuid0};
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_single_${uuid0};
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_include_${uuid0};
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_skip_${uuid0};
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_fail_${uuid0};
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_bad_${uuid0};
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_mixed_${uuid0};
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_empty_${uuid0};
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_not_null_${uuid0};
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_missing_column_${uuid0};
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_incompatible_${uuid0};
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_v1_${uuid0};
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_evolve_${uuid0};
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_case_${uuid0};
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_missing_${uuid0};
