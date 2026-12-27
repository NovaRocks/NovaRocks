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
-- Registered files whose layout only another writer publishes: a Parquet file with some
-- field IDs missing, and a legacy v3 file without field IDs that a name mapping and an
-- initial default complete.

-- query 1
-- @result_contains=RWM17C_LEGACY_LAYOUT_SOURCE_READY
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
receipt_dir="$workspace/tests/sql/.runtime/iceberg-add-files/${uuid0}"
mkdir -p "$receipt_dir"
scala="$receipt_dir/prepareLegacyLayouts.scala"
cat "$workspace/tests/sql/fixtures/iceberg-add-files/fixture.scala" > "$scala"
cat >> "$scala" <<'SCALA'
try {
  IcebergAddFilesFixture.prepareLegacyLayouts(org.apache.spark.sql.SparkSession.active,
    "${case_db}", "${uuid0}", "${iceberg_test_warehouse}/rwm17c-legacy-${uuid0}")
} catch { case failure: Throwable => failure.printStackTrace(); System.exit(1) }
SCALA
if ! "$workspace/docker/iceberg-rest/spark-shell.sh" "$scala" > "$receipt_dir/prepareLegacyLayouts.log" 2>&1; then
  tail -80 "$receipt_dir/prepareLegacyLayouts.log" >&2
  exit 1
fi
if ! tr '\r' '\n' < "$receipt_dir/prepareLegacyLayouts.log" | grep -x 'RWM17C_LEGACY_LAYOUT_SOURCE_READY'; then
  tail -80 "$receipt_dir/prepareLegacyLayouts.log" >&2
  exit 1
fi

-- query 2
-- @expect_trino_error=GENERIC_USER_ERROR,USER_ERROR
SELECT id, note FROM ice_rest_add_files.${case_db}.rwm17c_mixed_read_${uuid0};

-- query 3
SELECT id, details, items, codes
FROM ice_rest_add_files.${case_db}.rwm17c_v3_default_${uuid0}
ORDER BY id;

-- query 4
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_mixed_read_${uuid0};
DROP TABLE ice_rest_add_files.${case_db}.rwm17c_v3_default_${uuid0};
