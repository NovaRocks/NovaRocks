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
-- Read the Iceberg result table pointed to by the public MV directly in Spark.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA IF NOT EXISTS ice_rest_mv.${case_db};
USE ice_rest_mv.${case_db};
DROP MATERIALIZED VIEW IF EXISTS mv_direct_read_${uuid0};
DROP TABLE IF EXISTS ice_rest_mv.${case_db}.mv_direct_base_${uuid0} ;
CREATE TABLE mv_direct_base_${uuid0} (
  id BIGINT,
  metric INT
) WITH (format_version = 3);
INSERT INTO mv_direct_base_${uuid0} VALUES
  ROW(1, 10),
  ROW(2, 20),
  ROW(3, 30);
CREATE MATERIALIZED VIEW mv_direct_read_${uuid0} AS SELECT id, metric
FROM mv_direct_base_${uuid0}
WHERE metric >= 20;
REFRESH MATERIALIZED VIEW mv_direct_read_${uuid0};

-- query 2
-- @result_contains=SPARK_SQL_OK
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
storage="$(python3 "$workspace/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_mv_uri}' '${case_db}' 'mv_direct_read_${uuid0}' --name)"
describe_sql="$(mktemp "${TMPDIR:-/tmp}/novarocks-spark-v3-mv-direct-read-describe-XXXXXX.sql")"
select_sql="$(mktemp "${TMPDIR:-/tmp}/novarocks-spark-v3-mv-direct-read-select-XXXXXX.sql")"
trap 'rm -f "$describe_sql" "$select_sql"' EXIT

cat > "$describe_sql" <<SPARK_SQL
DESCRIBE TABLE ice_rest_mv.${case_db}.$storage;
SPARK_SQL

cat > "$select_sql" <<SPARK_SQL
SELECT id, metric
FROM ice_rest_mv.${case_db}.$storage
ORDER BY id;
SPARK_SQL

if ! describe_out="$("${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-sql.sh" "$describe_sql" 2>&1)"; then
  printf '%s\n' "$describe_out"
  exit 1
fi
printf '%s\n' "$describe_out"
columns="$(printf '%s\n' "$describe_out" | awk -F '\t' '
  function trim(field) {
    sub(/^[[:space:]]+/, "", field)
    sub(/[[:space:]]+$/, "", field)
    return field
  }
  NF >= 2 {
    name = trim($1)
    type = trim($2)
    if (name != "" && type != "") print name " " type
  }')"
if [ "$columns" != "$(printf 'id bigint\nmetric int')" ]; then
  printf 'unexpected Spark MV columns:\n%s\n' "$columns" >&2
  exit 1
fi

if ! select_out="$("${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-sql.sh" "$select_sql" 2>&1)"; then
  printf '%s\n' "$select_out"
  exit 1
fi
printf '%s\n' "$select_out"
actual_rows="$(printf '%s\n' "$select_out" | awk 'NF == 2 && $1 ~ /^[0-9]+$/ && $2 ~ /^[0-9]+$/ { print $1 " " $2 }')"
expected_rows="$(printf '2 20\n3 30')"
if [ "$actual_rows" != "$expected_rows" ]; then
  printf 'unexpected Spark MV rows:\n%s\n' "$actual_rows" >&2
  exit 1
fi
printf 'SPARK_SQL_OK\n'

-- query 3
-- @cleanup=true
-- @skip_result_check=true
USE ice_rest_mv.${case_db};
DROP MATERIALIZED VIEW IF EXISTS ${case_db}.mv_direct_read_${uuid0};
DROP TABLE IF EXISTS ice_rest_mv.${case_db}.mv_direct_base_${uuid0} ;
