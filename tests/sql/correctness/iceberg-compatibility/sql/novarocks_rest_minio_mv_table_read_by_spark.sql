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
-- Read the stored rows through Spark using the public view's exact REST pointer.
-- The physical Iceberg table exposes the visible materialized columns.

-- query 1
CREATE SCHEMA IF NOT EXISTS ice_rest_mv.${case_db};

-- query 2
CREATE TABLE ice_rest_mv.${case_db}.mv_interop_base_${uuid0} (
  id BIGINT,
  amount INT
) WITH (format_version = 3);

-- query 3
INSERT INTO ice_rest_mv.${case_db}.mv_interop_base_${uuid0}
VALUES
  ROW(1, 10),
  ROW(2, 20),
  ROW(3, 30);

-- query 4
-- @skip_result_check=true
USE ice_rest_mv.${case_db};
CREATE MATERIALIZED VIEW mv_nr_interop_${uuid0} AS SELECT id, amount
FROM mv_interop_base_${uuid0}
WHERE amount >= 20;

-- query 5
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW mv_nr_interop_${uuid0};

-- query 6
SELECT id, amount
FROM mv_nr_interop_${uuid0}
ORDER BY id;

-- query 7
-- Spark reads the physical publication selected by the public view's pointer.
-- @result_contains=SPARK_MV_TABLE_READ_OK
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
storage="$(python3 "$workspace/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_mv_uri}' '${case_db}' 'mv_nr_interop_${uuid0}' --name)"
tmp_sql="$(mktemp "${TMPDIR:-/tmp}/novarocks-spark-mv-table-read-XXXXXX.sql")"
trap 'rm -f "$tmp_sql"' EXIT
cat > "$tmp_sql" <<SPARK_SQL
SELECT id, amount
FROM ice_rest_mv.${case_db}.$storage
ORDER BY id;
SPARK_SQL
view_out="$("${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-sql.sh" "$tmp_sql")"
echo "$view_out" | tr -s '[:space:]' ' ' | grep -F "2 20" >/dev/null
echo "$view_out" | tr -s '[:space:]' ' ' | grep -F "3 30" >/dev/null
# Check that the visible projection exposes no internal column.
if echo "$view_out" | grep -F "__nova_base_row_id" >/dev/null; then
  echo "visible-column MV read leaked internal column __nova_base_row_id" >&2
  exit 1
fi
printf 'SPARK_MV_TABLE_READ_OK\n'

-- query 8
-- Check the entire stored column list independently of the visible SELECT.
-- @result_contains=SPARK_MV_SCHEMA_OK
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
storage="$(python3 "$workspace/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_mv_uri}' '${case_db}' 'mv_nr_interop_${uuid0}' --name)"
tmp_sql="$(mktemp "${TMPDIR:-/tmp}/novarocks-spark-mv-schema-XXXXXX.sql")"
trap 'rm -f "$tmp_sql"' EXIT
cat > "$tmp_sql" <<SPARK_SQL
DESCRIBE ice_rest_mv.${case_db}.$storage;
SPARK_SQL
describe_out="$("${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-sql.sh" "$tmp_sql")"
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
if [ "$columns" != "$(printf 'id bigint\namount int')" ]; then
  printf 'unexpected Spark MV columns:\n%s\nSpark DESCRIBE output:\n%s\n' "$columns" "$describe_out" >&2
  exit 1
fi
printf 'SPARK_MV_SCHEMA_OK\n'

-- query 9
-- @cleanup=true
-- @skip_result_check=true
USE ice_rest_mv.${case_db};
DROP MATERIALIZED VIEW IF EXISTS ${case_db}.mv_nr_interop_${uuid0};
DROP TABLE IF EXISTS ice_rest_mv.${case_db}.mv_interop_base_${uuid0} ;
