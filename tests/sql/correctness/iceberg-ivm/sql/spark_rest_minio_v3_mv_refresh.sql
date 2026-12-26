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
-- Validate Iceberg MV refresh sees Spark-written base-table appends and
-- a Spark overwrite, which replaces every file in one snapshot.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA IF NOT EXISTS ice_rest_mv.${case_db};

-- query 2
-- @result_contains=SPARK_SQL_OK
shell: set -eu
tmp_sql="$(mktemp "${TMPDIR:-/tmp}/novarocks-spark-v3-mv-refresh-XXXXXX")"
trap 'rm -f "$tmp_sql"' EXIT
cat > "$tmp_sql" <<'SPARK_SQL'
DROP TABLE IF EXISTS ice_rest_mv.${case_db}.spark_v3_mv_base_${uuid0};

CREATE TABLE ice_rest_mv.${case_db}.spark_v3_mv_base_${uuid0} (
  id BIGINT,
  metric INT
) USING iceberg
TBLPROPERTIES (
  'format-version' = '3',
  'write.row-lineage' = 'true',
  'write.format.default' = 'parquet'
);

INSERT INTO ice_rest_mv.${case_db}.spark_v3_mv_base_${uuid0} VALUES
  (1, 10),
  (2, 20),
  (3, 30);
SPARK_SQL
"${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-sql.sh" "$tmp_sql"
printf 'SPARK_SQL_OK\n'

-- query 3
-- @skip_result_check=true
USE ice_rest_mv.${case_db};
CREATE MATERIALIZED VIEW mv_spark_refresh_${uuid0} AS SELECT id, metric
FROM spark_v3_mv_base_${uuid0}
WHERE metric >= 20;

-- query 4
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW mv_spark_refresh_${uuid0};

-- query 5
SELECT id, metric
FROM mv_spark_refresh_${uuid0}
ORDER BY id;

-- query 6
-- @result_contains=SPARK_SQL_OK
shell: set -eu
tmp_sql="$(mktemp "${TMPDIR:-/tmp}/novarocks-spark-v3-mv-refresh-append-XXXXXX")"
trap 'rm -f "$tmp_sql"' EXIT
cat > "$tmp_sql" <<'SPARK_SQL'
INSERT INTO ice_rest_mv.${case_db}.spark_v3_mv_base_${uuid0} VALUES
  (4, 40),
  (5, 5),
  (6, 60);
SPARK_SQL
"${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-sql.sh" "$tmp_sql"
printf 'SPARK_SQL_OK\n'

-- query 7
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW mv_spark_refresh_${uuid0};

-- query 8
SELECT id, metric
FROM mv_spark_refresh_${uuid0}
ORDER BY id;

-- query 9
-- @result_contains=SPARK_SQL_OK
shell: set -eu
tmp_sql="$(mktemp "${TMPDIR:-/tmp}/novarocks-spark-v3-mv-refresh-overwrite-XXXXXX")"
trap 'rm -f "$tmp_sql"' EXIT
cat > "$tmp_sql" <<'SPARK_SQL'
INSERT OVERWRITE TABLE ice_rest_mv.${case_db}.spark_v3_mv_base_${uuid0}
VALUES
  (2, 120),
  (5, 5),
  (7, 70);
SPARK_SQL
"${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-sql.sh" "$tmp_sql"
printf 'SPARK_SQL_OK\n'

-- query 10
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW mv_spark_refresh_${uuid0};

-- query 11
SELECT id, metric
FROM mv_spark_refresh_${uuid0}
ORDER BY id;

-- query 12
-- @cleanup=true
-- @skip_result_check=true
USE ice_rest_mv.${case_db};
DROP MATERIALIZED VIEW IF EXISTS ${case_db}.mv_spark_refresh_${uuid0};
DROP TABLE IF EXISTS ice_rest_mv.${case_db}.spark_v3_mv_base_${uuid0} ;
DROP SCHEMA IF EXISTS ice_rest_mv.${case_db};
