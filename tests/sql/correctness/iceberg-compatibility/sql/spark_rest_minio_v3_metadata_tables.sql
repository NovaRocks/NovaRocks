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
-- Validate NovaRocks metadata-table reads over Spark-written Iceberg v3 snapshots.

-- query 1
-- @result_contains=SPARK_SQL_OK
shell: set -eu
tmp_sql="$(mktemp "${TMPDIR:-/tmp}/novarocks-spark-v3-meta-XXXXXX.sql")"
trap 'rm -f "$tmp_sql"' EXIT
cat > "$tmp_sql" <<'SPARK_SQL'
CREATE NAMESPACE IF NOT EXISTS ice_rest.${case_db};

DROP TABLE IF EXISTS ice_rest.${case_db}.spark_v3_meta_${uuid0};

CREATE TABLE ice_rest.${case_db}.spark_v3_meta_${uuid0} (
  id BIGINT,
  region STRING,
  metric INT
) USING iceberg
PARTITIONED BY (region)
TBLPROPERTIES (
  'format-version' = '3',
  'write.format.default' = 'parquet'
);

INSERT INTO ice_rest.${case_db}.spark_v3_meta_${uuid0} VALUES
  (1, 'us', 10),
  (2, 'eu', 20);

INSERT INTO ice_rest.${case_db}.spark_v3_meta_${uuid0} VALUES
  (3, 'us', 30);
SPARK_SQL
"${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-sql.sh" "$tmp_sql"
printf 'SPARK_SQL_OK\n'

-- query 2
SELECT COUNT(*) AS snapshot_count
FROM ice_rest_add_files.${case_db}."spark_v3_meta_${uuid0}$snapshots";

-- query 3
SELECT COUNT(*) AS history_count
FROM ice_rest_add_files.${case_db}."spark_v3_meta_${uuid0}$history";

-- query 4
SELECT count(*) AS n_data_files
FROM ice_rest_add_files.${case_db}."spark_v3_meta_${uuid0}$files"
WHERE content = 0;

-- query 5
SELECT count(*) > 0 AS has_manifests
FROM ice_rest_add_files.${case_db}."spark_v3_meta_${uuid0}$manifests";

-- query 6
SELECT count(*) > 0 AS has_added_entries
FROM ice_rest_add_files.${case_db}."spark_v3_meta_${uuid0}$entries"
WHERE status = 1 AND sequence_number IS NOT NULL;

-- query 7
-- @result_contains=RETAINED_OK
SELECT IF(count(DISTINCT reference_snapshot_id)=2 AND count(*)>count(DISTINCT path),
          'RETAINED_OK','missing reused manifest')
FROM ice_rest_add_files.${case_db}."spark_v3_meta_${uuid0}$all_manifests";

-- query 8
-- @result_contains=ENTRIES_OK
SELECT IF(count(*)=3 AND sum(e.data_file.record_count)=3,'ENTRIES_OK','incorrect history')
FROM ice_rest_add_files.${case_db}."spark_v3_meta_${uuid0}$all_entries" e;

-- query 9
-- @result_contains=LINEAGE_OK
SELECT IF(count(DISTINCT "$row_id")=3 AND count(DISTINCT "$last_updated_sequence_number")=2,
          'LINEAGE_OK','incorrect lineage')
FROM ice_rest_add_files.${case_db}.spark_v3_meta_${uuid0};

-- query 10
DROP TABLE ice_rest_add_files.${case_db}.spark_v3_meta_${uuid0} ;
