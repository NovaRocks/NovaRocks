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
-- Spark appends without writing sketches. Queries keep the older distinct count,
-- and the next NovaRocks INSERT continues from it.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA IF NOT EXISTS ice_rest_add_files.${case_db};
CREATE TABLE ice_rest_add_files.${case_db}.append_ndv_${uuid0} (id BIGINT) WITH (statistics_collect_on_write = true);
INSERT INTO ice_rest_add_files.${case_db}.append_ndv_${uuid0} VALUES 1, 2, 3;

-- query 2
-- @result_contains=SPARK_APPEND_WITHOUT_STATISTICS_OK
shell: set -eu
tmp_scala="$(mktemp "${TMPDIR:-/tmp}/novarocks-ndv-XXXXXX.scala")"
trap 'rm -f "$tmp_scala"' EXIT
cat > "$tmp_scala" <<'SPARK_SCALA'
import scala.jdk.CollectionConverters._
import org.apache.iceberg.spark.Spark3Util

spark.sql("INSERT INTO ice_rest.${case_db}.append_ndv_${uuid0} VALUES (4), (5)").collect()
val table = Spark3Util.loadIcebergTable(spark, "ice_rest.${case_db}.append_ndv_${uuid0}")
val current = table.currentSnapshot().snapshotId()
require(table.statisticsFiles().asScala.nonEmpty, "the first write must have registered statistics")
require(table.statisticsFiles().asScala.forall(_.snapshotId() != current), "Spark registered statistics for its append")
println("SPARK_APPEND_WITHOUT_STATISTICS_OK")
SPARK_SCALA
spark_out="$("${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-shell.sh" "$tmp_scala" 2>&1)"
printf '%s\n' "$spark_out"
printf '%s\n' "$spark_out" | grep -F "SPARK_APPEND_WITHOUT_STATISTICS_OK"

-- query 3
SHOW STATS FOR ice_rest_add_files.${case_db}.append_ndv_${uuid0};

-- query 4
-- @skip_result_check=true
INSERT INTO ice_rest_add_files.${case_db}.append_ndv_${uuid0} VALUES 6;

-- query 5
-- 4 and 5 were never measured. The next ANALYZE counts them.
SHOW STATS FOR ice_rest_add_files.${case_db}.append_ndv_${uuid0};

-- query 6
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ice_rest_add_files.${case_db}.append_ndv_${uuid0};
