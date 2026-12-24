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
-- The nearest sketches of two columns are registered on different snapshots, one
-- by NovaRocks and one by Spark. Queries use both, and an INSERT merges both.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ndv_split_${uuid0};
CREATE TABLE ice_rest.ndv_split_${uuid0}.split_rows (id BIGINT, k BIGINT) WITH (statistics_collect_on_write = false);
INSERT INTO ice_rest.ndv_split_${uuid0}.split_rows
  SELECT n, n % 10 FROM TABLE(sequence(1, 100)) AS numbers(n);
ANALYZE ice_rest.ndv_split_${uuid0}.split_rows WITH (columns = ARRAY['id']);
INSERT INTO ice_rest.ndv_split_${uuid0}.split_rows
  SELECT 100 + n, 10 + n % 10 FROM TABLE(sequence(1, 100)) AS numbers(n);

-- query 2
-- Iceberg's own procedure measures only k, on the second snapshot.
-- @result_contains=NDV_SPLIT_SOURCES_OK
shell: set -eu
tmp_scala="$(mktemp "${TMPDIR:-/tmp}/novarocks-ndv-XXXXXX.scala")"
trap 'rm -f "$tmp_scala"' EXIT
cat > "$tmp_scala" <<'SPARK_SCALA'
import scala.jdk.CollectionConverters._
import org.apache.iceberg.spark.Spark3Util

spark.sql("CALL ice_rest.system.compute_table_stats(table => 'ndv_split_${uuid0}.split_rows', columns => array('k'))").collect()
val table = Spark3Util.loadIcebergTable(spark, "ice_rest.ndv_split_${uuid0}.split_rows")
val snapshots = table.snapshots().asScala.toSeq.sortBy(_.sequenceNumber()).map(_.snapshotId())
val columns = table.statisticsFiles().asScala.map(file =>
  file.snapshotId() -> file.blobMetadata().asScala.flatMap(_.fields().asScala).map(_.toInt).toSet
).toMap
require(snapshots.size == 2, "expected two snapshots: " + snapshots)
require(columns == Map(snapshots(0) -> Set(1), snapshots(1) -> Set(2)), "each snapshot must register one column: " + columns)
println("NDV_SPLIT_SOURCES_OK")
SPARK_SCALA
spark_out="$("${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-shell.sh" "$tmp_scala" 2>&1)"
printf '%s\n' "$spark_out"
printf '%s\n' "$spark_out" | grep -F "NDV_SPLIT_SOURCES_OK"

-- query 3
-- id is 100: the second hundred was written without statistics and never
-- measured. k was measured over the whole table.
SHOW STATS FOR ice_rest.ndv_split_${uuid0}.split_rows;

-- query 4
-- @skip_result_check=true
ALTER TABLE ice_rest.ndv_split_${uuid0}.split_rows SET PROPERTIES statistics_collect_on_write = true;
INSERT INTO ice_rest.ndv_split_${uuid0}.split_rows
  SELECT 200 + n, 19 + n FROM TABLE(sequence(1, 10)) AS numbers(n);

-- query 5
-- Ten new values in each column.
SHOW STATS FOR ice_rest.ndv_split_${uuid0}.split_rows;

-- query 6
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ice_rest.ndv_split_${uuid0}.split_rows;
DROP SCHEMA IF EXISTS ice_rest.ndv_split_${uuid0};
