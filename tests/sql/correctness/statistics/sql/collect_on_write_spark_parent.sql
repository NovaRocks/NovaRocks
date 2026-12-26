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

-- A Spark-produced standard Puffin file is the parent. The next NovaRocks INSERT
-- must consume and union it rather than treat it as connector-private state.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA IF NOT EXISTS ice_rest.${case_db};
CREATE TABLE ice_rest.${case_db}.spark_parent (id BIGINT, k BIGINT) WITH (statistics_collect_on_write = false);
INSERT INTO ice_rest.${case_db}.spark_parent VALUES ROW(1, 10), ROW(2, 20);
ALTER TABLE ice_rest.${case_db}.spark_parent SET PROPERTIES statistics_collect_on_write = true;

-- query 2
-- @result_contains=SPARK_CROSS_ENGINE_PARENT_OK
shell: set -eu
tmp_scala="$(mktemp "${TMPDIR:-/tmp}/novarocks-spark-parent-XXXXXX.scala")"
trap 'rm -f "$tmp_scala"' EXIT
cat > "$tmp_scala" <<'SPARK_SCALA'
import java.nio.ByteBuffer
import java.util.UUID
import scala.jdk.CollectionConverters._
import org.apache.iceberg.{GenericBlobMetadata, GenericStatisticsFile}
import org.apache.iceberg.puffin.{Blob, Puffin, PuffinCompressionCodec, StandardBlobTypes}
import org.apache.iceberg.spark.Spark3Util
import org.apache.iceberg.shaded.org.apache.datasketches.theta.UpdateSketch

val table = Spark3Util.loadIcebergTable(spark, "ice_rest.${case_db}.spark_parent")
val snapshot = table.currentSnapshot()
val path = table.location() + "/metadata/spark-parent-" + UUID.randomUUID().toString + ".stats"
val writer = Puffin.write(table.io().newOutputFile(path)).createdBy("ncp-8-spark-parent").build()
def addTheta(fieldId: Int, values: Seq[Long]): Unit = {
  val sketch = UpdateSketch.builder().setNominalEntries(4096).build()
  values.foreach(sketch.update)
  val compact = sketch.compact(true, null)
  writer.add(new Blob(
    StandardBlobTypes.APACHE_DATASKETCHES_THETA_V1,
    Seq(Int.box(fieldId)).asJava,
    snapshot.snapshotId(),
    snapshot.sequenceNumber(),
    ByteBuffer.wrap(compact.toByteArray),
    PuffinCompressionCodec.NONE,
    Map("ndv" -> compact.getEstimate.toLong.toString).asJava
  ))
}
addTheta(1, Seq(1L, 2L))
addTheta(2, Seq(10L, 20L))
writer.close()
val statistics = new GenericStatisticsFile(
  snapshot.snapshotId(),
  path,
  writer.fileSize(),
  writer.footerSize(),
  GenericBlobMetadata.from(writer.writtenBlobsMetadata())
)
table.updateStatistics().setStatistics(statistics).commit()
table.refresh()
val current = table.statisticsFiles().asScala.filter(_.snapshotId() == snapshot.snapshotId()).toSeq
require(current.size == 1 && current.head.path() == path, "Spark did not publish the cross-engine parent")
println("SPARK_CROSS_ENGINE_PARENT_OK")
SPARK_SCALA
spark_out="$("${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-shell.sh" "$tmp_scala" 2>&1)"
printf '%s\n' "$spark_out"
printf '%s\n' "$spark_out" | grep -F "SPARK_CROSS_ENGINE_PARENT_OK"

-- query 3
-- Duplicate values exercise Theta union instead of making the expected NDV
-- equal to the number of written rows.
-- @skip_result_check=true
INSERT INTO ice_rest.${case_db}.spark_parent VALUES ROW(2, 20), ROW(3, 30);

-- query 4
-- @result_contains=SKETCHES 1:id=2,k=2 2:id=3,k=3
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' '${case_db}' 'spark_parent' sketches

-- query 5
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ice_rest.${case_db}.spark_parent;
