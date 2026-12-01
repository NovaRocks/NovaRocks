// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

try {
  import org.apache.iceberg.{FileScanTask, Table}
  import org.apache.iceberg.spark.Spark3Util
  import org.apache.spark.sql.functions.{col, countDistinct}
  import scala.collection.JavaConverters._

  val sourceName = "ice_rest.ns.aggregate_distinct_null_source"
  val stateName = "ice_rest.ns.__STATE__"
  val resultName = "ice_rest.ns.aggregate_distinct_null_mv"
  val source = Spark3Util.loadIcebergTable(spark, sourceName)
  val state = Spark3Util.loadIcebergTable(spark, stateName)
  val result = Spark3Util.loadIcebergTable(spark, resultName)
  require(source.uuid().toString == "__SOURCE_UUID__" && state.uuid().toString == "__STATE_UUID__" &&
    result.uuid().toString == "__RESULT_UUID__", "the external reader opened a different physical table")
  for ((table, head, parent) <- Seq((source, __SOURCE_TO__L, __SOURCE_FROM__L), (state, __STATE_TO__L, __STATE_FROM__L),
    (result, __RESULT_TO__L, __RESULT_FROM__L))) {
    require(table.currentSnapshot().snapshotId() == head && table.currentSnapshot().parentId().longValue() == parent,
      "the external reader opened a different frozen snapshot window")
  }
  def files(table: Table, snapshot: Long): Map[String, FileScanTask] = {
    val planned = table.newScan().useSnapshot(snapshot).includeColumnStats().planFiles()
    try planned.iterator().asScala.map(task => task.file().location() -> task).toMap
    finally planned.close()
  }
  val field = source.schema().findField("operand")
  require(field.`type`().typeId().name() == "LONG", "the exact manifest operand is not BIGINT")
  val history = files(source, __SOURCE_FROM__L)
  val to = files(source, __SOURCE_TO__L)
  val appended = to.keySet -- history.keySet
  require(history.nonEmpty && appended.nonEmpty && history.keySet.subsetOf(to.keySet),
    "independent manifests did not observe a true append-only window")
  val total = to.values.map { task =>
    val file = task.file()
    val nulls = Option(file.nullValueCounts()).flatMap(counts => Option(counts.get(field.fieldId())))
    require(task.deletes().isEmpty && file.recordCount() > 0L && nulls.exists(_.longValue() == file.recordCount()),
      s"an original data file lacks complete NULL metrics for exact field ${field.fieldId()}")
    file.recordCount()
  }.sum
  require(total == __COLD_ROWS__L + 1L && history.values.map(_.file().recordCount()).sum == __COLD_ROWS__L,
    "the known old and appended row counts differ from the complete manifest roster")
  require(history.values.map(_.file().fileSizeInBytes()).sum > appended.toSeq.map(to(_).file().fileSizeInBytes()).sum,
    "the history did not present the real large-To cost control")
  history.keySet.toList.sorted.foreach(path => println(s"MV_DISTINCT_NULL_HISTORY_FILE $path"))
  appended.toList.sorted.foreach(path => println(s"MV_DISTINCT_NULL_APPENDED_FILE $path"))

  def pinned(name: String, snapshot: Long) = spark.read.format("iceberg").option("snapshot-id", snapshot.toString).load(name)
  def keyedCount(snapshot: Long) = pinned(stateName, snapshot)
    .select("_mv_key_0", "_mv_group_count", "_mv_state_0_0").collect().map { row =>
      require(row.getLong(2) == 0L)
      (if (row.isNullAt(0)) None else Some(row.getLong(0))) -> row.getLong(1)
    }.toList.sortWith((a, b) => a._1.getOrElse(-1L) < b._1.getOrElse(-1L))
  val half = __COLD_ROWS__L / 2L
  require(keyedCount(__STATE_FROM__L) == List(None -> half, Some(1L) -> half) &&
    keyedCount(__STATE_TO__L) == List(None -> (half + 1L), Some(1L) -> half),
    "the actual state did not change only the old nullable group's row count")
  val expected = pinned(sourceName, __SOURCE_TO__L).groupBy("k").agg(countDistinct(col("operand")).as("n"))
  val visible = pinned(resultName, __RESULT_TO__L).select("k", "n")
  require(visible.count() == 2L && visible.exceptAll(expected).count() == 0L && expected.exceptAll(visible).count() == 0L,
    "the exact external DISTINCT result differs from the full source query")
  require(files(result, __RESULT_FROM__L).keySet == files(result, __RESULT_TO__L).keySet,
    "the source-only progress rewrote a visible result data file")
  println(s"MV_DISTINCT_NULL_MANIFEST_PROVED field=${field.fieldId()} rows=$total from=__SOURCE_FROM__ to=__SOURCE_TO__ t=__STATE_TO__ s=__RESULT_TO__")
} catch { case error: Throwable => error.printStackTrace(); System.exit(1) }
