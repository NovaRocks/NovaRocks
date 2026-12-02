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

  val leftName = "ice_rest_mv.ns.aggregate_empty_join_left"
  val rightName = "ice_rest_mv.ns.aggregate_empty_join_right"
  val stateName = "ice_rest_mv.ns.__STATE__"
  val resultName = "ice_rest_mv.ns.__RESULT_NAME__"
  val left = Spark3Util.loadIcebergTable(spark, leftName)
  val right = Spark3Util.loadIcebergTable(spark, rightName)
  val state = Spark3Util.loadIcebergTable(spark, stateName)
  val result = Spark3Util.loadIcebergTable(spark, resultName)
  require(left.uuid().toString == "__SOURCE_UUID__" && right.uuid().toString == "__RIGHT_UUID__" &&
    state.uuid().toString == "__STATE_UUID__" && result.uuid().toString == "__RESULT_UUID__",
    "Spark opened a different physical source, state or result table")
  require(right.currentSnapshot().snapshotId() == __RIGHT_SNAPSHOT__L,
    "the right context is no longer exactly the bound immutable version")
  for ((table, head, parent) <- Seq((left, __SOURCE_TO__L, __SOURCE_FROM__L), (state, __STATE_TO__L, __STATE_FROM__L),
    (result, __RESULT_TO__L, __RESULT_FROM__L))) {
    require(table.currentSnapshot().snapshotId() == head && table.currentSnapshot().parentId().longValue() == parent,
      "Spark opened an endpoint other than the one frozen by native refresh")
  }

  def files(table: Table, snapshot: Long): Map[String, FileScanTask] = {
    val planned = table.newScan().useSnapshot(snapshot).includeColumnStats().planFiles()
    try {
      val tasks = planned.iterator().asScala.toList
      val byPath = tasks.map(task => task.file().location() -> task).toMap
      require(tasks.size == byPath.size, "the oracle must see every live data file once")
      byPath
    } finally planned.close()
  }
  val operand = left.schema().findField("operand")
  require(operand.`type`().typeId().name() == "LONG", "the original left operand is not BIGINT")
  val oldFiles = files(left, __SOURCE_FROM__L)
  val leftTo = files(left, __SOURCE_TO__L)
  val appended = leftTo.filterNot { case (path, _) => oldFiles.contains(path) }
  val rightFiles = files(right, __RIGHT_SNAPSHOT__L)
  require(oldFiles.nonEmpty && appended.nonEmpty && rightFiles.nonEmpty && oldFiles.keySet.subsetOf(leftTo.keySet),
    "the left window is not a pure append to the frozen history")
  require(leftTo.values.forall { task =>
    val file = task.file()
    val nullCount = Option(file.nullValueCounts()).flatMap(counts => Option(counts.get(operand.fieldId())))
    task.deletes().isEmpty && file.recordCount() > 0L && nullCount.exists(_.longValue() == file.recordCount())
  } && rightFiles.values.forall(_.deletes().isEmpty), "manifest facts do not prove the exact all-NULL left operand")
  require(oldFiles.values.map(_.file().recordCount()).sum == __COLD_ROWS__L &&
    appended.values.map(_.file().recordCount()).sum == 1L &&
    rightFiles.values.map(_.file().recordCount()).sum == 3L,
    "observed source rows differ from the exact JOIN fixture")
  oldFiles.keySet.toList.sorted.foreach(path => println(s"MV_JOIN_EMPTY_LEFT_HISTORY $path"))
  appended.keySet.toList.sorted.foreach(path => println(s"MV_JOIN_EMPTY_LEFT_APPEND $path"))
  rightFiles.keySet.toList.sorted.foreach(path => println(s"MV_JOIN_EMPTY_RIGHT_CONTEXT $path"))

  def pinned(name: String, snapshot: Long) = spark.read.format("iceberg").option("snapshot-id", snapshot.toString).load(name)
  def stateRows(snapshot: Long) = pinned(stateName, snapshot)
    .select("_mv_key_0", "_mv_group_count", "_mv_state_0_0").collect().map { row =>
      require(row.getLong(2) == 0L, "all-NULL DISTINCT state must retain zero previous result")
      (row.getLong(0), row.getLong(1))
    }.toList.sortBy(_._1)
  val half = __COLD_ROWS__L / 2L
  require(stateRows(__STATE_FROM__L) == List((1L, half), (2L, __COLD_ROWS__L)) &&
    stateRows(__STATE_TO__L) == List((1L, half), (2L, __COLD_ROWS__L + 2L)),
    "T lost or duplicated the right duplicate contribution to the exactly appended left row")
  for ((l, s) <- Seq((__SOURCE_FROM__L, __RESULT_FROM__L), (__SOURCE_TO__L, __RESULT_TO__L))) {
    val original = pinned(leftName, l).alias("l")
      .join(pinned(rightName, __RIGHT_SNAPSHOT__L).alias("r"), col("l.k") === col("r.k"))
      .groupBy(col("l.k")).agg(countDistinct(col("l.operand")).as("n"))
    val visible = pinned(resultName, s).select("k", "n")
    require(visible.count() == 2L && visible.exceptAll(original).count() == 0L &&
      original.exceptAll(visible).count() == 0L,
      "the published bag differs from an independent Spark query on the original exact two inputs")
  }
  println(s"MV_JOIN_EMPTY_PROVED old_l=__SOURCE_FROM__ new_l=__SOURCE_TO__ right=__RIGHT_SNAPSHOT__ t=__STATE_TO__ s=__RESULT_TO__")
} catch { case error: Throwable => error.printStackTrace(); System.exit(1) }
