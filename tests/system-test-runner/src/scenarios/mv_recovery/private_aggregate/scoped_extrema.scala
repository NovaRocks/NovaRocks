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
  import org.apache.spark.sql.functions.{col, max, min}
  import scala.collection.JavaConverters._

  val operation = "__FUNCTION__"
  val sourceName = "ice_rest_mv.ns.aggregate_extrema_source"
  val stateName = "ice_rest_mv.ns.__STATE__"
  val resultName = "ice_rest_mv.ns.__RESULT_NAME__"
  val source = Spark3Util.loadIcebergTable(spark, sourceName)
  val state = Spark3Util.loadIcebergTable(spark, stateName)
  val result = Spark3Util.loadIcebergTable(spark, resultName)
  require(source.uuid().toString == "__SOURCE_UUID__" && state.uuid().toString == "__STATE_UUID__" &&
    result.uuid().toString == "__RESULT_UUID__", "Spark opened a different physical table")
  require(source.currentSnapshot().snapshotId() == __DV_TO__L &&
    source.currentSnapshot().parentId().longValue() == __SOURCE_TO__L &&
    source.snapshot(__SOURCE_TO__L).parentId().longValue() == __REMOVE_HEAD__L &&
    source.snapshot(__REMOVE_HEAD__L).parentId().longValue() == __SOURCE_FROM__L,
    "Spark opened a different complete-file or DV window")
  for ((table, head, parent) <- Seq((state, __STATE_TO__L, __STATE_FROM__L), (result, __RESULT_TO__L, __RESULT_FROM__L))) {
    require(table.currentSnapshot().snapshotId() == head && table.currentSnapshot().parentId().longValue() == parent,
      "Spark opened a different frozen state/result window")
  }

  def files(table: Table, snapshot: Long): Map[String, FileScanTask] = {
    val planned = table.newScan().useSnapshot(snapshot).includeColumnStats().planFiles()
    try {
      val tasks = planned.iterator().asScala.toList
      val byPath = tasks.map(task => task.file().location() -> task).toMap
      require(tasks.size == byPath.size, "the oracle must see every live data file exactly once")
      byPath
    } finally planned.close()
  }
  val key = source.schema().findField("k")
  val operand = source.schema().findField("operand")
  require(key.`type`().typeId().name() == "LONG" && operand.`type`().typeId().name() == "LONG")
  def partition(task: FileScanTask): Long = {
    val fields = task.spec().fields().asScala.toList
    require(fields.size == 1 && fields.head.sourceId() == key.fieldId() && fields.head.transform().isIdentity,
      "an original source file is outside the direct BIGINT identity spec")
    task.file().partition().get(0, classOf[java.lang.Long]).longValue()
  }

  val old = files(source, __SOURCE_FROM__L)
  val afterRemove = files(source, __REMOVE_HEAD__L)
  val repaired = files(source, __SOURCE_TO__L)
  val dv = files(source, __DV_TO__L)
  val removed = old.filterNot { case (path, _) => repaired.contains(path) }
  val survivor = repaired.filter { case (_, task) => partition(task) == 1L }
  val cold = repaired.filter { case (_, task) => partition(task) == 2L }
  require(old.values.forall(_.deletes().isEmpty) && repaired.values.forall(_.deletes().isEmpty),
    "the positive window must have no row-level deletes")
  require(afterRemove.keySet == cold.keySet && old.keySet == (cold.keySet ++ removed.keySet) &&
    repaired.keySet == (cold.keySet ++ survivor.keySet) && survivor.keySet.intersect(old.keySet).isEmpty &&
    removed.size == 1 && survivor.size == 1 && cold.nonEmpty && removed.values.forall(partition(_) == 1L),
    "the independent rosters did not observe a whole old hot file removed and a new hot file added")
  require(removed.values.map(_.file().recordCount()).sum == 4L &&
    survivor.values.map(_.file().recordCount()).sum == 2L && cold.values.map(_.file().recordCount()).sum == __COLD_ROWS__L,
    "the old and new data files differ from the declared complete and single-row controls")
  val hotBytes = survivor.values.map(_.file().fileSizeInBytes()).sum
  val coldBytes = cold.values.map(_.file().fileSizeInBytes()).sum
  require(hotBytes > 0L && coldBytes > hotBytes)

  require(dv.keySet == repaired.keySet && cold.keySet.forall(path => dv(path).deletes().isEmpty) &&
    survivor.keySet.forall(path => {
      val deletes = dv(path).deletes().asScala.toList
      deletes.size == 1 && deletes.head.format().name() == "PUFFIN" && deletes.head.recordCount() == 1L
    }), "the later window did not change just the preserved hot file's real v3 DV closure")

  removed.keySet.toList.sorted.foreach(path => println(s"MV_EXTREMA_${operation}_REMOVED $path"))
  survivor.keySet.toList.sorted.foreach(path => println(s"MV_EXTREMA_${operation}_SURVIVING $path"))
  cold.keySet.toList.sorted.foreach(path => println(s"MV_EXTREMA_${operation}_COLD $path"))

  def pinned(name: String, snapshot: Long) = spark.read.format("iceberg").option("snapshot-id", snapshot.toString).load(name)
  def previousState(snapshot: Long): List[(Long, Long, Long, Long, Long)] = pinned(stateName, snapshot)
    .select("_mv_key_0", "_mv_group_count", "_mv_state_0_0", "_mv_state_0_1", "_mv_state_0_2")
    .collect().map { row =>
      (row.getLong(0), row.getLong(1), row.getLong(2), row.getLong(3), row.getLong(4))
    }.toList.sortBy(_._1)
  val coldState = (2L, __COLD_ROWS__L, 50L, __COLD_ROWS__L, __COLD_ROWS__L)
  require(previousState(__STATE_FROM__L) == List((1L, 4L, __OLD__L, 1L, 4L), coldState) &&
    previousState(__STATE_TO__L) == List((1L, 2L, __SURVIVING__L, 1L, 2L), coldState),
    "the stored old representative, row count, witness multiplicity or repaired post-delete state is wrong")
  def visibleMatches(sourceSnapshot: Long, resultSnapshot: Long, expectedHot: Long): Boolean = {
    val aggregate = if (operation == "MIN") min(col("operand")) else max(col("operand"))
    val fullQuery = pinned(sourceName, sourceSnapshot).groupBy("k").agg(aggregate.as("n"))
    val actual = pinned(resultName, resultSnapshot).select("k", "n")
    actual.exceptAll(fullQuery).count() == 0L && fullQuery.exceptAll(actual).count() == 0L &&
      actual.collect().map(row => (row.getLong(0), row.getLong(1))).toList.sortBy(_._1) ==
        List((1L, expectedHot), (2L, 50L))
  }
  require(visibleMatches(__SOURCE_FROM__L, __RESULT_FROM__L, __OLD__L) &&
    visibleMatches(__SOURCE_TO__L, __RESULT_TO__L, __SURVIVING__L),
    "one visible bag differs from the independent full Spark query at its exact endpoint")
  println(s"MV_EXTREMA_${operation}_PROVED hot_to_bytes=$hotBytes cold_bytes=$coldBytes from=__SOURCE_FROM__ to=__SOURCE_TO__ dv_to=__DV_TO__ t=__STATE_TO__ s=__RESULT_TO__")
} catch { case error: Throwable => error.printStackTrace(); System.exit(1) }
