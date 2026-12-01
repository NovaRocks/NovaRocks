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

  val sourceName = "ice_rest.ns.aggregate_distinct_present_source"
  val stateName = "ice_rest.ns.__STATE__"
  val resultName = "ice_rest.ns.aggregate_distinct_present_mv"
  val source = Spark3Util.loadIcebergTable(spark, sourceName)
  val state = Spark3Util.loadIcebergTable(spark, stateName)
  val result = Spark3Util.loadIcebergTable(spark, resultName)
  require(source.uuid().toString == "__SOURCE_UUID__" && state.uuid().toString == "__STATE_UUID__" &&
    result.uuid().toString == "__RESULT_UUID__", "Spark opened a different physical table")
  for ((table, head, parent) <- Seq((source, __SOURCE_TO__L, __SOURCE_FROM__L), (state, __STATE_TO__L, __STATE_FROM__L),
    (result, __RESULT_TO__L, __RESULT_FROM__L))) {
    require(table.currentSnapshot().snapshotId() == head && table.currentSnapshot().parentId().longValue() == parent,
      "Spark opened a different frozen snapshot window")
  }

  def files(table: Table, snapshot: Long): Map[String, FileScanTask] = {
    val planned = table.newScan().useSnapshot(snapshot).includeColumnStats().planFiles()
    try {
      val tasks = planned.iterator().asScala.toList
      val byPath = tasks.map(task => task.file().location() -> task).toMap
      require(tasks.size == byPath.size, "the oracle must see every live file once")
      byPath
    } finally planned.close()
  }

  val key = source.schema().findField("k")
  val operand = source.schema().findField("operand")
  require(key.`type`().typeId().name() == "LONG" && operand.`type`().typeId().name() == "LONG",
    "the identity key and DISTINCT operand must be physical BIGINT")
  def partition(task: FileScanTask): Long = {
    val fields = task.spec().fields().asScala.toList
    require(fields.size == 1 && fields.head.sourceId() == key.fieldId() && fields.head.transform().isIdentity,
      "a live file does not belong to the exact single identity partition spec")
    require(task.deletes().isEmpty && task.file().recordCount() > 0L && task.file().fileSizeInBytes() > 0L,
      "the calibrated pure append must have complete positive data file facts and no deletes")
    task.file().partition().get(0, classOf[java.lang.Long]).longValue()
  }
  val history = files(source, __SOURCE_FROM__L)
  val to = files(source, __SOURCE_TO__L)
  val hot = history.filter { case (_, task) => partition(task) == 1L }
  val cold = history.filter { case (_, task) => partition(task) == 2L }
  val appended = to.filterNot { case (path, _) => history.contains(path) }
  require(hot.nonEmpty && cold.nonEmpty && appended.nonEmpty && hot.size + cold.size == history.size &&
    history.keySet.subsetOf(to.keySet) && appended.values.forall(partition(_) == 1L),
    "independent manifests did not prove exact hot and cold history plus a pure hot append")
  def rows(tasks: Iterable[FileScanTask]): Long = tasks.map(_.file().recordCount()).sum
  def bytes(tasks: Iterable[FileScanTask]): Long = tasks.map(_.file().fileSizeInBytes()).sum
  require(rows(hot.values) == 4L && rows(cold.values) == __COLD_ROWS__L && rows(appended.values) == 2L,
    "independent file coordinates disagree with the authored hot/cold row counts")
  val hotTo = to.filter { case (_, task) => partition(task) == 1L }
  require(hotTo.keySet == (hot.keySet ++ appended.keySet) && bytes(cold.values) > bytes(hotTo.values),
    "the real To cost control must have large omitted history and a complete positive hot partition")
  hot.keySet.toList.sorted.foreach(path => println(s"MV_DISTINCT_PRESENT_HOT_HISTORY $path"))
  cold.keySet.toList.sorted.foreach(path => println(s"MV_DISTINCT_PRESENT_COLD_HISTORY $path"))
  appended.keySet.toList.sorted.foreach(path => println(s"MV_DISTINCT_PRESENT_APPENDED $path"))

  def pinned(name: String, snapshot: Long) = spark.read.format("iceberg").option("snapshot-id", snapshot.toString).load(name)
  def counts(snapshot: Long) = pinned(stateName, snapshot)
    .select("_mv_key_0", "_mv_group_count", "_mv_state_0_0").collect().map { row =>
      (row.getLong(0), row.getLong(1), row.getLong(2))
    }.toList.sortBy(_._1)
  require(counts(__STATE_FROM__L) == List((1L, 4L, 2L), (2L, __COLD_ROWS__L, 1L)) &&
    counts(__STATE_TO__L) == List((1L, 6L, 3L), (2L, __COLD_ROWS__L, 1L)),
    "the physical state did not preserve cold keys and repair the exact hot state's row count and DISTINCT value")

  def observedBag(sourceSnapshot: Long, resultSnapshot: Long): List[(Long, Long)] = {
    val expected = pinned(sourceName, sourceSnapshot).groupBy("k").agg(countDistinct(col("operand")).as("n"))
    val visible = pinned(resultName, resultSnapshot).select("k", "n")
    require(visible.exceptAll(expected).count() == 0L && expected.exceptAll(visible).count() == 0L,
      "the visible grouped bag differs from the independent pinned full source query")
    visible.collect().map(row => (row.getLong(0), row.getLong(1))).toList.sortBy(_._1)
  }
  require(observedBag(__SOURCE_FROM__L, __RESULT_FROM__L) == List((1L, 2L), (2L, 1L)) &&
    observedBag(__SOURCE_TO__L, __RESULT_TO__L) == List((1L, 3L), (2L, 1L)),
    "the old or new complete grouped result is inconsistent")
  println(s"MV_DISTINCT_PRESENT_MANIFEST_PROVED key_field=${key.fieldId()} hot_to_bytes=${bytes(hotTo.values)} cold_bytes=${bytes(cold.values)} full_to_bytes=${bytes(to.values)} from=__SOURCE_FROM__ to=__SOURCE_TO__ t=__STATE_TO__ s=__RESULT_TO__")
} catch { case error: Throwable => error.printStackTrace(); System.exit(1) }
