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
  import org.apache.spark.sql.{DataFrame, Row}
  import org.apache.spark.sql.functions.{avg, col}
  import scala.collection.JavaConverters._

  val sourceName = "ice_rest_mv.ns.aggregate_bigint_avg_source"
  val stateName = "ice_rest_mv.ns.__STATE__"
  val resultName = "ice_rest_mv.ns.__RESULT_NAME__"
  val source = Spark3Util.loadIcebergTable(spark, sourceName)
  val state = Spark3Util.loadIcebergTable(spark, stateName)
  val result = Spark3Util.loadIcebergTable(spark, resultName)
  require(source.uuid().toString == "__SOURCE_UUID__" && state.uuid().toString == "__STATE_UUID__" &&
    result.uuid().toString == "__RESULT_UUID__", "the external reader opened a different physical table")
  val publications = Seq((source, __SOURCE_TO__L, __SOURCE_FROM__L), (state, __STATE_TO__L, __STATE_FROM__L),
    (result, __RESULT_TO__L, __RESULT_FROM__L))
  for ((table, to, from) <- publications) {
    require(table.currentSnapshot().snapshotId() == to && table.currentSnapshot().parentId().longValue() == from,
      "the external reader opened a different frozen snapshot window")
  }
  def files(table: Table, snapshot: Long): Map[String, FileScanTask] = {
    val planned = table.newScan().useSnapshot(snapshot).planFiles()
    try planned.iterator().asScala.map(task => task.file().location() -> task).toMap
    finally planned.close()
  }
  val history = files(source, __SOURCE_FROM__L)
  val to = files(source, __SOURCE_TO__L)
  val appended = to.keySet -- history.keySet
  val groupId = source.schema().findField("k").fieldId()
  def partition(task: FileScanTask): String = {
    val spec = source.specs().get(task.file().specId())
    require(spec.fields().size() == 1 && spec.fields().get(0).sourceId() == groupId &&
      spec.fields().get(0).transform().toString == "identity" && task.deletes().isEmpty,
      "the observed AVG group slice is not an exact identity partition")
    task.file().partition().get(0, classOf[CharSequence]).toString
  }
  val historicalGroups = history.toSeq.groupBy { case (_, task) => partition(task) }
  require(historicalGroups.keySet == Set("cold", "hot", "all_null") && history.keySet.subsetOf(to.keySet) &&
    appended.nonEmpty && appended.forall(path => partition(to(path)) == "hot"), "the actual AVG window is not a hot append")
  val coldBytes = historicalGroups("cold").map(_._2.file().fileSizeInBytes()).sum
  val hotBytes = to.values.filter(task => partition(task) == "hot").map(_.file().fileSizeInBytes()).sum
  require(coldBytes > hotBytes && hotBytes > 0, "cold history did not provide a real physical cost distinction")
  def emit(paths: Seq[String], marker: String): Unit = paths.sorted.foreach(path => println(s"$marker $path"))
  emit(historicalGroups("hot").map(_._1), "MV_AVG_HOT_FILE")
  emit(historicalGroups("cold").map(_._1), "MV_AVG_COLD_FILE")
  emit(historicalGroups("all_null").map(_._1), "MV_AVG_NULL_FILE")
  emit(appended.toSeq, "MV_AVG_APPENDED_FILE")

  def pinned(name: String, snapshot: Long) = spark.read.format("iceberg").option("snapshot-id", snapshot.toString).load(name)
  def bits(row: Row, index: Int): Option[Long] = if (row.isNullAt(index)) None else
    Some(java.lang.Double.doubleToRawLongBits(row.getDouble(index)))
  def bag(frame: DataFrame) = frame.collect().map(row => (row.getString(0), bits(row, 1))).toList.sortBy(_._1)
  def previous(snapshot: Long) = pinned(stateName, snapshot).select("_mv_key_0", "_mv_group_count", "_mv_state_0_0")
    .collect().map(row => (row.getString(0), row.getLong(1), bits(row, 2))).toList.sortBy(_._1)
  val initialHot = java.lang.Double.doubleToRawLongBits(9007199254740992.0)
  val one = java.lang.Double.doubleToRawLongBits(1.0)
  val zero = java.lang.Double.doubleToRawLongBits(0.0)
  require(previous(__STATE_FROM__L) == List(("all_null", 1L, None), ("cold", __COLD_ROWS__L, Some(one)), ("hot", 1L, Some(initialHot))))
  require(previous(__STATE_TO__L) == List(("all_null", 1L, None), ("cold", __COLD_ROWS__L, Some(one)), ("hot", 3L, Some(zero))),
    "private T did not preserve ordinary DOUBLE and complete group cardinality")
  val original = pinned(sourceName, __SOURCE_TO__L)
  val independent = original.groupBy("k").agg(avg(col("v")).as("mean")).select("k", "mean")
  val visible = pinned(resultName, __RESULT_TO__L).select("k", "mean")
  require(bag(pinned(resultName, __RESULT_FROM__L).select("k", "mean")) ==
    List(("all_null", None), ("cold", Some(one)), ("hot", Some(initialHot))))
  require(bag(visible) == bag(independent) && bag(visible) == List(("all_null", None), ("cold", Some(one)), ("hot", Some(zero))),
    "ordinary exact AVG did not keep its binary64 result and NULL group")
  println(s"MV_AVG_ORDINARY_BITS_PROVED source=__SOURCE_TO__ state=__STATE_TO__ result=__RESULT_TO__ hotBits=$zero coldBytes=$coldBytes hotBytes=$hotBytes")
} catch { case error: Throwable => error.printStackTrace(); System.exit(1) }
