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
  import org.apache.iceberg.{DeleteFile, FileFormat, FileScanTask, Table}
  import org.apache.iceberg.data.BaseDeleteLoader
  import org.apache.iceberg.io.InputFile
  import org.apache.iceberg.spark.Spark3Util
  import scala.collection.JavaConverters._

  val sourceName = "ice_rest.ns.aggregate_partition_source"
  val resultName = "ice_rest.ns.aggregate_partition_isolated"
  val stateName = "ice_rest.ns.__STATE__"
  val state = Spark3Util.loadIcebergTable(spark, stateName)
  val source = Spark3Util.loadIcebergTable(spark, sourceName)
  val result = Spark3Util.loadIcebergTable(spark, resultName)
  require(state.uuid().toString == "__STATE_UUID__" && state.currentSnapshot().snapshotId() == __T7__L &&
    state.currentSnapshot().parentId().longValue() == __T6__L && result.uuid().toString == "__RESULT_UUID__" &&
    result.currentSnapshot().snapshotId() == __S9__L && source.currentSnapshot().snapshotId() == __W10__L,
    "the independent reader did not bind the exact source, T and S endpoints")

  def files(table: Table, snapshot: Long): Map[String, FileScanTask] = {
    val planned = table.newScan().useSnapshot(snapshot).planFiles()
    try planned.iterator().asScala.map(task => task.file().location() -> task).toMap
    finally planned.close()
  }
  def partitionField(task: FileScanTask, sourceId: Int, transform: String): Int = {
    val ordinal = task.spec().fields().asScala.indexWhere(field =>
      field.sourceId() == sourceId && field.transform().toString == transform)
    require(ordinal >= 0, s"manifest spec lacks $transform for exact field $sourceId")
    ordinal
  }
  val hashField = state.schema().findField("_mv_group_hash").fieldId()
  def bucket(task: FileScanTask): Int =
    task.file().partition().get(partitionField(task, hashField, "bucket[16]"), classOf[java.lang.Integer]).intValue()

  case class Group(region: String, store: String, hash: String, count: Long, file: String, position: Long)
  def stateRows(snapshot: Long): Map[String, Group] = {
    val rows = spark.read.format("iceberg").option("snapshot-id", snapshot.toString).load(stateName)
      .select("_mv_key_0", "_mv_key_1", "_mv_group_hash", "_mv_group_count", "_file", "_pos").collect()
    val groups = rows.map(row => Group(row.getString(0), row.getString(1), f"${row.getLong(2)}%016x", row.getLong(3),
      row.getString(4), row.getLong(5)))
    require(groups.forall(_.store == "shared-14"), s"unexpected group key at exact T $snapshot")
    val unique = groups.map(group => group.region -> group).toMap
    require(unique.size == groups.length, s"duplicate persisted group at exact T $snapshot")
    unique
  }
  val original = stateRows(__T5__L)
  val leading = stateRows(__T6__L)
  val applied = stateRows(__T7__L)
  val originalFiles = files(state, __T5__L)
  val leadingFiles = files(state, __T6__L)
  val appliedFiles = files(state, __T7__L)
  require(original.keySet == Set("east", "west") && leading.keySet == original.keySet)
  for ((groups, physical) <- Seq(original -> originalFiles, leading -> leadingFiles)) {
    require(groups("east").hash == "04ba025a3168cf21" && groups("west").hash == "a73726308f652047",
      s"the rows do not contain the independent full hashes at their exact T: $groups")
    require(groups.values.forall(group => bucket(physical(group.file)) == 8),
      s"the manifest data tuples did not place both full keys in bucket 8: $groups")
  }
  require(original("east").count == __COLD_ROWS__L && leading("east").count == __COLD_ROWS__L + 1L &&
    original("west") == leading("west") && leading("west").count == 1L,
    "A did not move exactly the east state while keeping west")
  require(applied == Map("east" -> leading("east")), "B rewrote the other same-bucket group or retained west")
  val west = leading("west")
  require(appliedFiles.keySet.subsetOf(leadingFiles.keySet) && (leadingFiles.keySet -- appliedFiles.keySet).subsetOf(Set(west.file)),
    "B installed new state data or retired an unrelated file")

  val withdrawal = appliedFiles.get(west.file) match {
    case None => s"retired_file=${west.file} position=${west.position}"
    case Some(task) =>
      val latestDeletes = task.deletes().asScala.toList
      require(latestDeletes.nonEmpty && latestDeletes.forall(dv =>
        dv.format() == FileFormat.PUFFIN && dv.referencedDataFile() == west.file &&
        dv.contentOffset() != null && dv.contentSizeInBytes() != null), "B has no physical Puffin withdrawal")
      val loader = new BaseDeleteLoader(new java.util.function.Function[DeleteFile, InputFile] {
        override def apply(file: DeleteFile): InputFile = state.io().newInputFile(file)
      })
      val previous = loader.loadPositionDeletes(leadingFiles(west.file).deletes(), west.file)
      val current = loader.loadPositionDeletes(task.deletes(), west.file)
      require(!previous.isDeleted(west.position) && current.isDeleted(west.position) &&
        current.cardinality() == previous.cardinality() + 1L, "B did not add exactly west's actual row position")
      s"dv_file=${latestDeletes.head.location()} west_file=${west.file} position=${west.position}"
  }

  val regionId = source.schema().findField("region").fieldId()
  val beforeSourceFiles = files(source, __W9__L)
  val afterSourceFiles = files(source, __W10__L)
  val beforeRegions = beforeSourceFiles.map { case (path, task) => path -> task.file().partition().get(
    partitionField(task, regionId, "identity"), classOf[CharSequence]).toString }
  require(beforeRegions.values.toSet == Set("east", "west") &&
    afterSourceFiles.keySet == beforeRegions.filter { case (_, region) => region == "east" }.keySet,
    "the exact west To slice was not empty or its complement changed")
  beforeRegions.keySet.toList.sorted.foreach(path => println(s"MV_PARTITION_SOURCE_FILE $path"))

  val actual = spark.read.format("iceberg").option("snapshot-id", "__S9__").load(resultName)
    .select("region", "store", "n", "total").collect()
  val coldTotal = (1L to __COLD_ROWS__L).map(_ % 8191L).sum
  require(actual.length == 1 && actual(0).getString(0) == "east" && actual(0).getString(1) == "shared-14" &&
    actual(0).getLong(2) == __COLD_ROWS__L + 1L && actual(0).getLong(3) == coldTotal + 7L,
    "externally pinned S did not contain the complete final east-only bag")
  println(s"MV_PARTITION_SCOPE_PROVED bucket=8 t5=__T5__ t6=__T6__ t7=__T7__ s9=__S9__ east_file=${applied("east").file} east_position=${applied("east").position} $withdrawal")
} catch { case error: Throwable => error.printStackTrace(); System.exit(1) }
