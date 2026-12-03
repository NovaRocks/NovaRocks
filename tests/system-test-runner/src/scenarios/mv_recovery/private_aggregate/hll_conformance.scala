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
  import org.apache.iceberg.spark.Spark3Util
  import org.apache.iceberg.types.Type.TypeID

  val sourceName = "ice_rest_mv.ns.aggregate_sketch_source"
  val stateName = "ice_rest_mv.ns.__STATE__"
  val resultName = "ice_rest_mv.ns.__RESULT_NAME__"
  val source = Spark3Util.loadIcebergTable(spark, sourceName)
  val state = Spark3Util.loadIcebergTable(spark, stateName)
  val result = Spark3Util.loadIcebergTable(spark, resultName)
  require(source.uuid().toString == "__SOURCE_UUID__" &&
    state.uuid().toString == "__STATE_UUID__" && result.uuid().toString == "__RESULT_UUID__",
    "the external reader opened a different physical relation")
  require(source.currentSnapshot().snapshotId() == __TO__L &&
    state.currentSnapshot().snapshotId() == __T2__L && result.currentSnapshot().snapshotId() == __S2__L)
  val field = state.schema().findField("_mv_state_0_0")
  require(field.isRequired && state.schema().findType(field.fieldId()).typeId() == TypeID.BINARY,
    "Trino sketch must be required Iceberg binary")
  def pinned(snapshot: Long) =
    spark.read.format("iceberg").option("snapshot-id", snapshot.toString).load(stateName)
  def lanes(snapshot: Long) = pinned(snapshot).select("_mv_key_0", "_mv_group_count", "_mv_state_0_0")
    .collect().map(row => (row.getInt(0), (row.getLong(1), row.getAs[Array[Byte]](2)))).toMap
  val first = lanes(__T0__L)
  val appended = lanes(__T1__L)
  val repaired = lanes(__T2__L)
  for (bag <- Seq(first, appended, repaired)) {
    require(bag.keySet == Set(1, 2, 3))
    for ((_, (_, bytes)) <- bag) {
      require(bytes.length >= 6 && bytes(0) == 78 && bytes(1) == 72 && bytes(2) == 2 &&
        bytes(3) == __PRECISION__ && bytes(4) == __ARITY__,
        "private T changed the ordinary overload's sketch encoding")
    }
    require(bag(2)._1 == __COLD_ROWS__L && bag(3)._1 == 1 &&
      bag(2)._2.sameElements(first(2)._2) && bag(3)._2.sameElements(first(3)._2),
      "unchanged cold and all-NULL groups changed durable bytes")
  }
  require(first(1)._1 == 2 && first(1)._2(5) == 0 &&
    appended(1)._1 == __APPENDED_ROWS__L + 2 && appended(1)._2(5) == 1 &&
    repaired(1)._1 == 2 && repaired(1)._2(5) == 0,
    "hot sketch did not transition sparse to dense and back through original full To")
  println("MV_HLL_STATE_PROVED state=__T2__ result=__S2__ to=__TO__ precision=__PRECISION__ arity=__ARITY__")
} catch { case error: Throwable => error.printStackTrace(); System.exit(1) }
