// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.


try {
  import org.apache.iceberg.spark.Spark3Util
  import org.apache.iceberg.data.IcebergGenerics
  import scala.collection.JavaConverters._
  val table = Spark3Util.loadIcebergTable(spark, "ice_rest.large_schema.sink")
  val doc = "W" * (13 << 20)
  require(table.schema().findField("v").doc() == doc && table.schema().findField("w").doc() == doc)
  require(table.snapshots().asScala.size == 1 && table.currentSnapshot().operation() == "append")
  val reader = IcebergGenerics.read(table).build()
  val values = try reader.asScala.map(r => (r.getField("v"), r.getField("w"))).toList finally reader.close()
  require(values == List((37, 41)))
  println(s"SINK_ID ${table.uuid()}")
  println(s"APPEND_ID ${table.currentSnapshot().snapshotId()}")
  println("LARGE_SCHEMA_READBACK")
} catch { case error: Throwable => error.printStackTrace(); System.exit(1) }
