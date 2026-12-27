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
  spark.sql("CREATE NAMESPACE ice_rest.large_schema")
  def create(name: String) = {
    val full = s"ice_rest.large_schema.$name"
    spark.sql(s"CREATE TABLE $full (v INT, w INT) USING iceberg TBLPROPERTIES ('format-version'='2')")
    Spark3Util.loadIcebergTable(spark, full)
  }
  val writer = create("sink")
  val writerDoc = "W" * (13 << 20)
  writer.updateSchema().updateColumnDoc("v", writerDoc).updateColumnDoc("w", writerDoc).commit()
  writer.refresh()
  require(writer.currentSnapshot() == null)
  require(writer.schema().findField("v").doc() == writerDoc && writer.schema().findField("w").doc() == writerDoc)
  val reader = create("source_rows")
  spark.sql("INSERT INTO ice_rest.large_schema.source_rows VALUES (37, 41)")
  reader.refresh()
  val readDoc = "R" * (17 << 20)
  reader.updateSchema().updateColumnDoc("w", readDoc).commit()
  reader.refresh()
  require(reader.schema().findField("w").doc() == readDoc)
  require(reader.currentSnapshot() != null)
  println(s"SOURCE_ID ${reader.uuid()} ${reader.currentSnapshot().snapshotId()}")
  println(s"SINK_ID ${writer.uuid()}")
  println("LARGE_SCHEMA_READY")
} catch { case error: Throwable => error.printStackTrace(); System.exit(1) }
