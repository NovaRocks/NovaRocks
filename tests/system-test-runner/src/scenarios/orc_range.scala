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


import org.apache.iceberg.{DataFiles, FileFormat}
import org.apache.iceberg.spark.Spark3Util

try {
  val session = org.apache.spark.sql.SparkSession.active
  val statements = """@@source_sql@@"""
  statements.split(";").map(_.trim).filter(_.nonEmpty).foreach { sql =>
    session.sql(sql).collect().foreach(row => println(row.getString(0)))
  }
  // FS writer-corpus/orc/stripes.py block_good, with iceberg.id=1 in the footer.
  // ZLIB DATA for DOUBLE #1 starts at 3. Only byte 45 of block [42,81) changes.
  val good = java.util.Base64.getDecoder.decode("T1JDSAAA7cUxDQAACAOwqUEH/lUtyCBpnyZnNrZt27Zt27Zt27Zt++0FSAAA7cUxDQAACAOwyUEG/lUtyCBpnyZnNrZt27Zt27Zt27Zt++0FHgAA42ITYJTw42AUYuJgAGEAagAA42AWSJDi5mAWYJDwUxDSaBBQ4uDgEWJklGJMVBLmYLPi5+LKTE5NSi1K18tMEWI0NGgQAAAQASICAAyC9AMDT1JDGICAEAg4KAAV")
  val bad = good.clone()
  bad(45) = 7.toByte
  Seq("valid" -> good, "damaged" -> bad, "truncated" -> good.take(81)).foreach {
    case (label, payload) =>
      val name = "ice_rest.range_source.orc_" + label
      session.sql(s"CREATE TABLE $name (a DOUBLE) USING iceberg TBLPROPERTIES ('format-version'='2')")
      val table = Spark3Util.loadIcebergTable(session, name)
      val path = table.location() + "/data/" + label + ".orc"
      val stream = table.io().newOutputFile(path).create()
      try stream.write(payload) finally stream.close()
      val file = DataFiles.builder(table.spec()).withPath(path).withFormat(FileFormat.ORC)
        .withFileSizeInBytes(payload.length.toLong).withRecordCount(2048L).build()
      table.newAppend().appendFile(file).commit()
      println(s"ORC_BLOCK|$label|$path|stripe=0|column=1|block=42|size=" + payload.length)
  }
  println("ORC_BLOCKS_OK")
} catch { case failure: Throwable => failure.printStackTrace(); System.exit(1) }
