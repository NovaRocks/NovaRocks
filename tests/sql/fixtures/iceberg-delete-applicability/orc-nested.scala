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


object OrcNestedFixture {
  import DeleteApplicabilityFixture._
  import org.apache.iceberg.types.Types

  def run(): Unit = {
    val name = s"ice_rest.$namespace.${prefix}_nested"
    spark.sql(s"CREATE TABLE $name (id BIGINT, buyer STRUCT<code:INT, name:STRING, city:STRING>, " +
      "items ARRAY<INT>, counts MAP<STRING, INT>) USING iceberg TBLPROPERTIES ('format-version'='2')")
    val t = Spark3Util.loadIcebergTable(spark, name)
    def child(schema: Schema, values: Row): Record = {
      val b = GenericRecord.create(schema.findType("buyer").asStructType())
      values.zipWithIndex.foreach { case (value, i) => b.set(i, value.asInstanceOf[AnyRef]) }
      b
    }
    val items = java.util.Arrays.asList(Int.box(1), null, Int.box(3))
    val counts = Map("x" -> Int.box(2)).asJava
    def append(label: String, format: FileFormat, schema: Schema, rows: Seq[Row], city: String): Unit = {
      val p = new PartitionData(t.spec().partitionType())
      if (!t.spec().isUnpartitioned()) p.set(0, city)
      val ext = format.toString.toLowerCase(java.util.Locale.ROOT)
      val writer = new GenericAppenderFactory(schema, t.spec())
        .newDataWriter(EncryptedFiles.plainAsEncryptedOutput(output(t, "." + ext)), format, p)
      try rows.foreach(r => writer.write(record(schema, r))) finally writer.close()
      val data = writer.toDataFile()
      t.newFastAppend().appendFile(data).commit()
      t.refresh()
      val snapshot = t.currentSnapshot()
      export(t.io(), data.location(), ext)
      export(t.io(), snapshot.manifestListLocation(), "manifest-list")
      snapshot.dataManifests(t.io()).asScala.foreach(m => export(t.io(), m.path(), "manifest"))
      emit(obj("record" -> "orc-nested", "case" -> label, "snapshot" -> snapshot.snapshotId(),
        "schema" -> mapper.readTree(SchemaParser.toJson(t.schema())),
        "physical" -> mapper.readTree(SchemaParser.toJson(schema)),
        "spec" -> mapper.readTree(PartitionSpecParser.toJson(t.spec())),
        "file" -> describe(data), "identity" -> city, "parent_valid" -> rows.map(_(1) != null)))
    }
    val old = t.schema()
    append("original", FileFormat.ORC, old, Seq(
      Seq[Any](1L, child(old, Seq[Any](42, "Lin", "CN")), items, counts),
      Seq[Any](2L, null, null, null)), null)
    t.manageSnapshots().createTag("original", t.currentSnapshot().snapshotId()).commit()
    t.updateSchema().renameColumn("buyer.name", "display_name")
      .updateColumn("buyer.code", Types.LongType.get())
      .addColumn("buyer", "tier", Types.IntegerType.get()).commit()
    t.updateSpec().addField("buyer.city").commit()
    t.refresh()
    val sparse = t.schema().select("id", "buyer.code", "buyer.display_name", "buyer.tier", "items", "counts")
    append("evolved", FileFormat.ORC, sparse, Seq(
      Seq[Any](3L, child(sparse, Seq[Any](43L, "Wei", 1)), java.util.Collections.emptyList[Integer](),
        java.util.Collections.emptyMap[String, Integer]())), "CN")
    val full = t.schema()
    append("mixed", FileFormat.PARQUET, full, Seq(
      Seq[Any](4L, child(full, Seq[Any](44L, "Yan", "US", 2)), items, counts)), "US")
  }
}
