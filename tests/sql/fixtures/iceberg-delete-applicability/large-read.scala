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

object LargeReadFixture {
  import DeleteApplicabilityFixture._

  def run(group: String): Unit = {
    // Iceberg reads delete files on four threads per processor. On a large
    // machine they exhaust the 50 connections of the S3 client and time out.
    System.setProperty("iceberg.worker.delete-num-threads", "16")
    if (group != "replay") staticRead()
    if (group == "default") {
      dynamic("single", 1, 127, 49)
      // Twelve equal-weight inputs: three fill each window, three wait with the scan.
      dynamic("pressure", 12, 1025, 22)
    }
    if (group == "replay") dynamic("replay", 9, 63, 17)
  }

  private def table(name: String, columns: String, partitioning: String = ""): Table = {
    val qualified = s"ice_rest.$namespace.${prefix}_$name"
    DeleteApplicabilityFixture.spark.sql(s"CREATE TABLE $qualified $columns USING iceberg $partitioning " +
      "TBLPROPERTIES ('format-version'='2', 'write.metadata.metrics.default'='full')")
    Spark3Util.loadIcebergTable(DeleteApplicabilityFixture.spark, qualified)
  }

  private def read(t: Table, names: String*): Vector[Row] = {
    val reader = IcebergGenerics.read(t).useSnapshot(t.currentSnapshot().snapshotId())
      .build()
    try reader.asScala.map(r => names.map(name => r.getField(name))).toVector
    finally reader.close()
  }

  private def publish(name: String, t: Table, expected: Seq[Row], actual: Seq[Row],
      facts: (String, Any)*): Unit = {
    val meta = metadata(t)
    require(json(expected.map(r => json(r).toString).sorted) == json(actual.map(r => json(r).toString).sorted))
    val base = Seq[(String, Any)]("record" -> "large-read", "case" -> name, "table" -> t.name(),
      "table_location" -> t.location(), "metadata_location" -> meta.metadataFileLocation(),
      "table_uuid" -> meta.uuid(), "format_version" -> meta.formatVersion(),
      "schema_json" -> SchemaParser.toJson(t.schema()), "spec_json" -> PartitionSpecParser.toJson(t.spec()),
      "snapshot_id" -> t.currentSnapshot().snapshotId(),
      "independent_expected_rows" -> expected, "java_row_read" -> obj("status" -> "success", "rows" -> actual))
    emit(obj((base ++ facts): _*))
    export(t.io(), meta.metadataFileLocation(), "metadata")
    export(t.io(), t.currentSnapshot().manifestListLocation(), "manifest-list")
    t.currentSnapshot().allManifests(t.io()).asScala.foreach(m => export(t.io(), m.path(), "manifest"))
  }

  private def staticRead(): Unit = {
    val t = table("static_read", "(v0 BIGINT NOT NULL, v1 BIGINT NOT NULL)")
    val expected = Seq(Seq[Any](17L, 29L), Seq[Any](31L, 41L))
    val file = data(t, expected)
    t.newAppend().appendFile(file).commit()
    t.refresh()
    val tasks = t.newScan().useSnapshot(t.currentSnapshot().snapshotId()).planFiles()
    val planned = try tasks.asScala.toVector finally tasks.close()
    require(planned.size == 1 && planned.head.deletes().isEmpty)
    val actual = planned.head.file()
    export(t.io(), actual.location(), "data")
    publish("static", t, expected, read(t, "v0", "v1"),
      "data_path" -> actual.location(), "data_size" -> actual.fileSizeInBytes(),
      "record_count" -> actual.recordCount(), "data_sequence_number" -> actual.dataSequenceNumber())
  }

  private def dynamic(name: String, files: Int, deleteCount: Int, mib: Int): Unit = {
    val t = table(name, "(id BIGINT, k BIGINT, v BIGINT, tenant STRING)", "PARTITIONED BY (tenant)")
    // Every row stores the same real tenant identifier. Keep it independent
    // of object keys so the private file path remains short.
    val tenantBytes = (mib * 1024 * 1024) / (deleteCount + 1)
    val tenant = Iterator.from(0).map(i => name + "-" + f"$i%08x").take(tenantBytes / (name.length + 9) + 1)
      .mkString.take(tenantBytes)
    val part = new PartitionData(t.spec().partitionType())
    part.set(0, tenant)
    val append = t.newAppend()
    val expected = (0 until files).flatMap { i =>
      val rowId = i * 10L
      // All equality keys are within the data bounds. The last file alone
      // removes k=0. The two surviving rows have different IDs and equal v.
      val rows = Seq(Seq[Any](rowId, 0L, 3L), Seq[Any](rowId + 1, 10000L, 7L),
        Seq[Any](rowId + 2, 10000L, 7L))
      val writer = new GenericAppenderFactory(t.schema(), t.spec())
        .set("write.metadata.metrics.default", "full")
        .newDataWriter(EncryptedFiles.plainAsEncryptedOutput(output(t, ".parquet")), FileFormat.PARQUET, part)
      try rows.foreach(r => writer.write(record(t.schema(), r :+ tenant))) finally writer.close()
      append.appendFile(writer.toDataFile())
      rows.tail
    }
    append.commit()
    val delta = t.newRowDelta()
    val key = t.schema().select("k")
    val deletes = (1 to deleteCount).map { ordinal =>
      val value = if (ordinal == deleteCount) 0L else ordinal.toLong
      val writer = new GenericAppenderFactory(t.schema(), t.spec(), Array(2), key, null)
        .set("write.metadata.metrics.default", "full")
        .newEqDeleteWriter(EncryptedFiles.plainAsEncryptedOutput(output(t, ".parquet")), FileFormat.PARQUET, part)
      try writer.write(record(key, Seq[Any](value))) finally writer.close()
      val file = writer.toDeleteFile()
      delta.addDeletes(file)
      file.location() -> value
    }.toVector
    delta.commit()
    t.refresh()
    val byPath = deletes.map(_._1).zipWithIndex.toMap
    require(byPath.size == deleteCount)
    val tasks = t.newScan().useSnapshot(t.currentSnapshot().snapshotId()).includeColumnStats().planFiles()
    val planned = try tasks.asScala.map { task =>
      val file = task.file()
      require(file.partition().get(0, classOf[CharSequence]).toString == tenant)
      val ordinals = task.deletes().asScala.toVector.map { d =>
        require(d.content() == FileContent.EQUALITY_DELETES && d.equalityFieldIds().asScala.toList == List(2))
        require(file.dataSequenceNumber().longValue() < d.dataSequenceNumber().longValue())
        require(d.partition().get(0, classOf[CharSequence]).toString == tenant)
        byPath(d.location())
      }
      require(ordinals.sorted == deletes.indices)
      export(t.io(), file.location(), "data")
      val firstOffset = Option(file.splitOffsets()).filterNot(_.isEmpty).map(_.get(0).longValue()).getOrElse(0L)
      obj("path" -> file.location(), "data_sequence" -> file.dataSequenceNumber(),
        "split_start" -> firstOffset, "file_size" -> file.fileSizeInBytes(),
        "record_count" -> file.recordCount(), "delete_ordinals" -> ordinals)
    }.toVector finally tasks.close()
    require(planned.size == files)
    deletes.foreach(d => export(t.io(), d._1, "equality-delete"))
    publish(name, t, expected, read(t, "id", "k", "v"), "tenant_bytes" -> tenant.length,
      "java_tasks" -> planned, "equality_id" -> 2,
      "deletes" -> deletes.map { case (path, k) => obj("path" -> path, "key" -> k) })
  }
}
