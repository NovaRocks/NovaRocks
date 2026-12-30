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


object OrcDeleteFixture {
  import DeleteApplicabilityFixture._
  import org.apache.iceberg.types.{Conversions, Types}

  // Fixed inputs and independent stripe directories are documented in README.md.
  val orders = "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"
  val stored = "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"
  val day = "T1JD/xb//7ekygr/CgoGEAEYAggBCgYQAhgGCAEKBhACGAIIBRICCAASAggAEgIIABoDVVRDCAMQMxoKCAMQABgKICkoASIOCAwSAgECGgJpZBoCdHMiEwgEOg8KCmljZWJlcmcuaWQSATEiEwgJOg8KCmljZWJlcmcuaWQSATIwARAAIgIADIL0AwNPUkMITCgAEQ=="
  val binaryKeys = "T1JD/BYYGhz/sICBgoOEhYaHiImKi4yNjo+AgYKDhIWGh4iJiouMjY6PgIGCg4SFhoeIiYqLjI2OjwAAEP+wgIGCg4SFhoeIiYqLjI2Oj4CBgoOEhYaHiImKi4yNjo+AgYKDhIWGh4iJiouMjY6PAAAQ/7CAgYKDhIWGh4iJiouMjY6PgIGCg4SFhoeIiYqLjI2Oj4CBgoOEhYaHiImKi4yNjo8AABD/sICBgoOEhYaHiImKi4yNjo+AgYKDhIWGh4iJiouMjY6PgIGCg4SFhoeIiYqLjI2OjwAAEPwAAv7/ut2DBY7algH8AQCQrAGk2w4KBhABGAUIAQoGEAIYAggACgYQAhgwCAEKBhACGAMIAgoGEAMYAggACgYQAxgwCAEKBhADGAMIAgoGEAQYAggACgYQBBgwCAEKBhAEGAMIAgoGEAUYAggACgYQBRgwCAEKBhAFGAMIAgoGEAYYDQgBCgYQBxgJCAESAggAEgIIABICCAASAggAEgIIABICCAASAggAEgIIAAgDEIcDGgwIAxAAGO8BIJgBKAQiOQgMEgcBAgMEBQYHGgJpZBoFYnl0ZXMaBWZpeGVkGgR1dWlkGgh1bm1hcmtlZBoFY2xvY2saA2RheSITCAQ6DwoKaWNlYmVyZy5pZBIBMSIyCAg6DwoKaWNlYmVyZy5pZBIBMjodChNpY2ViZXJnLmJpbmFyeS10eXBlEgZCSU5BUlkiRwgIOg8KCmljZWJlcmcuaWQSATM6HAoTaWNlYmVyZy5iaW5hcnktdHlwZRIFRklYRUQ6FAoOaWNlYmVyZy5sZW5ndGgSAjE2IjAICDoPCgppY2ViZXJnLmlkEgE0OhsKE2ljZWJlcmcuYmluYXJ5LXR5cGUSBFVVSUQiEwgIOg8KCmljZWJlcmcuaWQSATUiLggEOg8KCmljZWJlcmcuaWQSATY6GQoRaWNlYmVyZy5sb25nLXR5cGUSBFRJTUUiEwgPOg8KCmljZWJlcmcuaWQSATcwBBAAIgIADIL0AwNPUkMI7gIoABI="

  private def table(label: String, columns: String, version: Int = 2, spec: String = ""): Table = {
    val name = s"ice_rest.$namespace.${prefix}_$label"
    spark.sql(s"CREATE TABLE $name ($columns) USING iceberg $spec " +
      s"TBLPROPERTIES ('format-version'='$version', 'read.split.target-size'='411', " +
      "'write.metadata.metrics.default'='full')")
    Spark3Util.loadIcebergTable(spark, name)
  }

  private def orderTable(label: String, version: Int = 2, global: Boolean = false): Table = {
    val padding = (6 to 16).map(i => s"pad$i INT").mkString(", ")
    val t = table(label, "order_id BIGINT, region STRING, customer_id INT, rating DOUBLE, " +
      s"p INT, $padding, amount BIGINT", version, if (global) "" else "PARTITIONED BY (p)")
    t.updateSchema().addColumn("buyer", Types.StructType.of(
      Types.NestedField.optional(19, "code", Types.IntegerType.get()))).commit()
    t.refresh()
    require(t.schema().findField("amount").fieldId() == 17 &&
      t.schema().findField("buyer.code").fieldId() == 19)
    t
  }

  private def upload(t: Table, payload: String): DataFiles.Builder = {
    val raw = java.util.Base64.getDecoder.decode(payload)
    val dest = output(t, ".orc")
    val stream = dest.create()
    try stream.write(raw) finally stream.close()
    require(java.util.Arrays.equals(raw, bytes(t.io(), dest.location())))
    DataFiles.builder(t.spec()).withPath(dest.location()).withFormat(FileFormat.ORC)
      .withPartition(partition(t, 1)).withFileSizeInBytes(raw.length.toLong)
  }

  private def equalityKeys(t: Table, fields: Seq[String], values: Seq[Row]): DeleteFile = {
    val schema = t.schema().select(fields: _*)
    val ids = fields.map(name => schema.findField(name).fieldId()).toArray
    val writer = new GenericAppenderFactory(t.schema(), t.spec(), ids, schema, null)
      .set("write.metadata.metrics.default", "full")
      .newEqDeleteWriter(EncryptedFiles.plainAsEncryptedOutput(output(t, ".parquet")),
        FileFormat.PARQUET, partition(t, 1))
    try values.foreach(v => writer.write(record(schema, v))) finally writer.close()
    writer.toDeleteFile()
  }

  // Read raw live descriptors. A scan's delete index could already have pruned
  // the timestamp case, or ignored the prefix of the partial-offset input.
  private def capture(t: Table, label: String, phase: String, inputs: JsonNode): Unit = {
    t.refresh()
    val snapshot = t.currentSnapshot()
    if (phase != "final") t.manageSnapshots().createTag(phase, snapshot.snapshotId()).commit()
    val meta = metadata(t).metadataFileLocation()
    export(t.io(), meta, "metadata")
    export(t.io(), snapshot.manifestListLocation(), "manifest-list")
    def files[F <: ContentFile[F]](m: ManifestFile, reader: ManifestReader[F]): Vector[JsonNode] =
      try reader.iterator().asScala.map { f =>
        export(t.io(), f.location(), if (f.content() == FileContent.DATA) "data" else "delete")
        val deleted = f match {
          case d: DeleteFile if d.format() == FileFormat.PUFFIN =>
            val start = d.contentOffset().intValue()
            val end = start + d.contentSizeInBytes().intValue()
            val blob = bytes(t.io(), d.location()).slice(start, end)
            val index = PositionDeleteIndex.deserialize(blob, d)
            (0L until 4L).filter(index.isDeleted).toVector
          case _ => Vector.empty[Long]
        }
        obj("file" -> describe(f), "dv_positions" -> deleted, "manifest" -> m.path(), "offsets" -> f.splitOffsets(),
          "first_row_id" -> f.firstRowId(), "manifest_first_row_id" -> m.firstRowId(),
          "p" -> (if (t.spec().isUnpartitioned()) null else f.partition().get(0, classOf[java.lang.Integer])))
      }.toVector finally reader.close()
    val live = snapshot.allManifests(t.io()).asScala.toVector.flatMap { m =>
      export(t.io(), m.path(), "manifest")
      if (m.content() == ManifestContent.DELETES)
        files(m, ManifestFiles.readDeleteManifest(m, t.io(), t.specs()))
      else files(m, ManifestFiles.read(m, t.io(), t.specs()))
    }
    emit(obj("record" -> "orc-deletes", "case" -> label, "phase" -> phase,
      "snapshot" -> snapshot.snapshotId(), "parent" -> snapshot.parentId(),
      "sequence" -> snapshot.sequenceNumber(), "metadata" -> meta,
      "manifest_list" -> snapshot.manifestListLocation(), "files" -> live,
      "schema" -> mapper.readTree(SchemaParser.toJson(t.schema())),
      "spec" -> mapper.readTree(PartitionSpecParser.toJson(t.spec())), "inputs" -> inputs))
  }

  private def order(id: Long, p: Int): Row =
    Seq[Any](id, "CN", 101, 0.5d, p) ++ Seq.fill(11)(null) ++ Seq[Any](id * 100L, null)

  private def orderFile(t: Table, layout: String, singleRange: Boolean = false): DataFile = {
    val builder = upload(t, if (layout == "stored") stored else orders).withRecordCount(4L)
    if (layout != "absent" && !(singleRange && layout == "stored")) {
      val offsets = layout match {
        case "partial" => Seq(411L)
        case "stored" => Seq(3L, 513L)
        case "full" => Seq(3L, 411L)
      }
      builder.withSplitOffsets(offsets.map(Long.box).asJava)
    }
    builder.build()
  }

  def positions(version: Int, layout: String, singleRange: Boolean = false): Unit = {
    val label = s"v${version}_$layout"
    val t = orderTable(label, version)
    if (singleRange) {
      t.updateProperties().set("read.split.target-size", "1048576").commit()
      t.refresh()
    }
    val o = orderFile(t, layout, singleRange)
    if (version == 3) {
      // Reserve IDs 0..999, then replace that file. The last order may keep
      // its old ID (900) and sequence (1), or inherit both from the new file.
      val seed = data(t, (0L until 1000L).map(id => order(id, 1)))
      t.newFastAppend().appendFile(seed).commit()
      t.newOverwrite().deleteFile(seed).addFile(o).commit()
    } else t.newFastAppend().appendFile(o).commit()
    val p = data(t, Seq(order(10L, 1)))
    t.newFastAppend().appendFile(p).commit()
    val inputs = obj("target" -> o.location(), "position" -> 2, "customer" -> 102,
      "split_target" -> t.properties().get("read.split.target-size").toLong)
    capture(t, label, "original", inputs)
    val target = Seq(o.location() -> 2L)
    val d = if (version == 3) dv(t, target).head else positionDelete(t, target)
    t.newRowDelta().addDeletes(d).commit()
    capture(t, label, "position_only", inputs)
    t.newRowDelta().addDeletes(equalityKeys(t, Seq("customer_id"), Seq(Seq(102)))).commit()
    capture(t, label, "final", inputs)
  }

  private def sameCommit(kind: String): Unit = {
    val label = "same_" + kind
    val t = orderTable(label)
    val o = orderFile(t, "full")
    t.newFastAppend().appendFile(data(t, Seq(order(10L, 1))))
      .appendFile(data(t, Seq(order(9L, 2)), 2)).commit()
    val d = if (kind == "position") positionDelete(t, Seq(o.location() -> 2L))
      else equalityKeys(t, Seq("customer_id"), Seq(Seq(101)))
    t.newRowDelta().addRows(o).addDeletes(d).commit()
    capture(t, label, "final", obj("target" -> o.location(), "customer" -> 101, "position" -> 2))
  }

  private def composite(): Unit = {
    val label = "composite"
    val t = orderTable(label, global = true)
    val o = orderFile(t, "full")
    t.newFastAppend().appendFile(o).appendFile(data(t, Seq(order(10L, 1)))).commit()
    val keys = Seq(Seq[Any](101,1000L), Seq[Any](101,1100L), Seq[Any](101,1100L), Seq[Any](999,1300L))
    val inputs = obj("keys" -> keys, "rows" -> Seq(
      Seq[Any](10,"CN",101,1000,true), Seq[Any](11,"CN",101,1100,true),
      Seq[Any](12,"US",102,1200,false), Seq[Any](13,"CN",103,1300,false),
      Seq[Any](14,"CN",101,1400,false)))
    capture(t, label, "original", inputs)
    t.newRowDelta().addDeletes(equalityKeys(t, Seq("customer_id", "amount"), keys)).commit()
    capture(t, label, "final", inputs)
  }

  private def invalid(): Unit = {
    val label = "bad_key"
    val t = orderTable(label)
    t.newFastAppend().appendFile(orderFile(t, "full")).commit()
    capture(t, label, "original", obj("key" -> "1.5"))
    t.newRowDelta().addDeletes(equalityKeys(t, Seq("rating"), Seq(Seq(1.5d)))).commit()
    capture(t, label, "final", obj("key" -> "1.5"))
  }

  def timestamp(bounded: Boolean): Unit = {
    val label = if (bounded) "bounded" else "unbounded"
    val t = table(label, "amount BIGINT, ts TIMESTAMP_NTZ")
    val bound = Conversions.toByteBuffer(Types.TimestampType.withoutZone(), Long.box(-999999L))
    def bounds = if (bounded) java.util.Collections.singletonMap(Int.box(2), bound.duplicate()) else null
    val noNulls = java.util.Collections.singletonMap(Int.box(2), Long.box(0L))
    val metrics = new Metrics(Long.box(1L), null, null, noNulls, null, bounds, bounds)
    t.newFastAppend().appendFile(upload(t, day).withMetrics(metrics).build()).commit()
    val inputs = obj("seconds_from_2015" -> -1420070400L, "nanos" -> 1000, "key_us" -> 1)
    capture(t, label, "original", inputs)
    val ts = java.time.LocalDateTime.of(1970,1,1,0,0,0,1000)
    t.newRowDelta().addDeletes(equalityKeys(t, Seq("ts"), Seq(Seq(ts)))).commit()
    capture(t, label, "final", inputs)
  }

  private def bytesKey(column: String): Unit = {
    val label = "key_" + column
    val t = table(label, "id BIGINT")
    t.updateSchema().addColumn("b", Types.BinaryType.get())
      .addColumn("f", Types.FixedType.ofLength(16)).addColumn("u", Types.UUIDType.get()).commit()
    t.refresh()
    t.newFastAppend().appendFile(upload(t, binaryKeys).withRecordCount(4L).build()).commit()
    val raw = (128 to 143).map(_.toByte).toArray
    val buffer = java.nio.ByteBuffer.wrap(raw)
    val key: Any = column match {
      case "b" => buffer
      case "f" => raw
      case "u" => new java.util.UUID(buffer.getLong(), buffer.getLong())
    }
    val inputs = obj("encoding" -> "DIRECT", "bytes" -> java.util.Base64.getEncoder.encodeToString(raw),
      "hits" -> Seq(11, 13, 14))
    capture(t, label, "original", inputs)
    t.newRowDelta().addDeletes(equalityKeys(t, Seq(column), Seq(Seq(key)))).commit()
    capture(t, label, "final", inputs)
  }

  def run(): Unit = {
    Seq(2, 3).foreach(v => Seq("full", "partial", "absent").foreach(layout => positions(v, layout)))
    positions(3, "stored")
    Seq("position","equality").foreach(sameCommit)
    composite()
    invalid()
    Seq(true, false).foreach(timestamp)
    Seq("b", "f", "u").foreach(bytesKey)
  }
}
