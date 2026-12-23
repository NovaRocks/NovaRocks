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

object ManifestPruningFixture {
  import DeleteApplicabilityFixture._
  import DeleteApplicabilityAvro._

  def append(t: Table, rows: Seq[Row], p: Int): DataFile = {
    val file = data(t, rows, p)
    t.newFastAppend().appendFile(file).commit()
    t.refresh()
    file
  }

  def phase(name: String, qualified: String, t: Table, s: Snapshot, expected: Seq[Row]): Unit = {
    val reader = IcebergGenerics.read(t).useSnapshot(s.snapshotId()).build()
    try {
      val actual = reader.asScala.map(r =>
        Seq[Any](r.getField("id"), r.getField("p"), r.getField("value").toString)).toVector
      require(actual.sortBy(r => json(r).toString) == expected.sortBy(r => json(r).toString),
        s"$name: independently computed row bag differs from Iceberg's physical read")
    } finally reader.close()
    val manifestList = s.manifestListLocation()
    export(t.io(), manifestList, "manifest-list")
    val sources = s.allManifests(t.io()).asScala.toVector
    val manifests = sources.map { m =>
      val spec = t.specs().get(m.partitionSpecId())
      require(spec != null)
      val summaries = Option(m.partitions()).map(_.asScala.toVector)
      val bounds = summaries.filter(_.size == 1).flatMap(_.headOption)
      def bound(read: ManifestFile.PartitionFieldSummary => java.nio.ByteBuffer): java.lang.Integer =
        bounds.flatMap(summary => Option(read(summary)))
          .map(org.apache.iceberg.types.Conversions.fromByteBuffer[java.lang.Integer](
            org.apache.iceberg.types.Types.IntegerType.get(), _)).orNull
      val lower = bound(_.lowerBound())
      val upper = bound(_.upperBound())
      val kind = if (m.content() == ManifestContent.DELETES) "delete"
        else if (summaries.isEmpty) "missing"
        else if (lower != null && lower.intValue() == 1 && lower == upper) "kept"
        else if (lower != null && lower.intValue() == 2 && lower == upper) "prunable"
        else sys.error(s"Unexpected data manifest summary for ${m.path()}")
      export(t.io(), m.path(), "manifest")
      obj("kind" -> kind, "path" -> m.path(), "spec_id" -> m.partitionSpecId(),
        "content" -> m.content().toString, "length" -> m.length(),
        "snapshot" -> m.snapshotId(), "sequence" -> m.sequenceNumber(),
        "lower" -> lower, "upper" -> upper)
    }
    val receipt = obj("record" -> "manifest-pruning", "case" -> name, "table" -> qualified,
      "snapshot" -> s.snapshotId(), "manifest_list" -> manifestList,
      "manifests" -> manifests, "independent_rows" -> expected)
    if (name == "current") {
      // Keep live file metrics separate from the partition summaries under test.
      def liveFiles[F <: ContentFile[F]](m: ManifestFile, reader: ManifestReader[F]): Vector[JsonNode] =
        try reader.iterator().asScala.map { f =>
          describe(f).asInstanceOf[ObjectNode].put("manifest_path", m.path())
        }.toVector finally reader.close()
      val files = sources.flatMap { m =>
        if (m.content() == ManifestContent.DELETES)
          liveFiles(m, ManifestFiles.readDeleteManifest(m, t.io(), t.specs()))
        else liveFiles(m, ManifestFiles.read(m, t.io(), t.specs()))
      }
      receipt.set[JsonNode]("ship_dates", dateFiles())
      receipt.put("id_field_id", t.schema().findField("id").fieldId())
      receipt.set[JsonNode]("files", json(files))
    }
    emit(receipt)
  }

  def noSummary(t: Table, source: Snapshot, prunable: DataFile): Table = {
    val list = readAvro(t.io(), source.manifestListLocation())
    val prunablePaths = source.dataManifests(t.io()).asScala.filter { manifest =>
      val reader = ManifestFiles.read(manifest, t.io())
      try reader.iterator().asScala.exists(_.location() == prunable.location())
      finally reader.close()
    }.map(_.path()).toSet
    require(prunablePaths.size == 1)
    val rows = list.rows.map { descriptor =>
      if (prunablePaths.contains(descriptor.get("manifest_path").toString))
        patch(descriptor)(_.put("partitions", null))
      else descriptor
    }
    val listPath = unique(t, "manifest-without-summary", ".avro")
    writeAvro(t.io(), listPath, list.copy(rows = rows))
    val tree = mapper.readTree(TableMetadataParser.toJson(metadata(t))).asInstanceOf[ObjectNode]
    tree.get("snapshots").elements().asScala
      .find(_.get("snapshot-id").asLong() == source.snapshotId()).get
      .asInstanceOf[ObjectNode].put("manifest-list", listPath)
    val metadataPath = unique(t, "manifest-without-summary", ".metadata.json")
    val out = t.io().newOutputFile(metadataPath).create()
    try out.write(mapper.writeValueAsBytes(tree)) finally out.close()
    val id = org.apache.iceberg.catalog.TableIdentifier.of(namespace, prefix + "_without_summary")
    val catalog = Spark3Util.loadIcebergCatalog(DeleteApplicabilityFixture.spark, "ice_rest")
    val registered = catalog.registerTable(id, metadataPath)
    require(metadata(registered).metadataFileLocation() == metadataPath)
    registered
  }

  // Obtain the actual live objects and date bounds from the pinned snapshot.
  def dateFiles(): JsonNode = {
    val qualified = s"ice_rest.$namespace.${prefix}_ship_dates"
    DeleteApplicabilityFixture.spark.sql(
      s"CREATE TABLE $qualified (d DATE, v STRING) USING iceberg TBLPROPERTIES ('format-version'='2')")
    val t = Spark3Util.loadIcebergTable(DeleteApplicabilityFixture.spark, qualified)
    for (year <- 1994 to 1996) {
      val rows = Seq(1, 12).map(month => Seq[Any](java.time.LocalDate.of(year, month, 1), s"$year-$month"))
      append(t, rows, 0)
    }
    val snapshot = t.currentSnapshot().snapshotId()
    val field = t.schema().findField("d")
    def days(buffer: java.nio.ByteBuffer): Int =
      org.apache.iceberg.types.Conversions.fromByteBuffer[java.lang.Integer](field.`type`(), buffer).intValue()
    val tasks = t.newScan().useSnapshot(snapshot).includeColumnStats().planFiles()
    val files = try tasks.iterator().asScala.map { task =>
      val file = task.file()
      obj("path" -> file.location(), "lower" -> days(file.lowerBounds().get(field.fieldId())),
        "upper" -> days(file.upperBounds().get(field.fieldId())), "rows" -> file.recordCount())
    }.toVector finally tasks.close()
    obj("table" -> qualified, "snapshot" -> snapshot, "files" -> files)
  }

  def run(): Unit = {
    val t = create("manifest_phase", 2, partitioned = false)
    val globalSpec = t.spec()
    t.updateSpec().addField("p").commit()
    t.refresh()
    val keep: Seq[Row] = Seq(Seq(11L, 1, "keep"), Seq(11L, 1, "keep"))
    val other: Seq[Row] = Seq(Seq(21L, 2, "other"))
    append(t, keep :+ Seq(12L, 1, "global-deleted"), 1)
    val skip = append(t, other :+ Seq(22L, 2, "position-deleted"), 2)
    val key = t.schema().select("id")
    val writer = new GenericAppenderFactory(t.schema(), globalSpec, Array(1), key, null)
      .newEqDeleteWriter(EncryptedFiles.plainAsEncryptedOutput(output(t, ".parquet")),
        FileFormat.PARQUET, new PartitionData(globalSpec.partitionType()))
    try writer.write(record(key, Seq(12L))) finally writer.close()
    t.newRowDelta().addDeletes(writer.toDeleteFile())
      .addDeletes(positionDelete(t, Seq((skip.location(), 1L)), 2)).commit()
    t.refresh()
    val old = t.currentSnapshot()
    val later: Seq[Row] = Seq(Seq(13L, 1, "later"))
    append(t, later, 1)
    val current = t.currentSnapshot()
    val table = s"ice_rest.$namespace.${prefix}_manifest_phase"
    phase("historical", table, t, old, keep ++ other)
    phase("current", table, t, current, keep ++ other ++ later)
    val control = noSummary(t, current, skip)
    phase("missing-summary", s"ice_rest.$namespace.${prefix}_without_summary",
      control, control.currentSnapshot(), keep ++ other ++ later)
  }
}
