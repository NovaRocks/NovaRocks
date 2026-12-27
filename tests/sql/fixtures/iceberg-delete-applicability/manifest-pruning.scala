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
      receipt.set[JsonNode]("bucket_files", bucketFiles())
      receipt.set[JsonNode]("hour_manifests", hourManifests())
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

  // The ids on both sides of 42 for bucket(16, id) 0 to 15, in bucket order.
  // Every file therefore has id bounds that contain 42. The buckets come from a
  // separate Murmur3 computation, not from the Iceberg transform checked below.
  val bucketIds: Vector[(Long, Long)] = Vector(
    (29L, 43L), (6L, 44L), (-4L, 64L), (34L, 1001L), (1L, 66L), (23L, 46L), (4L, 57L), (5L, 54L),
    (15L, 48L), (14L, 45L), (16L, 79L), (30L, 87L), (0L, 52L), (13L, 56L), (36L, 71L), (8L, 49L))

  // One manifest lists one file per bucket. Bucket 14 holds three rows with
  // id = 42, and a position delete removes the middle one.
  def bucketFiles(): JsonNode = {
    val target = 42L
    val targetBucket = 14
    val deletedPosition = 2
    val qualified = s"ice_rest.$namespace.${prefix}_bucketed_ids"
    DeleteApplicabilityFixture.spark.sql(
      s"CREATE TABLE $qualified (id BIGINT, row_id BIGINT) USING iceberg " +
        "PARTITIONED BY (bucket(16, id)) TBLPROPERTIES ('format-version'='2')")
    val t = Spark3Util.loadIcebergTable(DeleteApplicabilityFixture.spark, qualified)
    val field = t.schema().findField("id")
    val transform = t.spec().fields().get(0).transform()
      .asInstanceOf[org.apache.iceberg.transforms.Transform[java.lang.Long, java.lang.Integer]]
      .bind(field.`type`())
    val rows: Vector[Vector[(Long, Long)]] = bucketIds.zipWithIndex.map { case ((low, high), bucket) =>
      val ids = if (bucket == targetBucket) Vector(low, target, target, target, high) else Vector(low, high)
      ids.foreach(id => require(transform.apply(Long.box(id)).intValue() == bucket,
        s"id $id does not belong to bucket $bucket"))
      ids.zipWithIndex.map { case (id, position) => (id, bucket * 10L + position) }
    }
    val written = rows.zipWithIndex.map { case (content, bucket) =>
      data(t, content.map { case (id, rowId) => Seq[Any](id, rowId) }, bucket)
    }
    val commit = t.newFastAppend()
    written.foreach(file => commit.appendFile(file))
    commit.commit()
    t.newRowDelta().addDeletes(positionDelete(t,
      Seq((written(targetBucket).location(), deletedPosition.toLong)), targetBucket)).commit()
    t.refresh()
    val snapshot = t.currentSnapshot()

    val deletedRow = rows(targetBucket)(deletedPosition)
    val remaining = rows.flatten.filter(_ != deletedRow)
    val reader = IcebergGenerics.read(t).useSnapshot(snapshot.snapshotId()).build()
    val actual = try reader.asScala.map(r => (r.getField("id").asInstanceOf[java.lang.Long].longValue(),
      r.getField("row_id").asInstanceOf[java.lang.Long].longValue())).toVector finally reader.close()
    require(actual.sorted == remaining.sorted, "Bucketed rows differ from Iceberg's physical read")

    val manifests = snapshot.dataManifests(t.io()).asScala.toVector
    require(manifests.size == 1, s"Expected one data manifest, found ${manifests.size}")
    def bound(buffer: java.nio.ByteBuffer): Long =
      org.apache.iceberg.types.Conversions.fromByteBuffer[java.lang.Long](field.`type`(), buffer).longValue()
    val entries = ManifestFiles.read(manifests.head, t.io(), t.specs())
    val files = try entries.iterator().asScala.map { file =>
      val bucket = file.partition().get(0, classOf[java.lang.Integer]).intValue()
      val lower = bound(file.lowerBounds().get(field.fieldId()))
      val upper = bound(file.upperBounds().get(field.fieldId()))
      require(file.location() == written(bucket).location(), s"Bucket $bucket lists another file")
      require(lower < target && target < upper, s"Bucket $bucket can be excluded by its id bounds")
      (bucket, obj("bucket" -> bucket, "path" -> file.location(), "lower" -> lower, "upper" -> upper))
    }.toVector finally entries.close()
    require(files.map(_._1).sorted == bucketIds.indices.toVector, "Expected buckets 0 to 15 once each")
    obj("table" -> qualified, "snapshot" -> snapshot.snapshotId(), "target_bucket" -> targetBucket,
      "files" -> files.map(_._2),
      "kept_rows" -> remaining.filter(_._1 == target).map { case (id, rowId) => Seq[Any](id, rowId) },
      "deleted_row_id" -> deletedRow._2)
  }

  // Four commits write one hour each, so each manifest covers exactly one hour.
  // The first and last hours contain a repeated row.
  def hourManifests(): JsonNode = {
    val hours: Map[Int, Vector[String]] = Map(
      493831 -> Vector("07:00:00", "07:00:00"),
      493832 -> Vector("08:00:00", "08:59:59.999999"),
      493833 -> Vector("09:00:00", "09:30:00"),
      493834 -> Vector("10:00:00", "10:00:00"))
    val qualified = s"ice_rest.$namespace.${prefix}_hourly_events"
    DeleteApplicabilityFixture.spark.sql(
      s"CREATE TABLE $qualified (ts TIMESTAMP_NTZ, payload STRING) USING iceberg " +
        "PARTITIONED BY (hours(ts)) TBLPROPERTIES ('format-version'='2')")
    val t = Spark3Util.loadIcebergTable(DeleteApplicabilityFixture.spark, qualified)
    require(t.schema().findType("ts") == org.apache.iceberg.types.Types.TimestampType.withoutZone())
    def timestamp(time: String): java.time.LocalDateTime = java.time.LocalDateTime.parse("2026-05-03T" + time)
    val written = hours.toVector.sortBy(_._1).map { case (hour, times) =>
      times.foreach(time => require(
        timestamp(time).toEpochSecond(java.time.ZoneOffset.UTC) / 3600 == hour, s"$time is not in hour $hour"))
      hour -> append(t, times.map(time => Seq[Any](timestamp(time), time)), hour).location()
    }.toMap
    val snapshot = t.currentSnapshot()

    val reader = IcebergGenerics.read(t).useSnapshot(snapshot.snapshotId()).build()
    val actual = try reader.asScala.map(r => (r.getField("ts").toString, r.getField("payload").toString))
      .toVector finally reader.close()
    require(actual.sorted == hours.values.flatten.map(time => (timestamp(time).toString, time)).toVector.sorted,
      "Hourly rows differ from Iceberg's physical read")

    def hourOf(buffer: java.nio.ByteBuffer): Int =
      org.apache.iceberg.types.Conversions.fromByteBuffer[java.lang.Integer](
        org.apache.iceberg.types.Types.IntegerType.get(), buffer).intValue()
    val manifests = snapshot.dataManifests(t.io()).asScala.toVector.map { m =>
      require(m.partitions().size() == 1)
      val summary = m.partitions().get(0)
      val hour = hourOf(summary.lowerBound())
      require(hour == hourOf(summary.upperBound()), s"${m.path()} covers more than one hour")
      val entries = ManifestFiles.read(m, t.io(), t.specs())
      val files = try entries.iterator().asScala.map(_.location()).toVector finally entries.close()
      require(files == Vector(written(hour)), s"Hour $hour lists another file")
      (hour, obj("hour" -> hour, "path" -> m.path(), "payloads" -> hours(hour)))
    }
    require(manifests.map(_._1).sorted == hours.keys.toVector.sorted, "Expected one manifest per hour")
    obj("table" -> qualified, "manifests" -> manifests.map(_._2))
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
