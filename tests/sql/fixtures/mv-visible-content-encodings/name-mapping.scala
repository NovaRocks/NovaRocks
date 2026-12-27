// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file to you
// under the Apache License, Version 2.0 (the "License"); you may not use
// this file except in compliance with the License. You may obtain a copy
// of the License at http://www.apache.org/licenses/LICENSE-2.0.

// Loaded after the independent Iceberg Java fixture utilities.
object HiddenEqualityKeyFixture {
  import DeleteApplicabilityFixture._
  import org.apache.hadoop.fs.Path
  import org.apache.parquet.hadoop.ParquetFileReader
  import org.apache.parquet.hadoop.util.HadoopInputFile

  val Mapping = "schema.name-mapping.default"
  val Source = "mapping_source"
  private def activeSpark = org.apache.spark.sql.SparkSession.active

  def qualified(name: String): String = s"ice_rest.$namespace.$name"

  def source(): Table = Spark3Util.loadIcebergTable(activeSpark, qualified(Source))

  def mapping(table: Table, dataColumn: String): String = {
    val id = table.schema().findField("id").fieldId()
    val region = table.schema().findField("region").fieldId()
    s"""[{"field-id":$id,"names":["id"]},{"field-id":$region,"names":["region","$dataColumn"]}]"""
  }

  def loadRows(snapshot: Long): Vector[Long] = {
    activeSpark.catalog.refreshTable(qualified(Source))
    activeSpark.sql(s"SELECT id FROM ${qualified(Source)} VERSION AS OF $snapshot ORDER BY id")
      .collect().toVector.map(_.getLong(0))
  }

  def topology(table: Table, snapshot: Long): Vector[JsonNode] = {
    val tasks = table.newScan().useSnapshot(snapshot).planFiles()
    try tasks.asScala.toVector.map { task =>
      obj("data" -> describe(task.file()), "deletes" -> task.deletes().asScala.toVector.map(describe))
    } finally tasks.close()
  }

  def idlessData(table: Table): DataFile = {
    val directory = table.location().stripSuffix("/") + "/data/legacy"
    val hadoopPath = new Path(directory.replaceFirst("^s3://", "s3a://"))
    val random = new java.util.Random(431L)
    def unusedBytes(): Array[Byte] = {
      val bytes = new Array[Byte](1024 * 1024)
      random.nextBytes(bytes)
      bytes
    }
    val session = activeSpark
    import session.implicits._
    // Keep the actual source scan materially larger than the aggregate result.
    // The extra physical field is outside the Iceberg schema and Name Mapping.
    session.conf.set("spark.sql.parquet.fieldId.write.enabled", "false")
    Seq((1L, "west", "east", unusedBytes()), (2L, "east", "east", unusedBytes()))
      .toDF("id", "zone", "area", "legacy_padding")
      .coalesce(1).write.parquet(hadoopPath.toString)

    val configuration = session.sparkContext.hadoopConfiguration
    val fileSystem = hadoopPath.getFileSystem(configuration)
    val files = fileSystem.listStatus(hadoopPath)
      .filter(file => file.isFile && file.getPath.getName.endsWith(".parquet"))
    require(files.length == 1 && files.head.getLen >= 1024 * 1024, "Expected one padded Parquet file")
    val file = files.head
    val reader = ParquetFileReader.open(HadoopInputFile.fromPath(file.getPath, configuration))
    try {
      val columns = reader.getFooter.getFileMetaData.getSchema.getFields.asScala.toVector
      require(columns.map(_.getName) == Vector("id", "zone", "area", "legacy_padding"))
      require(columns.forall(_.getId == null), "Legacy Parquet unexpectedly contains field IDs")
      emit(obj("record" -> "idless_parquet", "schema" -> reader.getFooter.getFileMetaData.getSchema.toString))
    } finally reader.close()
    DataFiles.builder(table.spec())
      .withPath(file.getPath.toString.replaceFirst("^s3a://", "s3://"))
      .withFileSizeInBytes(file.getLen)
      .withRecordCount(2)
      .build()
  }

  def deleteEast(table: Table): DeleteFile = {
    val key = table.schema().select("region")
    val region = key.findField("region").fieldId()
    val writer = new GenericAppenderFactory(table.schema(), table.spec(), Array(region), key, null)
      .newEqDeleteWriter(
        EncryptedFiles.plainAsEncryptedOutput(output(table, "-east.parquet")),
        FileFormat.PARQUET, partition(table, 1))
    val deleted = GenericRecord.create(key)
    deleted.setField("region", "east")
    try writer.write(deleted) finally writer.close()
    val file = writer.toDeleteFile()
    require(file.recordCount() == 1 && file.equalityFieldIds().asScala.toVector == Vector(region))
    table.newRowDelta().addDeletes(file).commit()
    file
  }

  def createSource(name: String): Table = {
    activeSpark.sql(s"CREATE TABLE ${qualified(name)} (id BIGINT NOT NULL, region STRING) USING iceberg " +
      "TBLPROPERTIES ('format-version'='3','write.row-lineage'='true')")
    Spark3Util.loadIcebergTable(activeSpark, qualified(name))
  }

  def seedEvolution(): Unit = {
    val evolving = createSource("evolving")
    evolving.updateProperties().set(Mapping,
      org.apache.iceberg.mapping.NameMappingParser.toJson(
        org.apache.iceberg.mapping.MappingUtil.create(evolving.schema()))).commit()
    // Keep the projection and the count much smaller than a full source scan.
    val rows = (1L to 8192L).map(i => Seq[Any](i, java.util.UUID.nameUUIDFromBytes(
      java.nio.ByteBuffer.allocate(8).putLong(i).array()).toString))
    evolving.newAppend().appendFile(data(evolving, rows)).commit()
    val history = createSource("history_only")
    history.newAppend().appendFile(data(history, Seq(Seq(1L, "east"), Seq(2L, "west")))).commit()
    val deletion = deleteEast(history)
    history.refresh()
    val snapshot = history.currentSnapshot().snapshotId()
    require(!history.properties().containsKey(Mapping))
    require(topology(history, snapshot).exists(_.get("deletes").size() == 1))
    require(activeSpark.sql(s"SELECT id FROM ${qualified("history_only")} VERSION AS OF $snapshot")
      .collect().map(_.getLong(0)).toVector == Vector(2L))
    emit(obj("record" -> "evolution_seed", "mapping" -> evolving.properties().get(Mapping),
      "from" -> snapshot, "delete" -> describe(deletion), "rows" -> Vector(2L)))
    println("EVOLUTION_SOURCES_READY")
  }

  def dropHistoricalKey(): Unit = {
    val name = qualified("history_only")
    val table = Spark3Util.loadIcebergTable(activeSpark, name)
    val from = table.currentSnapshot().snapshotId()
    table.newOverwrite().overwriteByRowFilter(org.apache.iceberg.expressions.Expressions.alwaysTrue())
      .addFile(data(table, Seq(Seq(3L, "east"), Seq(4L, "west"), Seq(5L, "east")))).commit()
    table.updateSchema().deleteColumn("region").commit()
    table.refresh()
    val to = table.currentSnapshot().snapshotId()
    require(to != from && table.schema().findField("region") == null)
    require(!table.properties().containsKey(Mapping))
    require(topology(table, from).exists(_.get("deletes").size() == 1))
    require(topology(table, to).forall(_.get("deletes").size() == 0))
    activeSpark.catalog.refreshTable(name)
    val rows = activeSpark.sql(s"SELECT id FROM $name VERSION AS OF $to ORDER BY id")
      .collect().map(_.getLong(0)).toVector
    require(rows == Vector(3L, 4L, 5L))
    emit(obj("record" -> "historical_key", "from" -> from, "to" -> to,
      "rows" -> rows, "topology" -> topology(table, to)))
    println("HISTORICAL_KEY_ONLY")
  }

  def addUnrelated(column: String): Unit = {
    val name = qualified("evolving")
    val table = Spark3Util.loadIcebergTable(activeSpark, name)
    val before = table.currentSnapshot().snapshotId()
    def mappingEntries = mapper.readTree(table.properties().get(Mapping)).elements().asScala.toVector
    val previous = mappingEntries
    activeSpark.sql(s"ALTER TABLE $name ADD COLUMNS ($column BIGINT)")
    table.refresh()
    val after = mappingEntries
    val added = after.filterNot(previous.contains(_))
    require(table.currentSnapshot().snapshotId() == before)
    require(previous.forall(after.contains(_)) && added.size == 1)
    require(added.head.get("field-id").asInt() == table.schema().findField(column).fieldId())
    require(added.head.get("names").elements().asScala.map(_.asText()).toVector == Vector(column))
    emit(obj("record" -> "new_mapping_entry", "snapshot" -> before,
      "previous" -> previous, "current" -> after))
    println("MAPPING_EXTENDED")
  }

  def seed(withDelete: Boolean): Unit = {
    val table = createSource(Source)
    table.updateProperties().set(Mapping, mapping(table, "zone")).commit()
    val data = idlessData(table)
    table.newAppend().appendFile(data).commit()
    table.refresh()
    val append = table.currentSnapshot().snapshotId()
    require(loadRows(append) == Vector(1L, 2L))
    if (withDelete) {
      val deletion = deleteEast(table)
      table.refresh()
      val snapshot = table.currentSnapshot().snapshotId()
      require(snapshot != append && table.currentSnapshot().firstRowId() != null)
      require(loadRows(snapshot) == Vector(1L))
      emit(obj("record" -> "old_mapping", "snapshot" -> snapshot, "data_snapshot" -> append,
        "mapping" -> table.properties().get(Mapping), "delete" -> describe(deletion),
        "topology" -> topology(table, snapshot), "rows" -> Vector(1L)))
    }
    println("HIDDEN_EQUALITY_SOURCE_READY")
  }

  def remap(): Unit = {
    val table = source()
    val before = metadata(table)
    val snapshot = table.currentSnapshot().snapshotId()
    val oldTopology = topology(table, snapshot)
    require(table.properties().get(Mapping) == mapping(table, "zone"))
    require(oldTopology.size == 1 && oldTopology.head.get("deletes").size() == 1,
      "The hidden equality file must apply at the original endpoint")
    require(loadRows(snapshot) == Vector(1L))
    table.updateProperties().set(Mapping, mapping(table, "area")).commit()
    table.refresh()
    val updated = metadata(table)
    require(updated.metadataFileLocation() != before.metadataFileLocation())
    require(updated.uuid() == before.uuid() && updated.currentSchemaId() == before.currentSchemaId())
    require(table.currentSnapshot().snapshotId() == snapshot)
    require(updated.snapshots().asScala.map(_.snapshotId()).toVector ==
      before.snapshots().asScala.map(_.snapshotId()).toVector)
    require(topology(table, snapshot) == oldTopology)
    require(loadRows(snapshot).isEmpty)
    emit(obj("record" -> "remapped_snapshot", "snapshot" -> snapshot, "topology" -> oldTopology,
      "old_mapping" -> before.properties().get(Mapping), "new_mapping" -> updated.properties().get(Mapping),
      "old_rows" -> Vector(1L), "new_rows" -> Vector.empty[Long]))
    println("HIDDEN_EQUALITY_MAPPING_CHANGED")
  }

  def laterDelete(): Unit = {
    val table = source()
    val snapshot = table.currentSnapshot().snapshotId()
    val originalMapping = table.properties().get(Mapping)
    val originalTopology = topology(table, snapshot)
    require(originalTopology.forall(_.get("deletes").size() == 0))
    require(loadRows(snapshot) == Vector(1L, 2L))
    val deletion = deleteEast(table)
    table.refresh()
    val newer = table.currentSnapshot().snapshotId()
    require(newer != snapshot && table.properties().get(Mapping) == originalMapping)
    require(topology(table, snapshot) == originalTopology)
    require(loadRows(snapshot) == Vector(1L, 2L))
    require(loadRows(newer) == Vector(1L))
    emit(obj("record" -> "later_hidden_delete", "old_snapshot" -> snapshot, "snapshot" -> newer,
      "old_rows" -> Vector(1L, 2L), "rows" -> Vector(1L), "deletes" -> describe(deletion),
      "topology" -> topology(table, newer)))
    println("HIDDEN_EQUALITY_LATER_SNAPSHOT")
  }

  def observeStorage(name: String, expected: Long): Unit = {
    require(name.matches("__novarocks_mv_storage_[a-z0-9_]+"))
    val table = Spark3Util.loadIcebergTable(activeSpark, qualified(name))
    val snapshot = table.currentSnapshot().snapshotId()
    val rows = activeSpark.sql(s"SELECT entries FROM ${qualified(name)} VERSION AS OF $snapshot")
      .collect().toVector.map(_.getLong(0))
    require(rows == Vector(expected), s"Wrong physical result bag at $snapshot: $rows")
    emit(obj("record" -> "hidden_equality_storage", "table" -> name, "snapshot" -> snapshot,
      "uuid" -> metadata(table).uuid(), "rows" -> rows))
    println("HIDDEN_EQUALITY_STORAGE_OBSERVED")
  }
}
