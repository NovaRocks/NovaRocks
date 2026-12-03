// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations

import org.apache.iceberg.{BaseTable, DataFile, TableOperations}
import org.apache.iceberg.data.Record
import org.apache.iceberg.data.parquet.GenericParquetReaders
import org.apache.iceberg.expressions.Expressions
import org.apache.iceberg.parquet.Parquet
import org.apache.iceberg.types.Types

object TableChangesFixture {
  private def fixed(t: Table, id: Long): Table = {
    val delegate = t.asInstanceOf[HasTableOperations].operations()
    val operations = new TableOperations {
      override def current(): TableMetadata = delegate.current()
      override def refresh(): TableMetadata = delegate.refresh()
      override def commit(base: TableMetadata, update: TableMetadata): Unit =
        delegate.commit(base, update)
      override def io() = delegate.io()
      override def encryption() = delegate.encryption()
      override def metadataFileLocation(name: String): String = delegate.metadataFileLocation(name)
      override def locationProvider() = delegate.locationProvider()
      override def newSnapshotId(): Long = id
      override def requireStrictCleanup(): Boolean = delegate.requireStrictCleanup()
    }
    new BaseTable(operations, t.name())
  }

  private def file(t: Table, label: String, values: Seq[Long], region: Option[Int] = None,
      properties: Map[String, String] = Map.empty): DataFile = {
    val tuple = new PartitionData(t.spec().partitionType())
    region.foreach(value => tuple.set(0, Int.box(value)))
    val writer = new GenericAppenderFactory(t.schema(), t.spec()).setAll(properties.asJava)
      .newDataWriter(EncryptedFiles.plainAsEncryptedOutput(
        Iru5SparkCommitInterop.output(t, label, ".parquet")), FileFormat.PARQUET, tuple)
    try values.foreach { id =>
      val row = GenericRecord.create(t.schema())
      row.set(0, Long.box(id))
      row.setField("_change_type", "paid")
      region.foreach(value => row.setField("region", Int.box(value)))
      writer.write(row)
    } finally writer.close()
    writer.toDataFile()
  }

  private def observed(t: Table, id: Long, parent: Option[Long], operation: String): Snapshot = {
    t.refresh()
    val snapshot = t.snapshot(id)
    require(snapshot != null && Option(snapshot.parentId()).map(_.longValue()) == parent)
    require(snapshot.operation() == operation && snapshot.schemaId() != null)
    Iru5SparkCommitInterop.assertManifestLengths(t, snapshot)
    println(s"TRC10_SNAPSHOT id=$id parent=$parent operation=$operation " +
      s"time=${snapshot.timestampMillis()} schema=${snapshot.schemaId()} " +
      s"uuid=${Iru5SparkCommitInterop.metadata(t).uuid()} " +
      s"manifests=${snapshot.allManifests(t.io()).asScala.map(_.path()).mkString(",")}")
    snapshot
  }

  private def rows[A](t: Table, input: DataFile, schema: org.apache.iceberg.Schema)
      (project: Record => A): Vector[A] = {
    val reader = Parquet.read(t.io().newInputFile(input.location())).project(schema)
      .createReaderFunc(fileSchema => GenericParquetReaders.buildReader(schema, fileSchema))
      .build[Record]()
    try reader.asScala.map(project).toVector
    finally reader.close()
  }

  def normal(spark: SparkSession, name: String): Unit = {
    spark.sql(s"CREATE NAMESPACE IF NOT EXISTS ${name.split("\\.").dropRight(1).mkString(".")}")
    spark.sql(s"CREATE TABLE $name (order_id BIGINT, _change_type STRING) USING iceberg " +
      "TBLPROPERTIES ('format-version'='3', 'commit.manifest-merge.enabled'='false')")
    val t = Iru5SparkCommitInterop.table(spark, name)
    fixed(t, 101).newFastAppend().appendFile(file(t, "start", Seq.empty)).commit()
    observed(t, 101, None, "append")
    val inserted = file(t, "inserted", Seq(7, 7))
    fixed(t, 96).newFastAppend().appendFile(inserted).commit()
    val added = observed(t, 96, Some(101L), "append")
    require(added.addedDataFiles(t.io()).asScala.map(_.location()).toSeq == Seq(inserted.location()))
    val rewritten = file(t, "rewritten", Seq(7, 7))
    fixed(t, 103).newRewrite().rewriteFiles(Set(inserted).asJava, Set(rewritten).asJava).commit()
    val replaced = observed(t, 103, Some(96L), "replace")
    require(replaced.addedDataFiles(t.io()).asScala.map(_.location()).toSeq == Seq(rewritten.location()))
    fixed(t, 104).newDelete().deleteFile(rewritten).commit()
    val deleted = observed(t, 104, Some(103L), "delete")
    require(deleted.removedDataFiles(t.io()).asScala.map(_.location()).toSeq == Seq(rewritten.location()))
    require(deleted.firstRowId() != null && deleted.addedRows() == Long.box(0L),
      "The empty current snapshot must carry v3 row lineage for the aggregate MV")
    for (dataFile <- Seq(inserted, rewritten)) {
      val actual = rows(t, dataFile, t.schema()) { row =>
        (row.get(0, classOf[java.lang.Long]).longValue(), row.getField("_change_type").toString)
      }
      require(actual == Vector((7L, "paid"), (7L, "paid")))
      println(s"TRC10_DATA path=${dataFile.location()} rows=$actual")
    }
    val current = t.newScan().planFiles()
    try require(current.asScala.map(_.file().recordCount()).sum == 0L)
    finally current.close()
  }

  def history(spark: SparkSession, name: String): Unit = {
    val t = Iru5SparkCommitInterop.table(spark, name)
    t.updateSchema().addColumn("region", Types.IntegerType.get()).commit()
    t.updateSpec().addField(Expressions.ref("region")).commit()
    t.refresh()
    val oldSchema = t.schema()
    val old = file(t, "partitioned", Seq(17), Some(-7))
    fixed(t, 160).newFastAppend().appendFile(old).commit()
    val added = observed(t, 160, Some(104L), "append")
    fixed(t, 169).newDelete().deleteFile(old).commit()
    val deleted = observed(t, 169, Some(160L), "delete")
    val removed = deleted.removedDataFiles(t.io()).asScala.map(_.location().toString).toVector
    require(removed == Vector(old.location().toString), s"Removed historical files: $removed")
    t.updateSchema().updateColumn("region", Types.LongType.get()).commit()
    t.updateSpec().removeField("region").commit()
    val oldBusinessId = oldSchema.findField("_change_type").fieldId()
    t.updateSchema().deleteColumn("region").deleteColumn("_change_type")
      .renameColumn("order_id", "order_key").commit()
    t.updateSchema().addColumn("_change_type", Types.StringType.get()).commit()
    t.refresh()
    val newBusinessId = t.schema().findField("_change_type").fieldId()
    require(newBusinessId != oldBusinessId)
    fixed(t, 170).newFastAppend().appendFile(file(t, "empty-end", Seq.empty)).commit()
    observed(t, 170, Some(169L), "append")
    val actual = rows(t, old, oldSchema) { row =>
      (row.get(0, classOf[java.lang.Long]).longValue(),
        row.getField("region").asInstanceOf[java.lang.Integer].intValue())
    }
    require(actual == Vector((17L, -7)))
    val entry = added.addedDataFiles(t.io()).asScala.find(_.location() == old.location()).get
    require(entry.partition().get(0, classOf[java.lang.Integer]).intValue() == -7)
    println(s"TRC10_HISTORICAL path=${entry.location()} spec=${entry.specId()} " +
      s"schema=${oldSchema.schemaId()} tuple=-7 type=INT row=17 " +
      s"old_business_id=$oldBusinessId new_business_id=$newBusinessId")
  }

  def rejected(spark: SparkSession, name: String): Unit = {
    val t = Iru5SparkCommitInterop.table(spark, name)
    t.manageSnapshots().createBranch("trc10_branch", 170L).commit()
    val current = file(t, "row-delete-target", Seq(81, 82))
    fixed(t, 181).newFastAppend().appendFile(current).commit()
    observed(t, 181, Some(170L), "append")
    fixed(t, 190).newFastAppend().toBranch("trc10_branch")
      .appendFile(file(t, "branch", Seq(99))).commit()
    observed(t, 190, Some(170L), "append")
    val writer = new BaseDVFileWriter(new java.util.function.Supplier[OutputFile] {
      override def get(): OutputFile = Iru5SparkCommitInterop.output(t, "deletion-vector", ".puffin")
    }, new java.util.function.Function[String, PositionDeleteIndex] {
      override def apply(path: String): PositionDeleteIndex = null
    })
    try writer.delete(current.location(), 0L, t.spec(), current.partition())
    finally writer.close()
    val deletes = writer.result().deleteFiles().asScala.toVector
    require(deletes.size == 1 && deletes.head.referencedDataFile() == current.location())
    fixed(t, 182).newRowDelta().addDeletes(deletes.head).commit()
    val snapshot = observed(t, 182, Some(181L), "delete")
    require(!snapshot.deleteManifests(t.io()).isEmpty)
  }

  def expire(spark: SparkSession, name: String): Unit = {
    val t = Iru5SparkCommitInterop.table(spark, name)
    require(t.snapshot(190L) != null)
    t.manageSnapshots().removeBranch("trc10_branch").commit()
    t.expireSnapshots().expireSnapshotId(190L).cleanExpiredFiles(false).commit()
    t.refresh()
    require(t.snapshot(190L) == null)
  }

  def ranges(spark: SparkSession, name: String): Unit = {
    spark.sql(s"CREATE TABLE $name (order_id BIGINT, _change_type STRING) USING iceberg " +
      "TBLPROPERTIES ('format-version'='2', 'read.split.target-size'='8192')")
    val t = Iru5SparkCommitInterop.table(spark, name)
    fixed(t, 201).newFastAppend().appendFile(file(t, "range-start", Seq.empty)).commit()
    observed(t, 201, None, "append")
    val ids = (0L until 8192L).toVector
    val grouped = file(t, "row-groups", ids, properties = Map(
      "write.parquet.row-group-size-bytes" -> "8192",
      "write.parquet.row-group-check-min-record-count" -> "100",
      "write.parquet.row-group-check-max-record-count" -> "100",
      "write.parquet.compression-codec" -> "uncompressed",
      "parquet.enable.dictionary" -> "false"
    ))
    fixed(t, 202).newFastAppend().appendFile(grouped).commit()
    val appended = observed(t, 202, Some(201L), "append")
    val files = appended.addedDataFiles(t.io()).asScala.toVector
    require(files.map(_.location()) == Vector(grouped.location()))
    val offsets = files.head.splitOffsets().asScala.toVector
    require(offsets.size > 1)
    require(rows(t, grouped, t.schema())(_.get(0, classOf[java.lang.Long]).longValue()) == ids)
    println(s"TRC10_RANGES path=${grouped.location()} offsets=$offsets rows=${ids.size}")
  }
}
