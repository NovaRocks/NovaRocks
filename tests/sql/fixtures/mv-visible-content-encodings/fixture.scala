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

// Loaded after iceberg-delete-applicability/generate.scala.
object MvRefreshCostFixture {
  val Column = "refresh_cost_payload"

  // Put reproducible unprojected bytes only in the untouched file. Full
  // refresh sees its actual manifest bytes, while the signed change window
  // still includes just the retracted file and the new rows.
  def padUnchangedRows(rows: Seq[Record]): Seq[Record] = {
    val random = new java.util.Random(731L)
    val bytesPerRow = (2 * 1024 * 1024) / rows.size
    rows.foreach { row =>
      val bytes = new Array[Byte](bytesPerRow)
      random.nextBytes(bytes)
      row.setField(Column, java.nio.ByteBuffer.wrap(bytes))
    }
    rows
  }

  def requireColdVolume(file: DataFile): Unit =
    require(file.fileSizeInBytes() >= 1024 * 1024,
      "Untouched Parquet fixture file does not carry its expected physical scan volume")

  def advanceSource(namespace: String, name: String): Unit = {
    import DeleteApplicabilityFixture.{emit, obj}
    val t = org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
      org.apache.spark.sql.SparkSession.active, "ice_rest_mv." + namespace + "." + name)
    val before = t.currentSnapshot().snapshotId()
    t.rewriteManifests().rewriteIf(_ => true).commit()
    t.refresh()
    val after = t.currentSnapshot()
    require(after.snapshotId() != before && after.operation() == "replace",
      "Full refresh setup requires a new manifest-only source snapshot")
    emit(obj("record" -> "mv_source_endpoint_advanced", "table" -> name,
      "before" -> before, "after" -> after.snapshotId()))
    println("MV_SOURCE_ENDPOINT_ADVANCED")
  }
}

// Parquet page encodings are observed here. Arrow DictionaryArray carriers are
// a separate execution-layer contract and are not claimed by this fixture.
object VisibleContentEncodingsFixture {
  import DeleteApplicabilityFixture._
  val Visible = "label,items,attrs,rec"
  def source(namespace: String): Table = {
    require(namespace.matches("[a-z_][a-z0-9_]{0,62}"))
    val t = Spark3Util.loadIcebergTable(org.apache.spark.sql.SparkSession.active, "ice_rest_mv." + namespace + ".encoded_source")
    t.refresh()
    require(metadata(t).formatVersion() == 3 && t.properties().get("write.row-lineage") == "true", "Source contract changed")
    t
  }
  def scan(t: Table): Vector[FileScanTask] = {
    val planned = t.newScan().planFiles()
    try planned.asScala.toVector finally planned.close()
  }
  def template(t: Table, id: Long, kind: String): Record = {
    val r = GenericRecord.create(t.schema()); r.setField("id", Long.box(id))
    val nested = GenericRecord.create(t.schema().findType("rec").asStructType())
    val attrs = new java.util.LinkedHashMap[String, java.lang.Long]()
    kind match {
      case "null" => ()
      case "empty" =>
        r.setField("label", ""); r.setField("items", new java.util.ArrayList[java.lang.Long]())
        r.setField("attrs", attrs); r.setField("rec", nested)
      case "same" | "reordered" | "changed" =>
        r.setField("label", "shared")
        val items = if (kind == "reordered") java.util.Arrays.asList[java.lang.Long](null, Long.box(1L))
          else java.util.Arrays.asList[java.lang.Long](Long.box(1L), null)
        attrs.put("a", Long.box(1L)); attrs.put("b", null)
        nested.setField("code", Long.box(if (kind == "changed") 8L else 7L)); nested.setField("note", "nested")
        r.setField("items", items); r.setField("attrs", attrs); r.setField("rec", nested)
      case _ => throw new IllegalArgumentException("Unknown visible content template")
    }
    r
  }
  def write(t: Table, rows: Seq[Record], dictionary: Boolean, label: String): DataFile = {
    val out = t.io().newOutputFile(t.location().stripSuffix("/") + "/data/sdk-" + label + "-" + java.util.UUID.randomUUID() + ".parquet")
    val writer = new GenericAppenderFactory(t.schema(), t.spec())
      .set("write.metadata.metrics.default", "full")
      .set("parquet.enable.dictionary", dictionary.toString)
      .set("write.parquet.dict-size-bytes", "1048576")
      .newDataWriter(EncryptedFiles.plainAsEncryptedOutput(out), FileFormat.PARQUET, partition(t, 1))
    try rows.foreach(writer.write) finally writer.close()
    writer.toDataFile()
  }
  def labelEncoding(t: Table, path: String, dictionary: Boolean): JsonNode = {
    val local = java.nio.file.Files.createTempFile("uea7b3-encoding-", ".parquet")
    try {
      java.nio.file.Files.write(local, bytes(t.io(), path))
      val input = org.apache.iceberg.shaded.org.apache.parquet.hadoop.util.HadoopInputFile.fromPath(
        new org.apache.hadoop.fs.Path(local.toUri()), new org.apache.hadoop.conf.Configuration())
      val reader = org.apache.iceberg.shaded.org.apache.parquet.hadoop.ParquetFileReader.open(input)
      try {
        val column = reader.getFooter().getFileMetaData().getSchema().getColumns().asScala
          .filter(_.getPath().toVector == Vector("label"))
        require(column.size == 1, "Parquet label column is absent or ambiguous")
        val footer = reader.getRowGroups().asScala.toVector.map { group =>
          val labels = group.getColumns().asScala.filter(_.getPath().toDotString() == "label").toVector
          require(labels.size == 1, "Parquet footer label column is absent or ambiguous")
          labels.head.getEncodings().asScala.toVector.map(_.toString).sorted
        }
        val pages = scala.collection.mutable.ArrayBuffer.empty[String]
        var dictionaries = 0
        var group = reader.readNextRowGroup()
        while (group != null) {
          val pageReader = group.getPageReader(column.head)
          if (pageReader.readDictionaryPage() != null) dictionaries += 1
          var page = pageReader.readPage()
          while (page != null) {
            val encoding = page match {
              case p: org.apache.iceberg.shaded.org.apache.parquet.column.page.DataPageV1 => p.getValueEncoding().toString
              case p: org.apache.iceberg.shaded.org.apache.parquet.column.page.DataPageV2 => p.getDataEncoding().toString
              case _ => throw new IllegalStateException("Unknown Parquet data page version")
            }
            pages += encoding; page = pageReader.readPage()
          }
          group = reader.readNextRowGroup()
        }
        require(pages.nonEmpty, "Parquet label has no actual data pages")
        if (dictionary) require(dictionaries > 0 && pages.forall(_.contains("DICTIONARY")) && footer.exists(_.exists(_.contains("DICTIONARY"))), "Requested dictionary file did not contain actual dictionary-encoded label pages")
        else require(dictionaries == 0 && pages.forall(_ == "PLAIN") && footer.forall(encodings => encodings.forall(encoding => !encoding.contains("DICTIONARY"))), "Requested plain file did not contain actual plain label pages")
        obj("path" -> path, "column" -> "label", "footer_encodings" -> footer, "dictionary_pages" -> dictionaries,
          "data_page_encodings" -> pages.toVector, "observed_encoding" -> (if (dictionary) "ParquetDictionary" else "ParquetPlain"),
          "arrow_dictionary_array" -> "NotObserved")
      } finally reader.close()
    } finally java.nio.file.Files.deleteIfExists(local)
  }
  def initialize(namespace: String): Unit = {
    val session = org.apache.spark.sql.SparkSession.active
    session.sql("CREATE TABLE ice_rest_mv." + namespace + ".encoded_source (id BIGINT NOT NULL, label STRING, items ARRAY<BIGINT>, attrs MAP<STRING,BIGINT>, rec STRUCT<code:BIGINT,note:STRING>, " + MvRefreshCostFixture.Column + " BINARY) USING iceberg TBLPROPERTIES ('format-version'='3','write.row-lineage'='true')")
    val t = source(namespace)
    def rows(base: Long) = (0 until 256).map(i => template(t, base + i, "same")) ++
      Seq(template(t,base+256,"reordered"),template(t,base+257,"null"),template(t,base+258,"empty"))
    val dictionary = write(t,rows(1L),true,"dictionary")
    val plain = write(t,MvRefreshCostFixture.padUnchangedRows(rows(1001L)),false,"plain")
    MvRefreshCostFixture.requireColdVolume(plain)
    val encodings = Vector(labelEncoding(t,dictionary.location(),true),labelEncoding(t,plain.location(),false))
    t.newAppend().appendFile(dictionary).appendFile(plain).commit(); t.refresh()
    require(scan(t).size == 2 && scan(t).forall(_.deletes().isEmpty), "Initial source files differ from the frozen fixture")
    emit(obj("record" -> "visible_encoding_source", "stage" -> "initial", "snapshot" -> t.currentSnapshot().snapshotId(),
      "schema" -> t.schema().toString, "files" -> Vector(describe(dictionary),describe(plain)), "encodings" -> encodings))
    observeSource(namespace,"initial")
    println("VISIBLE_CONTENT_ENCODINGS_READY")
  }
  def mutate(namespace: String): Unit = {
    val t = source(namespace); val before = t.currentSnapshot().snapshotId()
    val initial = scan(t)
    val dictionary = initial.filter(_.file().location().contains("/sdk-dictionary-")).map(_.file())
    require(dictionary.size == 1 && dictionary.head.recordCount() == 259, "Dictionary source file is not exact")
    val unchanged = initial.filterNot(_.file().location() == dictionary.head.location())
    require(unchanged.size == 1 && unchanged.head.deletes().isEmpty, "Untouched plain source file is not exact")
    MvRefreshCostFixture.requireColdVolume(unchanged.head.file())
    val fresh = write(t,Seq(template(t,2001L,"changed"),template(t,2002L,"changed"),template(t,2003L,"reordered")),false,"plain-delta")
    val encoding = labelEncoding(t,fresh.location(),false)
    val vectors = dv(t,Seq((dictionary.head.location(),0L)))
    require(vectors.size == 1 && vectors.head.format() == FileFormat.PUFFIN && vectors.head.recordCount() == 1, "Retraction did not write one real source DV")
    t.newRowDelta().addRows(fresh).addDeletes(vectors.head).commit(); t.refresh()
    require(t.currentSnapshot().snapshotId() != before, "Source delta did not publish a new endpoint")
    val current = scan(t)
    require(current.exists(task => task.file().location() == dictionary.head.location() && task.deletes().asScala.exists(_.location() == vectors.head.location())), "Source DV is not actually attached")
    require(current.exists(task => task.file().location() == unchanged.head.file().location() && task.deletes().isEmpty), "Untouched plain source file changed across the window")
    emit(obj("record" -> "visible_encoding_source", "stage" -> "delta", "from_snapshot" -> before,
      "snapshot" -> t.currentSnapshot().snapshotId(), "added" -> describe(fresh), "deletes" -> vectors.map(describe), "encodings" -> Vector(encoding),
      "negative_occurrences" -> 1, "positive_occurrences" -> 3))
    observeSource(namespace,"delta")
    println("VISIBLE_CONTENT_ENCODINGS_CHANGED")
  }
  def expected(stage: String): Map[String,Int] = {
    val session = org.apache.spark.sql.SparkSession.active
    val common = "'attrs',map('a',CAST(1 AS BIGINT),'b',CAST(NULL AS BIGINT)),"
    val expressions = Vector(
      "named_struct('label','shared','items',array(CAST(1 AS BIGINT),CAST(NULL AS BIGINT))," + common + "'rec',named_struct('code',CAST(7 AS BIGINT),'note','nested'))",
      "named_struct('label','shared','items',array(CAST(NULL AS BIGINT),CAST(1 AS BIGINT))," + common + "'rec',named_struct('code',CAST(7 AS BIGINT),'note','nested'))",
      "named_struct('label',CAST(NULL AS STRING),'items',CAST(NULL AS ARRAY<BIGINT>),'attrs',CAST(NULL AS MAP<STRING,BIGINT>),'rec',CAST(NULL AS STRUCT<code:BIGINT,note:STRING>))",
      "named_struct('label','','items',CAST(array() AS ARRAY<BIGINT>),'attrs',CAST(map() AS MAP<STRING,BIGINT>),'rec',named_struct('code',CAST(NULL AS BIGINT),'note',CAST(NULL AS STRING)))",
      "named_struct('label','shared','items',array(CAST(1 AS BIGINT),CAST(NULL AS BIGINT))," + common + "'rec',named_struct('code',CAST(8 AS BIGINT),'note','nested'))")
    val counts = if (stage == "initial") Vector(512,2,2,2,0) else Vector(511,3,2,2,2)
    expressions.zip(counts).filter(_._2 > 0).map { case (expression,count) =>
      val text = session.sql("SELECT to_json(" + expression + ",map('ignoreNullFields','false')) AS content").head().getString(0)
      text -> count
    }.toMap
  }
  def bag(namespace: String, table: String): Map[String,Int] = {
    val rows = org.apache.spark.sql.SparkSession.active.sql("SELECT to_json(named_struct('label',label,'items',items,'attrs',attrs,'rec',rec),map('ignoreNullFields','false')) AS content FROM ice_rest_mv." + namespace + "." + table).collect().toVector.map(_.getString(0))
    rows.groupBy(identity).map { case (content,occurrences) => content -> occurrences.size }
  }
  def observeSource(namespace: String, stage: String): Unit = {
    val actual = bag(namespace,"encoded_source"); val wanted = expected(stage)
    require(actual == wanted, "Independent source full-content bag differs from the expected endpoint")
    emit(obj("record" -> "visible_content_source_bag", "stage" -> stage, "bag" -> actual.toVector.sortBy(_._1).map { case (content,count) => obj("content" -> content,"count" -> count) }))
  }
  def observe(namespace: String, stage: String, storage: String): Unit = {
    val session = org.apache.spark.sql.SparkSession.active
    val t = source(namespace)
    val target = Spark3Util.loadIcebergTable(session,"ice_rest_mv." + namespace + "." + storage); target.refresh()
    val wantedStage = if (stage == "initial") "initial" else "delta"
    val wanted = expected(wantedStage); val actual = bag(namespace,storage); val sourceBag = bag(namespace,"encoded_source")
    require(actual == wanted && sourceBag == wanted, "Independent source/MV full-content bags differ")
    val names = target.schema().columns().asScala.map(_.name()).toVector
    require(names == Vector("label","items","attrs","rec"), "Target persisted hidden or unexpected visible columns")
    require(session.table("ice_rest_mv." + namespace + "." + storage).schema.fields.map(_.dataType).toVector ==
      session.table("ice_rest_mv." + namespace + ".encoded_source").select("label","items","attrs","rec").schema.fields.map(_.dataType).toVector, "Target visible recursive types changed")
    val tasks = scan(target)
    if (stage == "incremental") require(tasks.exists(_.deletes().asScala.exists(_.format() == FileFormat.PUFFIN)), "Incremental visible retraction did not write a target DV")
    if (stage == "full") require(tasks.forall(_.deletes().isEmpty), "Full rebuild retained target deletes")
    emit(obj("record" -> "visible_content_mv_bag", "stage" -> stage, "source_snapshot" -> t.currentSnapshot().snapshotId(),
      "target_snapshot" -> target.currentSnapshot().snapshotId(), "visible_columns" -> names, "schema" -> target.schema().toString,
      "bag" -> actual.toVector.sortBy(_._1).map { case (content,count) => obj("content" -> content,"count" -> count) },
      "files" -> tasks.map(task => obj("data" -> describe(task.file()),"deletes" -> task.deletes().asScala.toVector.map(describe))),
      "parquet_encodings" -> tasks.map(task => {
        val path = task.file().location()
        // The target writer owns its encoding choice. Source dictionary/plain
        // assertions above are the controlled input proof.
        obj("path" -> path,"encoding_claim" -> "NotRequiredForTarget")
      })))
    println("VISIBLE_CONTENT_ENCODINGS_OBSERVED")
  }
}
