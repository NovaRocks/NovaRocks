// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

import org.apache.hadoop.fs.{FileUtil, Path}
import org.apache.iceberg.spark.Spark3Util
import org.apache.spark.sql.SparkSession

object IcebergAddFilesFixture {
  val restMapping = """[{"field-id":1,"names":["id","old_id"]},{"field-id":2,"names":["note","old_note"]}]"""

  def hadoopPath(uri: String): Path = new Path(uri.replaceFirst("^s3://", "s3a://"))

  def put(spark: SparkSession, uri: String, bytes: Array[Byte]): Unit = {
    val path = hadoopPath(uri)
    val fs = path.getFileSystem(spark.sparkContext.hadoopConfiguration)
    fs.mkdirs(path.getParent)
    val output = fs.create(path, false)
    try output.write(bytes) finally output.close()
  }

  def copy(spark: SparkSession, original: String, destination: String): Unit = {
    val conf = spark.sparkContext.hadoopConfiguration
    val source = hadoopPath(original)
    val target = hadoopPath(destination)
    val targetFs = target.getFileSystem(conf)
    targetFs.mkdirs(target.getParent)
    require(FileUtil.copy(source.getFileSystem(conf), source, targetFs, target, false, conf),
      s"Could not copy fixture to $destination")
  }

  def oneFile(spark: SparkSession, table: String): String = {
    val files = spark.table(table + ".files").select("file_path").collect()
    require(files.length == 1, s"Expected one fixture data file for $table, found " + files.length)
    files.head.getString(0)
  }

  def prepareRest(spark: SparkSession, schema: String, token: String, root: String): Unit = {
    spark.sql(s"CREATE NAMESPACE IF NOT EXISTS ice_rest.$schema")
    val source = s"ice_rest.$schema.rwm17c_source_$token"
    try {
      spark.sql(s"CREATE TABLE $source (id BIGINT, note STRING) USING iceberg " +
        "TBLPROPERTIES ('format-version'='2', 'write.distribution-mode'='none')")
      spark.sql(s"INSERT INTO $source SELECT /*+ COALESCE(1) */ id,note FROM VALUES " +
        "(CAST(11 AS BIGINT),'alpha'),(CAST(22 AS BIGINT),'beta') source(id,note)")
      val original = oneFile(spark, source)
      Seq("flat/top.data", "single/_one.parquet", "include/top.parquet", "include/nested/more.parquet",
        "skip/top.parquet", "skip/nested/more.parquet", "fail/top.parquet", "fail/nested/more.parquet",
        "mixed/z/nested.parquet", "v1/top.parquet", "incompatible/top.parquet", "missing-column/top.parquet"
      ).foreach(path => copy(spark, original, s"$root/$path"))
      spark.sql(s"TRUNCATE TABLE $source")
      spark.sql(s"INSERT INTO $source SELECT CAST(NULL AS BIGINT), 'null-value'")
      copy(spark, oneFile(spark, source), s"$root/nullable/top.parquet")
    } finally spark.sql(s"DROP TABLE IF EXISTS $source PURGE")

    val invalid = "not Parquet".getBytes(java.nio.charset.StandardCharsets.UTF_8)
    Seq("flat/_SUCCESS", "include/_temporary/hidden.bin", "include/.dot", "include/nested/_temporary/hidden",
      "empty/_SUCCESS", "bad/top.parquet", "mixed/a.bad").foreach(path => put(spark, s"$root/$path", invalid))

    spark.conf.set("spark.sql.parquet.fieldId.write.enabled", "false")
    spark.sql("SELECT CAST(33 AS BIGINT) AS id, 'gamma' AS note")
      .coalesce(1).write.parquet(hadoopPath(s"$root/no-id").toString)
    spark.sql(s"CREATE TABLE ice_rest.$schema.rwm17c_main_$token (id BIGINT, note STRING) USING iceberg " +
      s"TBLPROPERTIES ('format-version'='2','schema.name-mapping.default'='$restMapping')")
    println("RWM17C_REST_SOURCE_READY")
  }

  def observeRest(spark: SparkSession, schema: String, token: String): Unit = {
    val table = Spark3Util.loadIcebergTable(spark, s"ice_rest.$schema.rwm17c_main_$token")
    require(table.properties().get("schema.name-mapping.default") == restMapping)
    val empty = Spark3Util.loadIcebergTable(spark, s"ice_rest.$schema.rwm17c_empty_$token")
    val snapshots = empty.snapshots().iterator()
    require(snapshots.hasNext)
    val append = snapshots.next()
    require(!snapshots.hasNext && append.operation() == "append")
    require(append.summary().get("total-data-files") == "0" &&
      append.summary().get("total-records") == "0")
    println("RWM17C_REST_MAPPING_AND_EMPTY_APPEND_VERIFIED")
  }

  def publishReference(spark: SparkSession, root: String, name: String, encoded: String, sha256: String): Unit = {
    val data = java.util.Base64.getDecoder.decode(encoded)
    val digest = java.security.MessageDigest.getInstance("SHA-256").digest(data).map(byte => f"${byte & 0xff}%02x").mkString
    require(digest == sha256, s"Unexpected $name reference SHA-256 $digest")
    put(spark, s"$root/$name.parquet", data)
  }

  def oneParquet(spark: SparkSession, directory: String): String = {
    val path = hadoopPath(directory)
    val fs = path.getFileSystem(spark.sparkContext.hadoopConfiguration)
    val files = fs.listStatus(path).filter(file => file.isFile && file.getPath.getName.endsWith(".parquet"))
    require(files.length == 1, s"Expected one Parquet file in $directory, found " + files.length)
    files.head.getPath.toString.replaceFirst("^s3a://", "s3://")
  }

  def addFixtureFile(spark: SparkSession, table: org.apache.iceberg.Table, source: String, rows: Long): Unit = {
    val path = hadoopPath(source)
    val size = path.getFileSystem(spark.sparkContext.hadoopConfiguration).getFileStatus(path).getLen
    val file = org.apache.iceberg.DataFiles.builder(table.spec()).withPath(source)
      .withRecordCount(rows).withFileSizeInBytes(size).build()
    table.newAppend().appendFile(file).commit()
  }

  def prepareNested(spark: SparkSession, schema: String, token: String, root: String): Unit = {
    import org.apache.iceberg.expressions.Literal
    import org.apache.iceberg.types.Types
    import org.apache.spark.sql.functions.col
    import org.apache.spark.sql.types.MetadataBuilder
    import org.apache.parquet.hadoop.ParquetFileReader
    import org.apache.parquet.hadoop.util.HadoopInputFile

    spark.sql(s"CREATE NAMESPACE IF NOT EXISTS ice_rest.$schema")
    def name(label: String): String = s"ice_rest.$schema.rwm17c_${label}_$token"
    def table(label: String): org.apache.iceberg.Table = Spark3Util.loadIcebergTable(spark, name(label))
    val nested = "id BIGINT, details STRUCT<flag:INT,note:STRING,obsolete:STRING>"
    def create(label: String, fields: String, version: Int): Unit = {
      spark.sql(s"CREATE TABLE ${name(label)} ($fields) USING iceberg " +
        s"TBLPROPERTIES ('format-version'='$version','write.distribution-mode'='none')")
    }

    create("old", nested, 2)
    create("registered", nested, 2)
    create("required_add", nested, 2)
    create("required_read", nested, 2)
    spark.sql(s"INSERT INTO ${name("old")} SELECT /*+ COALESCE(1) */ id,details FROM VALUES " +
      "(CAST(1 AS BIGINT),named_struct('flag',17,'note','alpha','obsolete','a'))," +
      "(CAST(2 AS BIGINT),named_struct('flag',22,'note','beta','obsolete','b')) source(id,details)")
    val original = oneFile(spark, name("old"))
    copy(spark, original, s"$root/registered.parquet")
    copy(spark, original, s"$root/required-add.parquet")
    val requiredRead = s"$root/required-read.parquet"
    copy(spark, original, requiredRead)
    addFixtureFile(spark, table("required_read"), requiredRead, 2)
    Seq("old", "registered").foreach { label =>
      table(label).updateSchema().moveFirst("details.note").deleteColumn("details.obsolete")
        .addColumn("details", "fresh", Types.StringType.get()).commit()
    }
    Seq("required_add", "required_read").foreach { label =>
      table(label).updateSchema().allowIncompatibleChanges()
        .addRequiredColumn("details", "required_child", Types.StringType.get()).commit()
    }

    create("mixed_add", "id BIGINT,note STRING", 2)
    create("mixed_read", "id BIGINT,note STRING", 2)
    spark.conf.set("spark.sql.parquet.fieldId.write.enabled", "true")
    val mixed = spark.sql("SELECT CAST(1 AS BIGINT) AS id, 'mixed' AS note")
    val metadata = new MetadataBuilder().putLong("parquet.field.id", 1L).build()
    mixed.select(col("id").as("id", metadata), col("note")).coalesce(1)
      .write.parquet(hadoopPath(s"$root/mixed").toString)
    val mixedFile = oneParquet(spark, s"$root/mixed")
    val reader = ParquetFileReader.open(HadoopInputFile.fromPath(
      hadoopPath(mixedFile), spark.sparkContext.hadoopConfiguration))
    try {
      val fields = reader.getFooter.getFileMetaData.getSchema
      val id = fields.getType(fields.getFieldIndex("id")).getId
      val note = fields.getType(fields.getFieldIndex("note")).getId
      require(id != null && id.intValue() == 1 && note == null)
    } finally reader.close()
    copy(spark, mixedFile, s"$root/mixed-add.parquet")
    addFixtureFile(spark, table("mixed_read"), mixedFile, 1)

    create("v3_default", "id BIGINT, details STRUCT<flag:INT,absent:STRING>," +
      " items ARRAY<STRUCT<value:INT>>, codes MAP<STRING,INT>", 3)
    val v3 = table("v3_default")
    val sourceSchema = v3.schema()
    def id(path: String): Int = sourceSchema.findField(path).fieldId()
    val mapping = s"""[{"field-id":${id("id")},"names":["id"]},
      {"field-id":${id("details")},"names":["details","old_details"],"fields":[
        {"field-id":${id("details.flag")},"names":["flag","legacy_flag"]},
        {"field-id":${id("details.absent")},"names":[]},
        {"names":["unmapped"]}]},
      {"field-id":${id("items")},"names":["items"],"fields":[
        {"field-id":${id("items.element")},"names":["element","array"],"fields":[
          {"field-id":${id("items.element.value")},"names":["value","legacy_value"]}]}]},
      {"field-id":${id("codes")},"names":["codes"],"fields":[
        {"field-id":${id("codes.key")},"names":["key"]},
        {"field-id":${id("codes.value")},"names":["value"]}]}]"""
    spark.conf.set("spark.sql.parquet.fieldId.write.enabled", "false")
    spark.conf.set("spark.sql.parquet.writeLegacyFormat", "true")
    val beforeDefault = s"$root/before-default"
    spark.sql("SELECT CAST(1 AS BIGINT) id, named_struct('legacy_flag',7,'unmapped','ignored') old_details," +
      " array(named_struct('legacy_value',17),CAST(NULL AS STRUCT<legacy_value:INT>)) items, map('x',91) codes" +
      " UNION ALL SELECT CAST(2 AS BIGINT), CAST(NULL AS STRUCT<legacy_flag:INT,unmapped:STRING>)," +
      " CAST(NULL AS ARRAY<STRUCT<legacy_value:INT>>), CAST(NULL AS MAP<STRING,INT>)")
      .coalesce(1).write.parquet(hadoopPath(beforeDefault).toString)
    addFixtureFile(spark, v3, oneParquet(spark, beforeDefault), 2)
    v3.updateSchema()
      .addColumn("details", "initialized", Types.StringType.get(), Literal.of("seed"))
      .commit()
    // Install the legacy mapping after Java has assigned the new column ID.
    v3.updateProperties().set("schema.name-mapping.default", mapping).commit()
    println("RWM17C_NESTED_SOURCE_READY")
  }
}
