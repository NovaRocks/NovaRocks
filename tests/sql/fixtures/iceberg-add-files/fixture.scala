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

import org.apache.hadoop.fs.Path
import org.apache.iceberg.spark.Spark3Util
import org.apache.spark.sql.SparkSession

object IcebergAddFilesFixture {
  def hadoopPath(uri: String): Path = new Path(uri.replaceFirst("^s3://", "s3a://"))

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

  def prepareLegacyLayouts(spark: SparkSession, schema: String, token: String, root: String): Unit = {
    import org.apache.iceberg.expressions.Literal
    import org.apache.iceberg.types.Types
    import org.apache.spark.sql.functions.col
    import org.apache.spark.sql.types.MetadataBuilder
    import org.apache.parquet.hadoop.ParquetFileReader
    import org.apache.parquet.hadoop.util.HadoopInputFile

    spark.sql(s"CREATE NAMESPACE IF NOT EXISTS ice_rest.$schema")
    def name(label: String): String = s"ice_rest.$schema.rwm17c_${label}_$token"
    def table(label: String): org.apache.iceberg.Table = Spark3Util.loadIcebergTable(spark, name(label))
    def create(label: String, fields: String, version: Int): Unit = {
      spark.sql(s"CREATE TABLE ${name(label)} ($fields) USING iceberg " +
        s"TBLPROPERTIES ('format-version'='$version','write.distribution-mode'='none')")
    }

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
    println("RWM17C_LEGACY_LAYOUT_SOURCE_READY")
  }
}
