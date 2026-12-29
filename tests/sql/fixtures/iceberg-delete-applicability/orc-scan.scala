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


object OrcScanFixture {
  import DeleteApplicabilityFixture._
  import org.apache.iceberg.types.{Types, Conversions}
  import org.apache.iceberg.expressions.Literal

  // PyArrow 23.0.1, batch_size=2, stripe_size=1. Footer IDs were added with
  // iceberg_files.py annotate, in physical order (1, 2, 17). See README.
  val orders = "T1JDCgYSBAgCUAAKEgoCAAASDAgCEgYIFhAYGC5QAAoXCgMAAAASEAgCIgoKAkNOEgJVUxgIUAAKFQoCAAASDwgCEgkImBEQ4BIY+CNQAE4BFhhCAaBDTlVTXgEImAlgCgYIBhAAGAgKBggGEAEYFAoGCAYQAhgZCgYIBhADGBcKBggBEAEYBAoGCAIQAhgDCgYIARACGAQKBggBEAMYBhIECAAQABIECAIQABIECAIQABIECAIQABoDR01UCgYSBAgCUAAKEgoCAAASDAgCEgYIGhAcGDZQAAoXCgMAAAASEAgCIgoKAkNOEgJDThgIUAAKFQoCAAASDwgCEgkIqBQQ8BUYmCpQAE4BGhxCAaBDTkNOXgEKKArwCgYIBhAAGAgKBggGEAEYFAoGCAYQAhgZCgYIBhADGBcKBggBEAEYBAoGCAIQAhgDCgYIARACGAQKBggBEAMYBhIECAAQABIECAIQABIECAIQABIECAIQABoDR01UCjcKBAgCUAAKDAgCEgYIFhAYGC5QAAoQCAIiCgoCQ04SAlVTGAhQAAoPCAISCQiYERDgEhj4I1AACjcKBAgCUAAKDAgCEgYIGhAcGDZQAAoQCAIiCgoCQ04SAkNOGAhQAAoPCAISCQioFBDwFRiYKlAACAMQ9AIaCggDEEwYESBdKAIaCwi9ARBMGBEgXSgCIiYIDBIDAQIDGghvcmRlcl9pZBoGcmVnaW9uGgV0b3RhbCAAKAAwACIZCAQgACgAMAA6DwoKaWNlYmVyZy5pZBIBMSIZCAcgACgAMAA6DwoKaWNlYmVyZy5pZBIBMiIaCAQgACgAMAA6EAoKaWNlYmVyZy5pZBICMTcwBDoECARQADoMCAQSBggWEBwYZFAAOhAIBCIKCgJDThICVVMYEFAAOg8IBBIJCJgREPAVGJBOUABAkE5IAWIFMi4xLjAI3QEQABiAgAQiAgAMKHIwBoL0AwNPUkMY"
  val empty = "T1JDCAMQACImCAwSAwECAxoIb3JkZXJfaWQaBnJlZ2lvbhoFdG90YWwgACgAMAAiGQgEIAAoADAAOg8KCmljZWJlcmcuaWQSATEiGQgHIAAoADAAOg8KCmljZWJlcmcuaWQSATIiGggEIAAoADAAOhAKCmljZWJlcmcuaWQSAjE3MAA6BAgAUAA6CAgAEgIYAFAAOggIACICGABQADoICAASAhgAUABAkE5IAWIFMi4xLjAIsAEQABiAgAQiAgAMKAAwBoL0AwNPUkMY"
  // UTC TIMESTAMP, seconds from 2015 = -1420070400, nanos = 1000.
  val day = "T1JD/xb//7ekygr/CgoGEAEYAggBCgYQAhgGCAEKBhACGAIIBRICCAASAggAEgIIABoDVVRDCAMQMxoKCAMQABgKICkoASIOCAwSAgECGgJpZBoCdHMiEwgEOg8KCmljZWJlcmcuaWQSATEiEwgJOg8KCmljZWJlcmcuaWQSATIwARAAIgIADIL0AwNPUkMITCgAEQ=="

  def name(label: String): String = s"ice_rest.$namespace.${prefix}_$label"

  def table(label: String, columns: String, version: Int = 2, spec: String = ""): Table = {
    spark.sql(s"CREATE TABLE ${name(label)} ($columns) USING iceberg $spec " +
      s"TBLPROPERTIES ('format-version'='$version', 'write.format.default'='parquet', 'read.split.target-size'='189')")
    Spark3Util.loadIcebergTable(spark, name(label))
  }

  def upload(t: Table, payload: String): DataFiles.Builder = {
    val raw = java.util.Base64.getDecoder.decode(payload)
    val dest = output(t, ".orc")
    val stream = dest.create()
    try stream.write(raw) finally stream.close()
    require(java.util.Arrays.equals(raw, bytes(t.io(), dest.location())))
    export(t.io(), dest.location(), "orc")
    DataFiles.builder(t.spec()).withPath(dest.location()).withFormat(FileFormat.ORC)
      .withFileSizeInBytes(raw.length.toLong)
  }

  def observeFiles(label: String, t: Table): Unit = {
    t.refresh()
    val snapshot = t.currentSnapshot()
    export(t.io(), snapshot.manifestListLocation(), "manifest-list")
    val files = snapshot.dataManifests(t.io()).asScala.toVector.flatMap { manifest =>
      export(t.io(), manifest.path(), "manifest")
      val reader = ManifestFiles.read(manifest, t.io(), t.specs())
      try reader.iterator().asScala.map { f =>
        obj("file" -> describe(f), "offsets" -> f.splitOffsets(), "manifest" -> manifest.path(),
            "partition_day" -> (if (label == "days") f.partition().get(0, classOf[java.lang.Integer]) else null))
      }.toVector finally reader.close()
    }
    emit(obj("record" -> "orc-scan", "case" -> label, "snapshot" -> snapshot.snapshotId(),
      "files" -> files, "schema" -> mapper.readTree(SchemaParser.toJson(t.schema()))))
  }

  def publish(label: String): Unit = {
    val padding = (3 to 16).map(i => s"pad$i INT").mkString(", ")
    val t = table(label, s"order_id BIGINT, region STRING, $padding, amount BIGINT")
    require(t.schema().findField("amount").fieldId() == 17)
    def append(): Unit = {
      val builder = upload(t, if (label == "empty") empty else orders)
      if (label != "empty" && label != "absent") {
        val offsets = if (label == "partial") Seq(189L) else Seq(3L, 189L)
        builder.withSplitOffsets(offsets.map(Long.box).asJava)
      }
      val file = builder.withRecordCount(if (label == "empty") 0L else 4L).build()
      t.newFastAppend().appendFile(file).commit()
    }
    if (label == "mixed" || label == "p_delete") {
      val p = data(t, Seq(Seq[Any](10L, "CN") ++ Seq.fill(14)(null) ++ Seq[Any](1000L)))
      t.newFastAppend().appendFile(p).commit()
      append()
      if (label == "p_delete") {
        t.newRowDelta().addDeletes(positionDelete(t, Seq(p.location() -> 0L))).commit()
      }
    } else {
      append()
      if (label == "twice") {
        t.manageSnapshots().createTag("original", t.currentSnapshot().snapshotId()).commit()
        append()
      }
    }
    observeFiles(label, t)
  }

  def defaults(unit: String, kind: String, value: Long): Unit = {
    val label = s"${unit}_$kind"
    val t = table(label, "id INT", 3)
    val ty: org.apache.iceberg.types.Type = if (unit == "ns") Types.TimestampNanoType.withZone()
      else Types.TimestampType.withZone()
    // Iceberg interprets a LONG literal as microseconds even for a nanos column.
    val literal: Literal[_] = if (unit == "ns") Literal.of("1969-12-31T23:59:59.999999999+00:00")
      else Literal.of(value)
    if (kind == "write") {
      t.updateSchema().addColumn("ts", ty).commit()
      t.updateSchema().updateColumnDefault("ts", literal).commit()
    } else {
      t.updateSchema().addColumn("ts", ty, literal).commit()
      if (kind == "initial") t.updateSchema().updateColumnDefault("ts", Literal.of(0L)).commit()
    }
    t.refresh()
    emit(obj("record" -> "orc-default", "case" -> label,
      "schema" -> mapper.readTree(SchemaParser.toJson(t.schema()))))
  }

  def days(): Unit = {
    val t = table("days", "id BIGINT, ts TIMESTAMP_NTZ", 2, "PARTITIONED BY (days(ts))")
    val p = data(t, Seq(Seq[Any](10L, java.time.LocalDateTime.of(1970,1,2,0,0))), 1)
    t.newFastAppend().appendFile(p).commit()
    val bound = Conversions.toByteBuffer(Types.TimestampType.withoutZone(), Long.box(-999999L))
    def bounds = java.util.Collections.singletonMap(Int.box(2), bound.duplicate())
    val metrics = new Metrics(Long.box(1L), null, null, null, null, bounds, bounds)
    val o = upload(t, day).withPartition(partition(t, -1)).withMetrics(metrics).build()
    t.newFastAppend().appendFile(o).commit()
    t.manageSnapshots().createTag("before_delete", t.currentSnapshot().snapshotId()).commit()
    observeFiles("days", t)
  }

  def run(): Unit = {
    Seq("full","partial","absent","mixed","empty","twice","p_delete").foreach(publish)
    Seq("us","ns").foreach { unit =>
      defaults(unit, "initial", -1L)
      defaults(unit, "write", -1L)
    }
    defaults("us", "whole", -1000000L)
    defaults("us", "positive", 1L)
    days()
  }
}
