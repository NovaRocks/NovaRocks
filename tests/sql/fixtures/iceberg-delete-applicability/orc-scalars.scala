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


object OrcScalarFixture {
  import DeleteApplicabilityFixture._
  import org.apache.iceberg.types.{Types, Conversions}

  // Trino 484, uncompressed. SQL and expected read values in trino_484.sql.
  val eventsBytes = "T1JDChAKAgAAEgoIBBIGCBYQHBhkChQKBwAAAAAAAAASCQgDSgUYnx8gAAoUCgcAAAAAAAAAEgkIA0oFGJ8fIAAKIAoFAAAAAAASFwgCEhMIwI23ARD+/7rdgwUYvo3y3oMFChAKBgAAAAAAABIGCAJCAgggChAKBgAAAAAAABIGCAFCAgggChMKBQAAAAAAEgoIAzoGCAEQjLUC/+AACv/gAAr/wP/A/4D/4E4AEMADFgJOARAAXgJWEAABmox4AQAALcbAKDuuv/52AqlJG/+pSRv/qUkcAXYCqUkcAalJG/+pSRwDABEiM0RVZneImaq7zN3u/wARIjNEVWZ3iJmqu8zd7v8KBggGEAEYEgoGCAYQAhgWCgYIBhADGBYKBggGEAQYIgoGCAYQBRgSCgYIBhAGGBIKBggGEAcYFQoGCAAQAhgCCgYIBRACGAIKBggAEAMYAgoGCAUQAxgCCgYIABAEGAIKBggAEAUYAgoGCAAQBhgCCgYIABAHGAIKBggCEAYYAwoGCAEQARgECgYIAhAFGAQKBggBEAcYCAoGCAEQBBgMCgYIARACGA4KBggBEAMYDgoGCAEQBRgQCgYIARAGGBASBAgAEAASBAgCEAASBAgCEAASBAgCEAASBAgCEAASBAgCEAASBAgCEAASBAgCEAAaA1VUQwpbCgIIBAoKCAQSBggWEBwYZAoJCANKBRifHyAACgkIA0oFGJ8fIAAKFwgCEhMIwI23ARD+/7rdgwUYvo3y3oMFCgYIAkICCCAKBggBQgIIIAoKCAM6BggBEIy1AhoMCAMQmQEYayD1ASgEIi0IDBIHAQIDBAUGBxoCaWQaAnRzGgdpbnN0YW50GgJ0bRoFYnl0ZXMaAXUaAWQiLggEOg8KCmljZWJlcmcuaWQSATE6GQoQaWNlYmVyZy5yZXF1aXJlZBIFZmFsc2UiUAgJOg8KCmljZWJlcmcuaWQSATI6GQoQaWNlYmVyZy5yZXF1aXJlZBIFZmFsc2U6IAoWaWNlYmVyZy50aW1lc3RhbXAtdW5pdBIGTUlDUk9TIlAIEjoPCgppY2ViZXJnLmlkEgEzOhkKEGljZWJlcmcucmVxdWlyZWQSBWZhbHNlOiAKFmljZWJlcmcudGltZXN0YW1wLXVuaXQSBk1JQ1JPUyJJCAQ6DwoKaWNlYmVyZy5pZBIBNDoZChBpY2ViZXJnLnJlcXVpcmVkEgVmYWxzZToZChFpY2ViZXJnLmxvbmctdHlwZRIEVElNRSIuCAg6DwoKaWNlYmVyZy5pZBIBNToZChBpY2ViZXJnLnJlcXVpcmVkEgVmYWxzZSJLCAg6DwoKaWNlYmVyZy5pZBIBNjoZChBpY2ViZXJnLnJlcXVpcmVkEgVmYWxzZTobChNpY2ViZXJnLmJpbmFyeS10eXBlEgRVVUlEIi4IDzoPCgppY2ViZXJnLmlkEgE3OhkKEGljZWJlcmcucmVxdWlyZWQSBWZhbHNlKi0KDnRyaW5vX3F1ZXJ5X2lkEhsyMDI2MTIyOV8xMzU0NDZfMDAwMDNfeWY2N2sqFAoNdHJpbm9fdmVyc2lvbhIDNDg0KhsKFHRyaW5vLndyaXRlci52ZXJzaW9uEgM0ODQwBDoCCAQ6CggEEgYIFhAcGGQ6CQgDSgUYnx8gADoJCANKBRifHyAAOhcIAhITCMCNtwEQ/v+63YMFGL6N8t6DBToGCAJCAgggOgYIAUICCCA6CggDOgYIARCMtQJAkE5IBFgCCM8FEAAYgIAQIgIADChdMAaC9AMDT1JDGA=="
  val nanoBytes = "T1JDChAKAgAAEgoIBBIGCAIQCBgUChkKBwAAAAAAAAASDggDSgoY7y4ggJ6ugZdcChkKBwAAAAAAAAASDggDSgoY7y4ggIaMj5dc/+D/4MADAgJ2AqlJHAUTf4c+E3+jYHYCqUkcBROAE94TgBPgeAIAAAAACAHc1k/4AAAAAAh4AgAAAAAIAdzWT/gAAAAACAoGCAYQARgSCgYIBhACGBsKBggGEAMYGwoGCAAQAhgCCgYIABADGAIKBggBEAEYBAoGCAEQAhgOCgYIARADGA4KBggFEAIYEQoGCAUQAxgREgQIABAAEgQIAhAAEgQIAhAAEgQIAhAAGgNVVEMKMAoCCAQKCggEEgYIAhAIGBQKDggDSgoY7y4ggJ6ugZdcCg4IA0oKGO8uIICGjI+XXBoKCAMQSBhGIG0oBCIbCAwSAwECAxoCaWQaAm5zGgppbnN0YW50X25zIi4IBDoPCgppY2ViZXJnLmlkEgExOhkKEGljZWJlcmcucmVxdWlyZWQSBWZhbHNlIk8ICToPCgppY2ViZXJnLmlkEgEyOhkKEGljZWJlcmcucmVxdWlyZWQSBWZhbHNlOh8KFmljZWJlcmcudGltZXN0YW1wLXVuaXQSBU5BTk9TIk8IEjoPCgppY2ViZXJnLmlkEgEzOhkKEGljZWJlcmcucmVxdWlyZWQSBWZhbHNlOh8KFmljZWJlcmcudGltZXN0YW1wLXVuaXQSBU5BTk9TKi0KDnRyaW5vX3F1ZXJ5X2lkEhsyMDI2MTIyOV8xMzU1MDFfMDAwMDdfeWY2N2sqFAoNdHJpbm9fdmVyc2lvbhIDNDg0KhsKFHRyaW5vLndyaXRlci52ZXJzaW9uEgM0ODQwBDoCCAQ6CggEEgYIAhAIGBQ6DggDSgoY7y4ggJ6ugZdcOg4IA0oKGO8uIICGjI+XXECQTkgEWAIIlgMQABiAgBAiAgAMKDIwBoL0AwNPUkMY"
  val bucket4Bytes = "T1JDChAKAgAAEgoIARIGCBgQGBgYChAKBAAAAAASCAgBSgQYACAATgAYRgCgdgCpSRv/CgYIBhABGBIKBggGEAIYEgoGCAEQARgDCgYIBRACGAMKBggBEAIYBhIECAAQABIECAIQABIECAIQABoDVVRDChoKAggBCgoIARIGCBgQGBgYCggIAUoEGAAgABoKCAMQJBgMID8oASIOCAwSAgECGgJpZBoCdHMiLggEOg8KCmljZWJlcmcuaWQSATE6GQoQaWNlYmVyZy5yZXF1aXJlZBIFZmFsc2UiUAgJOg8KCmljZWJlcmcuaWQSATI6GQoQaWNlYmVyZy5yZXF1aXJlZBIFZmFsc2U6IAoWaWNlYmVyZy50aW1lc3RhbXAtdW5pdBIGTUlDUk9TKi0KDnRyaW5vX3F1ZXJ5X2lkEhsyMDI2MTIyOV8xMzU1MTVfMDAwMTRfeWY2N2sqFAoNdHJpbm9fdmVyc2lvbhIDNDg0KhsKFHRyaW5vLndyaXRlci52ZXJzaW9uEgM0ODQwAToCCAE6CggBEgYIGBAYGBg6CAgBSgQYACAAQJBOSARYAgijAhAAGICAECICAAwoHDAGgvQDA09SQxg="
  val bucket14Bytes = "T1JDChAKAgAAEgoIARIGCBYQFhgWChIKBAAAAAASCggBSgYYzw8gzw9OABZGAKB2AKlJG/8KBggGEAEYEgoGCAYQAhgUCgYIARABGAMKBggFEAIYAwoGCAEQAhgGEgQIABAAEgQIAhAAEgQIAhAAGgNVVEMKHAoCCAEKCggBEgYIFhAWGBYKCggBSgYYzw8gzw8aCggDECYYDCA/KAEiDggMEgIBAhoCaWQaAnRzIi4IBDoPCgppY2ViZXJnLmlkEgExOhkKEGljZWJlcmcucmVxdWlyZWQSBWZhbHNlIlAICToPCgppY2ViZXJnLmlkEgEyOhkKEGljZWJlcmcucmVxdWlyZWQSBWZhbHNlOiAKFmljZWJlcmcudGltZXN0YW1wLXVuaXQSBk1JQ1JPUyotCg50cmlub19xdWVyeV9pZBIbMjAyNjEyMjlfMTM1NTE1XzAwMDE0X3lmNjdrKhQKDXRyaW5vX3ZlcnNpb24SAzQ4NCobChR0cmluby53cml0ZXIudmVyc2lvbhIDNDg0MAE6AggBOgoIARIGCBYQFhgWOgoIAUoGGM8PIM8PQJBOSARYAgilAhAAGICAECICAAwoHjAGgvQDA09SQxg="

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
            "bucket" -> (if (label == "buckets") f.partition().get(0, classOf[java.lang.Integer]) else null))
      }.toVector finally reader.close()
    }
    emit(obj("record" -> "orc-scalars", "case" -> label, "snapshot" -> snapshot.snapshotId(),
      "files" -> files, "schema" -> mapper.readTree(SchemaParser.toJson(t.schema()))))
  }

  def timestamps(): Unit = {
    val events = table("events", "id BIGINT, ts TIMESTAMP_NTZ, instant TIMESTAMP")
    events.updateSchema().addColumn("tm", Types.TimeType.get())
      .addColumn("bytes", Types.BinaryType.get()).addColumn("u", Types.UUIDType.get())
      .addColumn("d", Types.DateType.get()).commit()
    events.newFastAppend().appendFile(upload(events, eventsBytes).withRecordCount(4L).build()).commit()
    observeFiles("events", events)

    val nano = table("nano", "id BIGINT", 3)
    nano.updateSchema().addColumn("ns", Types.TimestampNanoType.withoutZone())
      .addColumn("instant_ns", Types.TimestampNanoType.withZone()).commit()
    nano.newFastAppend().appendFile(upload(nano, nanoBytes).withRecordCount(4L).build()).commit()
    observeFiles("nano", nano)

    val t = table("buckets", "id BIGINT, ts TIMESTAMP_NTZ", 2, "PARTITIONED BY (bucket(16, ts))")
    Seq((14, -999999L, bucket14Bytes), (4, 1L, bucket4Bytes)).foreach { case (bucket, micros, raw) =>
      val bound = Conversions.toByteBuffer(Types.TimestampType.withoutZone(), Long.box(micros))
      def bounds = java.util.Collections.singletonMap(Int.box(2), bound.duplicate())
      val metrics = new Metrics(Long.box(1L), null, null, null, null, bounds, bounds)
      val file = upload(t, raw).withPartition(partition(t, bucket)).withMetrics(metrics).build()
      t.newFastAppend().appendFile(file).commit()
    }
    observeFiles("buckets", t)
  }

  def mixed(): Unit = {
    val t = table("mixed", "id BIGINT, d DATE, b BINARY, price DECIMAL(9,2)")
    t.updateSchema().addColumn("fixed_bytes", Types.FixedType.ofLength(16))
      .addColumn("u", Types.UUIDType.get()).addColumn("tm", Types.TimeType.get()).commit()
    val uuid = java.util.UUID.fromString("00112233-4455-6677-8899-aabbccddeeff")
    def row(id: Long): Row = {
      val bytes = java.nio.ByteBuffer.allocate(16).putLong(uuid.getMostSignificantBits)
        .putLong(uuid.getLeastSignificantBits).array()
      Seq[Any](id, java.time.LocalDate.of(2000, 2, 29), java.nio.ByteBuffer.wrap(bytes),
        new java.math.BigDecimal("-12.34"), bytes, uuid, java.time.LocalTime.ofNanoOfDay(1500000000L))
    }
    val writer = new GenericAppenderFactory(t.schema(), t.spec())
      .set("write.metadata.metrics.default", "full")
      .newDataWriter(EncryptedFiles.plainAsEncryptedOutput(output(t, ".orc")),
        FileFormat.ORC, partition(t, 1))
    try writer.write(record(t.schema(), row(21L))) finally writer.close()
    val orc = writer.toDataFile()
    val parquet = data(t, Seq(row(22L)))
    export(t.io(), orc.location(), "orc")
    export(t.io(), parquet.location(), "parquet")
    t.newFastAppend().appendFile(orc).appendFile(parquet).commit()
    observeFiles("mixed", t)
  }

  def run(): Unit = {
    timestamps()
    mixed()
  }
}
