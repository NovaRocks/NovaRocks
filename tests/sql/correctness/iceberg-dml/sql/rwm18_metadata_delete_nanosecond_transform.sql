-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements.  See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership.  The ASF licenses this file
-- to you under the Apache License, Version 2.0 (the
-- "License"); you may not use this file except in compliance
-- with the License.  You may obtain a copy of the License at
--
--   http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing,
-- software distributed under the License is distributed on an
-- "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
-- KIND, either express or implied.  See the License for the
-- specific language governing permissions and limitations
-- under the License.

-- @order_sensitive=true
-- Aligned transforms select whole files, and partial partitions keep row-level DELETE.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.c3_nano_${uuid0};

-- query 2
-- @skip_result_check=true
-- @result_contains=RWM18_YEAR9_FIXTURE_OK
shell: set -eu
receipt="${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/rwm18/c3-year9-${uuid0}"
mkdir -p "$receipt"
program="$(mktemp "$receipt/seed-XXXXXX.scala")"
trap 'rm -f "$program"' EXIT
cat "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iru5-commit-interop/SparkCommitInterop.scala" > "$program"
cat >> "$program" <<'SPARK_SCALA'
Iru5SparkCommitInterop.checked("RWM18_YEAR9_FIXTURE_OK") {
  import java.time.{OffsetDateTime, ZoneOffset}
  import org.apache.iceberg.{PartitionKey, PartitionSpec, Schema}
  import org.apache.iceberg.catalog.TableIdentifier
  import org.apache.iceberg.data.{IcebergGenerics, InternalRecordWrapper}
  import org.apache.iceberg.types.Types

  val namespace = "c3_nano_${uuid0}"
  val name = "rwm18_zoned_year9"
  require(namespace.length <= 63 && namespace.matches("[a-z][a-z0-9_]*"),
    "The SQL runner must bind the seed to its owned REST namespace")
  require(IcebergBuild.version() == "1.11.0", "This seed requires pinned Iceberg 1.11.0")
  val identifier = TableIdentifier.of(namespace, name)
  val catalog = Spark3Util.loadIcebergCatalog(spark, "ice_rest")
  require(!catalog.tableExists(identifier), "The seed table already exists in this fixture scope")
  val nanos = Types.TimestampNanoType.withZone()
  val schema = new Schema(
    Types.NestedField.optional(1, "id", Types.LongType.get()),
    Types.NestedField.optional(2, "ts", nanos))
  val spec = PartitionSpec.builderFor(schema).year("ts").build()
  val properties = Map("format-version" -> "3", "write.metadata.metrics.default" -> "full")
  val t = catalog.createTable(identifier, schema, spec, null, properties.asJava)
  val location = t.location()
  require(t.schema().findType("ts") == nanos &&
    t.spec().fields().size() == 1 && t.spec().fields().get(0).transform().toString == "year",
    "The REST-created table must expose the original zoned nanosecond year partition")

  val requested = Vector(
    1L -> "2024-01-01T08:00:00.000000000+08:00",
    2L -> "2024-12-31T23:59:59.999999999Z",
    3L -> "2025-01-01T00:00:00.000000000Z",
    4L -> "2025-01-01T00:00:00.000000001Z",
    5L -> "2026-01-01T00:00:00.000000000Z").map { case (id, ts) =>
    id -> OffsetDateTime.parse(ts)
  }
  val factory = new GenericAppenderFactory(t.schema(), t.spec())
    .set("write.metadata.metrics.default", "full")
  val key = new PartitionKey(t.spec(), t.schema())
  val wrapper = new InternalRecordWrapper(t.schema().asStruct())
  val append = t.newAppend()
  for ((year, rows) <- requested.groupBy(_._2.withOffsetSameInstant(ZoneOffset.UTC).getYear).toSeq.sortBy(_._1)) {
    val records = rows.map { case (id, ts) =>
      val record = GenericRecord.create(t.schema())
      record.setField("id", Long.box(id))
      record.setField("ts", ts)
      key.partition(wrapper.wrap(record))
      require(key.get(0, classOf[java.lang.Integer]).intValue() == year - 1970,
        "Iceberg's actual partition transform must agree with the UTC year")
      record
    }
    val partition = key.copy()
    val output = t.io().newOutputFile(s"$location/data/rwm18-year-$year.parquet")
    val writer = factory.newDataWriter(EncryptedFiles.plainAsEncryptedOutput(output), FileFormat.PARQUET, partition)
    try records.foreach(record => writer.write(record))
    finally writer.close()
    append.appendFile(writer.toDataFile())
  }
  append.commit()
  t.refresh()
  val snapshot = t.currentSnapshot()
  require(snapshot != null && snapshot.operation() == "append")
  Iru5SparkCommitInterop.assertManifestLengths(t, snapshot)
  val files = snapshot.addedDataFiles(t.io()).asScala.map { file =>
    (file.partition().get(0, classOf[java.lang.Integer]).intValue(), file.recordCount())
  }.toVector.sorted
  require(files == Vector((54, 2L), (55, 2L), (56, 1L)), s"Unexpected year files: $files")

  // The generic Java reader preserves nanoseconds. Spark SQL 3.5 has no
  // matching timestamp carrier for this Iceberg schema.
  val reader = IcebergGenerics.read(t).useSnapshot(snapshot.snapshotId()).build()
  val actual = try reader.asScala.map { record =>
    record.getField("id").asInstanceOf[java.lang.Long].longValue() ->
      record.getField("ts").asInstanceOf[OffsetDateTime].toInstant
  }.toVector.sortBy(_._1) finally reader.close()
  require(actual == requested.map { case (id, ts) => id -> ts.toInstant },
    s"The actual Parquet values lost a nanosecond or used the wrong timezone: $actual")
  println("RWM18_YEAR9_SNAPSHOT " + snapshot.snapshotId() + " partitions=" + files)
}
SPARK_SCALA
if ! "${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-shell.sh" "$program" >"$receipt/seed.log" 2>&1; then
  cat "$receipt/seed.log"
  exit 1
fi
grep -Fx 'RWM18_YEAR9_FIXTURE_OK' "$receipt/seed.log"

-- query 3
-- @skip_result_check=true
-- @result_contains=TableDelete
-- @result_contains=rows:bigint
-- @result_contains=constraint on [
EXPLAIN DELETE FROM ice_rest.c3_nano_${uuid0}.rwm18_zoned_year9 WHERE ts >= TIMESTAMP '2024-01-01 08:00:00.000000000 Asia/Shanghai' AND ts < TIMESTAMP '2025-01-01 00:00:00.000000000 UTC';

-- query 4
-- @skip_result_check=true
-- @expect_update_count=2
-- @statement_stats=nodes=0
DELETE FROM ice_rest.c3_nano_${uuid0}.rwm18_zoned_year9 WHERE ts >= TIMESTAMP '2024-01-01 08:00:00.000000000 Asia/Shanghai' AND ts < TIMESTAMP '2025-01-01 00:00:00.000000000 UTC';

-- query 5
SELECT s.operation,
       CAST(element_at(s.summary, 'deleted-records') AS BIGINT) AS physical_rows,
       CAST(element_at(s.summary, 'deleted-data-files') AS BIGINT) > 0 AS removed_data_files,
       element_at(s.summary, 'added-delete-files') IS NULL AS no_new_delete_files
FROM ice_rest.c3_nano_${uuid0}."rwm18_zoned_year9$snapshots" AS s
JOIN ice_rest.c3_nano_${uuid0}."rwm18_zoned_year9$refs" AS r ON s.snapshot_id = r.snapshot_id
WHERE r.name = 'main';

-- query 6
-- @skip_result_check=true
-- @result_contains=RowLevelDelete
-- @result_contains=DeletionVector
-- @result_not_contains=TableDelete
EXPLAIN DELETE FROM ice_rest.c3_nano_${uuid0}.rwm18_zoned_year9 WHERE ts >= TIMESTAMP '2025-01-01 00:00:00.000000001 UTC' AND ts < TIMESTAMP '2026-01-01 00:00:00.000000000 UTC';

-- query 7
-- @skip_result_check=true
-- @expect_update_count=1
-- @statement_stats=nodes>=1
DELETE FROM ice_rest.c3_nano_${uuid0}.rwm18_zoned_year9 WHERE ts >= TIMESTAMP '2025-01-01 00:00:00.000000001 UTC' AND ts < TIMESTAMP '2026-01-01 00:00:00.000000000 UTC';

-- query 8
SELECT CAST(element_at(s.summary, 'added-position-deletes') AS BIGINT) > 0 AS added_positions
FROM ice_rest.c3_nano_${uuid0}."rwm18_zoned_year9$snapshots" AS s
JOIN ice_rest.c3_nano_${uuid0}."rwm18_zoned_year9$refs" AS r ON s.snapshot_id = r.snapshot_id
WHERE r.name = 'main';

-- query 9
SELECT count(*) > 0 AS has_delete_file FROM ice_rest.c3_nano_${uuid0}."rwm18_zoned_year9$files"
WHERE content = 1 AND file_format = 'PUFFIN';

-- query 10
SELECT id FROM ice_rest.c3_nano_${uuid0}.rwm18_zoned_year9 ORDER BY id;

-- query 11
-- @cleanup=true
-- @skip_result_check=true
DROP SCHEMA IF EXISTS ice_rest.c3_nano_${uuid0} CASCADE;
