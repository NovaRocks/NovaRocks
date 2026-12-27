-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements.  See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership.  The ASF licenses this file
-- to you under the Apache License, Version 2.0.
--
-- @sequential=true

-- query 1
-- @skip_result_check=true

-- query 2
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};

-- query 3
-- @skip_result_check=true
CREATE TABLE ice_rest.ns_${uuid0}.fact (k VARCHAR, v BIGINT, payload VARCHAR)
WITH (format_version = 3, partitioning = ARRAY['k']);

-- query 4
-- @skip_result_check=true
-- Keep unchanged filtered rows in files outside the small refresh window.
INSERT INTO ice_rest.ns_${uuid0}.fact
SELECT 'excluded', -id, to_hex(sha256(to_utf8(CAST(id AS VARCHAR))))
FROM TABLE(sequence(1, 4096)) AS cold(id);
INSERT INTO ice_rest.ns_${uuid0}.fact (k, v) VALUES ROW('east', 10), ROW('west', 20), ROW('discard', -4097), ROW('quiet', -4098);

-- query 5
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};
CREATE MATERIALIZED VIEW rows_mv AS SELECT k, v FROM fact WHERE v > 0;
REFRESH MATERIALIZED VIEW rows_mv;

-- query 6
-- @skip_result_check=true
DELETE FROM fact WHERE k = 'east';

-- query 7
-- @result_contains=MV refresh: ContentLocate
EXPLAIN REFRESH MATERIALIZED VIEW rows_mv;

-- query 8
-- The MV delta deletes one logical row. SHOW and P must report the one
-- visible row for either legal file layout. Spark checks the actual files below.
-- @skip_result_check=true
-- @expect_update_count=1
-- @mv_rest_document_graph=ns_${uuid0}.rows_mv,publications=2,view=true,source=fact,slot-changes=0,logical-rows=1,full-refreshes=1,table-commits=4
REFRESH MATERIALIZED VIEW rows_mv;

-- query 9
-- @skip_result_check=true
-- @result_rows_where=name=rows_mv
-- @result_rows_count=1
-- @result_rows_expect=last_refresh_rows=1
SELECT * FROM system.runtime.materialized_view_states WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}';

-- query 10
SELECT k, v FROM rows_mv ORDER BY k;

-- query 11
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.fact (k, v) VALUES ROW('north', 30);
-- Keep a signed window without changing the visible append.
DELETE FROM ice_rest.ns_${uuid0}.fact WHERE k = 'discard';

-- query 12
-- @result_contains=MV refresh: ContentLocate
EXPLAIN REFRESH MATERIALIZED VIEW rows_mv;

-- query 13
-- This refresh accepts one new row, while the complete target contains two.
-- @skip_result_check=true
-- @expect_update_count=1
-- @mv_rest_document_graph=ns_${uuid0}.rows_mv,publications=3,view=true,source=fact,slot-changes=0,logical-rows=2,full-refreshes=1,table-commits=5
REFRESH MATERIALIZED VIEW rows_mv;

-- query 14
-- @skip_result_check=true
-- @result_rows_where=name=rows_mv
-- @result_rows_count=1
-- @result_rows_expect=last_refresh_rows=2
SELECT * FROM system.runtime.materialized_view_states WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}';

-- query 15
SELECT k, v FROM rows_mv ORDER BY k;

-- query 16
-- Two source changes outside the MV predicate give a signed source window.
-- The metadata-only publication accepts zero rows and preserves the complete
-- target's logical row count and physical files.
-- @skip_result_check=true
INSERT INTO fact (k, v) VALUES ROW('ignored', -1);
DELETE FROM fact WHERE k = 'quiet';

-- query 17
-- @skip_result_check=true
-- @expect_update_count=0
-- @mv_rest_document_graph=ns_${uuid0}.rows_mv,publications=4,view=true,source=fact,slot-changes=0,logical-rows=2,metadata-only-last=true,full-refreshes=1,table-commits=6
REFRESH MATERIALIZED VIEW rows_mv;

-- query 18
-- The completed zero-delta window must be skipped without another S commit.
-- @skip_result_check=true
-- @expect_update_count=0
-- @mv_rest_document_graph=ns_${uuid0}.rows_mv,publications=4,view=true,source=fact,slot-changes=0,logical-rows=2,metadata-only-last=true,full-refreshes=1,table-commits=6
REFRESH MATERIALIZED VIEW rows_mv;

-- query 19
-- @skip_result_check=true
-- @result_rows_where=name=rows_mv
-- @result_rows_count=1
-- @result_rows_expect=last_refresh_rows=2
SELECT * FROM system.runtime.materialized_view_states WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}';

-- query 20
SELECT k, v FROM rows_mv ORDER BY k;

-- query 21
-- @skip_result_check=true
DELETE FROM fact WHERE k IN ('west', 'north');

-- query 22
-- @result_contains=MV refresh: ContentLocate
EXPLAIN REFRESH MATERIALIZED VIEW rows_mv;

-- query 23
-- Deleting both remaining rows accepts two changes, but leaves zero target rows.
-- @skip_result_check=true
-- @expect_update_count=2
-- @mv_rest_document_graph=ns_${uuid0}.rows_mv,publications=5,view=true,source=fact,slot-changes=0,logical-rows=0,full-refreshes=1,table-commits=7
REFRESH MATERIALIZED VIEW rows_mv;

-- query 24
-- @skip_result_check=true
-- @result_rows_where=name=rows_mv
-- @result_rows_count=1
-- @result_rows_expect=last_refresh_rows=0
SELECT * FROM system.runtime.materialized_view_states WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}';

-- query 25
SELECT COUNT() AS row_count FROM rows_mv;

-- query 26
-- The cold input keeps the original scan large without adding result rows.
-- @skip_result_check=true
CREATE TABLE partitioned_fact (p INT, id BIGINT, payload VARCHAR)
WITH (format_version = 3, partitioning = ARRAY['p']);
INSERT INTO partitioned_fact
SELECT 2, -id, to_hex(sha256(to_utf8(CAST(id AS VARCHAR))))
FROM TABLE(sequence(1, 4096)) AS cold(id);
INSERT INTO partitioned_fact
SELECT 1, id, 'selected' FROM TABLE(sequence(1, 10)) AS selected(id);
INSERT INTO partitioned_fact
SELECT 2, id, 'retained' FROM TABLE(sequence(201, 205)) AS retained(id);
CREATE MATERIALIZED VIEW partitioned_rows_mv WITH (partitioning = ARRAY['p']) AS
SELECT p, id FROM partitioned_fact WHERE id > 0;

-- query 27
-- @skip_result_check=true
-- @expect_update_count=15
-- @mv_rest_document_graph=ns_${uuid0}.partitioned_rows_mv,publications=1,view=true,logical-rows=15,full-refreshes=1
REFRESH MATERIALIZED VIEW partitioned_rows_mv;

-- query 28
-- A signed partial deletion must produce a DV on the result storage.
-- @skip_result_check=true
DELETE FROM partitioned_fact WHERE p = 1 AND id IN (1, 2, 3);

-- query 29
-- @result_contains=MV refresh: ContentLocate
EXPLAIN REFRESH MATERIALIZED VIEW partitioned_rows_mv;

-- query 30
-- @skip_result_check=true
-- @expect_update_count=3
-- @mv_rest_document_graph=ns_${uuid0}.partitioned_rows_mv,publications=2,view=true,logical-rows=12,full-refreshes=1,table-commits=4
REFRESH MATERIALIZED VIEW partitioned_rows_mv;

-- query 31
-- The source window replaces only p=1 by removing its entire old slice.
-- @skip_result_check=true
DELETE FROM partitioned_fact WHERE p = 1;
INSERT INTO partitioned_fact VALUES ROW(1, 101, 'new'), ROW(1, 102, 'new');

-- query 32
-- @result_contains=MV refresh: PartitionReplace
-- @result_contains=Affected target partitions: 1
EXPLAIN REFRESH MATERIALIZED VIEW partitioned_rows_mv;

-- query 33
-- The old slice has ten physical rows and three already in a DV.
-- Removing the seven visible rows and inserting two changes nine rows.
-- @skip_result_check=true
-- @expect_update_count=9
REFRESH MATERIALIZED VIEW partitioned_rows_mv;

-- query 34
SELECT p, id FROM partitioned_rows_mv ORDER BY p, id;

-- query 35
-- @result_contains=MV_RESULT_ROWS_FILE_CENSUS_OK
-- @result_contains=MV_PARTITION_REPLACE_DV_FILE_CENSUS_OK
-- @result_contains=MV_PARTITION_REPLACE_PAIRED_REST_OK
shell: set -eu
python3 - "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_public_view_read_receipts.py" '${iceberg_rest_uri}' 'ns_${uuid0}' <<'PYTHON'
import base64
import json
import runpy
import sys

oracle, rest, namespace = sys.argv[1:]
helpers = runpy.run_path(oracle)
view = helpers["capture"](rest, namespace, "partitioned_rows_mv")
read_json = helpers["read_json"]
table = read_json(rest, "v1", "namespaces", namespace, "tables", view["storage_pointer"]["name"])["metadata"]
source = read_json(rest, "v1", "namespaces", namespace, "tables", "partitioned_fact")["metadata"]
prefix = helpers["member"](table["snapshots"], "snapshot-id", view["storage_parent"])
summary = prefix["summary"]
assert summary["operation"] == "delete" and view["operation"] == "append"
assert "refresh-state" not in summary and helpers["PUBLICATION"] not in summary
assert int(summary["total-records"]) == 5
witness = json.loads(summary["novarocks.mv.full-refresh-stage.v1"])
assert witness["table_uuid"] == table["table-uuid"]
assert witness["asserted_parent"] == prefix["parent-snapshot-id"]
assert witness["delete_snapshot"] == prefix["snapshot-id"]
assert witness["append_snapshot"] == view["storage_snapshot"]
assert view["refresh_state"]["view-version-id"] == view["version"]
assert view["refresh_state"]["source-states"] == [{
    "type": "table", "catalog": "ice_rest", "namespace": [namespace],
    "name": "partitioned_fact", "uuid": source["table-uuid"], "ref": "main",
    "snapshot-id": source["current-snapshot-id"],
}]
wire, binding, payload = view["publication_record"].split(".")
assert wire == "2" and len(bytes.fromhex(binding)) == 32
raw = base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4))
assert len(raw) == 25 and raw[0] == 3 and int.from_bytes(raw[17:], "big") == 7
assert int(view["file_totals"]["total-records"]) == 7
print("MV_PARTITION_REPLACE_PAIRED_REST_OK")
PYTHON
tmp_scala="$(mktemp "${TMPDIR:-/tmp}/novarocks-mv-result-rows-XXXXXX")"
trap 'rm -f "$tmp_scala"' EXIT
s_name="$(python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_uri}' 'ns_${uuid0}' 'rows_mv' --name)"
p_name="$(python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_uri}' 'ns_${uuid0}' 'partitioned_rows_mv' --name)"
sed -e "s/__NR_PRIVATE_RESULT__/$s_name/" -e "s/__NR_PARTITION_RESULT__/$p_name/" > "$tmp_scala" <<'SPARK_SCALA'
try {
  import org.apache.iceberg.Snapshot
  import org.apache.iceberg.spark.Spark3Util
  import scala.jdk.CollectionConverters._

  case class Blob(path: String, offset: Option[Long], size: Option[Long],
                  reference: Option[String], format: String, count: Long)
  case class DataFile(count: Long, deletes: Set[Blob])
  val table = Spark3Util.loadIcebergTable(spark, "ice_rest.ns_${uuid0}.__NR_PRIVATE_RESULT__")
  def parent(snapshot: Snapshot): Snapshot =
    Option(snapshot.parentId()).flatMap(id => Option(table.snapshot(id.longValue())))
      .getOrElse(throw new IllegalStateException("Missing parent MV snapshot"))
  def files(snapshot: Snapshot): Map[String, DataFile] = {
    val scan = table.newScan().useSnapshot(snapshot.snapshotId()).planFiles()
    val entries = try scan.asScala.map { task =>
      val deletes = task.deletes().asScala.map { entry =>
        Blob(entry.location(), Option(entry.contentOffset()).map(_.longValue()),
          Option(entry.contentSizeInBytes()).map(_.longValue()),
          Option(entry.referencedDataFile()), entry.format().name(), entry.recordCount())
      }.toSet
      task.file().location() -> DataFile(task.file().recordCount(), deletes)
    }.toVector finally scan.close()
    require(entries.map(_._1).distinct.size == entries.size, "Duplicate live MV data file")
    entries.toMap
  }

  val empty = table.currentSnapshot()
  val noOp = parent(empty)
  val appended = parent(noOp)
  val removed = parent(appended)
  val first = files(parent(removed))
  val afterDelete = files(removed)
  require(first.values.map(_.count).sum == 2 && first.values.forall(_.deletes.isEmpty),
    "First refresh must have two physical rows and no delete files")
  val deletion = if (first.size == 1) {
    val path = first.keys.head
    require(afterDelete.keySet == first.keySet, "Partial delete changed the original data file")
    val file = afterDelete(path)
    require(file.count == 2 && file.deletes.size == 1, "Partial delete must retain two physical rows and one DV")
    val dv = file.deletes.head
    require(dv.format == "PUFFIN" && dv.count == 1 && dv.reference.contains(path) &&
      dv.offset.exists(_ >= 0) && dv.size.exists(_ > 0), "Expected the exact one-row Puffin DV")
    "partial_dv"
  } else {
    require(first.size == 2 && first.values.forall(_.count == 1) &&
      afterDelete.size == 1 && afterDelete.forall { case (path, file) => first.get(path).contains(file) },
      "Whole-file delete must remove one original singleton and preserve its peer without a DV")
    "whole_file"
  }

  val afterAppend = files(appended)
  val added = afterAppend.filterNot { case (path, _) => afterDelete.contains(path) }
  require(afterDelete.forall { case (path, file) => afterAppend.get(path).contains(file) } &&
    added.size == 1 && added.values.forall(file => file.count == 1 && file.deletes.isEmpty),
    "Append must preserve the previous files and add exactly one row")
  require(files(noOp) == afterAppend, "Metadata-only refresh changed the live files")
  require(files(empty).isEmpty, "Final delete retained live data or attached delete files")
  println(s"MV_RESULT_ROWS_FILE_CENSUS_OK branch=$deletion")

  val partitionedName = "ice_rest.ns_${uuid0}.__NR_PARTITION_RESULT__"
  val partitioned = Spark3Util.loadIcebergTable(spark, partitionedName)
  val current = partitioned.currentSnapshot()
  val prefix = partitioned.snapshot(current.parentId().longValue())
  val withDv = partitioned.snapshot(prefix.parentId().longValue())
  require(current.operation() == "append" && prefix.operation() == "delete",
    "Partition replacement must retain its exact parent and full publication stages")
  case class PartitionFile(p: Int, data: DataFile)
  def partitionFiles(snapshot: Snapshot): Map[String, PartitionFile] = {
    val scan = partitioned.newScan().useSnapshot(snapshot.snapshotId()).planFiles()
    val entries = try scan.asScala.map { task =>
      val file = task.file()
      val vectors = task.deletes().asScala.map { entry =>
        Blob(entry.location(), Option(entry.contentOffset()).map(_.longValue()),
          Option(entry.contentSizeInBytes()).map(_.longValue()),
          Option(entry.referencedDataFile()), entry.format().name(), entry.recordCount())
      }.toSet
      file.location() -> PartitionFile(file.partition().get(0, classOf[java.lang.Integer]).intValue(),
        DataFile(file.recordCount(), vectors))
    }.toVector finally scan.close()
    require(entries.map(_._1).distinct.size == entries.size, "Duplicate partitioned result file")
    entries.toMap
  }

  val prior = partitionFiles(withDv)
  val selected = prior.filter(_._2.p == 1)
  val retained = prior.filter(_._2.p == 2)
  require(prior.size == selected.size + retained.size &&
    selected.values.map(_.data.count).sum == 10 &&
    retained.values.map(_.data.count).sum == 5 &&
    retained.values.forall(_.data.deletes.isEmpty),
    "Expected ten original selected physical rows and five untouched rows")
  val originalVectors = selected.toVector.flatMap { case (path, file) =>
    file.data.deletes.toVector.map(path -> _)
  }
  require(originalVectors.size == 1, "The selected result partition must contain one actual DV")
  val (referenced, vector) = originalVectors.head
  require(vector.format == "PUFFIN" && vector.count == 3 &&
    vector.reference.contains(referenced) && vector.offset.exists(_ >= 0) && vector.size.exists(_ > 0),
    "Expected a three-row Puffin DV on an exact selected data file")
  val oldVisible = spark.sql(s"SELECT id FROM $partitionedName VERSION AS OF ${withDv.snapshotId()} WHERE p = 1 ORDER BY id")
    .collect().map(_.getLong(0)).toVector
  require(oldVisible == (4L to 10L).toVector, "Old selected S must contain seven visible rows")

  require(partitionFiles(prefix) == retained,
    "Replacement delete stage changed an unselected file or retained a selected file")
  val finalFiles = partitionFiles(current)
  val newSelected = finalFiles.filter(_._2.p == 1)
  require(finalFiles.filter(_._2.p != 1) == retained &&
    newSelected.keySet.intersect(selected.keySet).isEmpty &&
    newSelected.values.map(_.data.count).sum == 2 &&
    newSelected.values.forall(_.data.deletes.isEmpty),
    "Replacement must keep the five original unselected rows and add only two rows")
  val finalVisible = spark.sql(s"SELECT p, id FROM $partitionedName ORDER BY p, id")
    .collect().map(row => (row.getInt(0), row.getLong(1))).toVector
  require(finalVisible == Vector((1, 101L), (1, 102L)) ++ (201L to 205L).map(id => (2, id)),
    "Final result storage does not contain exactly the seven independent expected rows")
  println("MV_PARTITION_REPLACE_DV_FILE_CENSUS_OK")
} catch { case t: Throwable => t.printStackTrace(); System.exit(1) }
SPARK_SCALA
"${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-shell.sh" "$tmp_scala"

-- query 36
-- @cleanup=true
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};
DROP MATERIALIZED VIEW IF EXISTS partitioned_rows_mv;
DROP MATERIALIZED VIEW IF EXISTS rows_mv;
DROP TABLE IF EXISTS partitioned_fact;
DROP TABLE ice_rest.ns_${uuid0}.fact ;
DROP SCHEMA ice_rest.ns_${uuid0};
