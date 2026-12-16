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

-- @sequential=true
-- @order_sensitive=true

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
USE ice_rest.ns_${uuid0};
SET SESSION novarocks_enable_materialized_view_rewrite = false;
CREATE TABLE source_rows (
  rid BIGINT NOT NULL, k BIGINT, include_row BOOLEAN, payload VARCHAR
) WITH (format_version = 3);
INSERT INTO source_rows
SELECT -id, CAST(NULL AS BIGINT), false, to_hex(sha256(to_utf8(CAST(id AS VARCHAR))))
FROM TABLE(sequence(1, 4096)) AS cold(id);
INSERT INTO source_rows VALUES ROW(1, 10, true, 'old'), ROW(2, 20, true, 'kept');
CREATE MATERIALIZED VIEW verified_mv AS SELECT k FROM source_rows WHERE include_row;
REFRESH MATERIALIZED VIEW verified_mv;

-- query 2
-- @skip_result_check=true
DELETE FROM source_rows WHERE rid = 1;
INSERT INTO source_rows VALUES ROW(3, 30, true, 'lost');

-- query 3
-- @mv_rest_document_graph=ns_${uuid0}.verified_mv,publications=1,view=true,table-commits=2,full-refreshes=1,logical-rows=2
-- @skip_result_check=true
-- @result_contains=MV refresh: ContentLocate
EXPLAIN REFRESH MATERIALIZED VIEW verified_mv;

-- query 4
-- @skip_result_check=true
-- @result_contains=MV_PUBLICATION_CAPTURE
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_public_view_read_receipts.py" capture '${iceberg_rest_uri}' 'ns_${uuid0}' verified_mv "${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-publication/${uuid0}/verified_mv"

-- query 5
-- @retry_count=1
-- @query_lifecycle_fault=mv-content-target-enumeration-close,0
-- @expect_error=MV refresh did not prove complete scan enumeration and delivery
REFRESH MATERIALIZED VIEW verified_mv;

-- query 6
-- @skip_result_check=true
-- @result_contains=MV_PUBLICATION_UNCHANGED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_public_view_read_receipts.py" unchanged '${iceberg_rest_uri}' 'ns_${uuid0}' verified_mv "${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-publication/${uuid0}/verified_mv"

-- query 7
-- @mv_rest_document_graph=ns_${uuid0}.verified_mv,publications=1,view=true,table-commits=2,full-refreshes=1,logical-rows=2
-- The failed scan leaves S unchanged. The stale V expands to the source.
SELECT k FROM verified_mv ORDER BY k;

-- query 8
-- @result_contains=MV_APPLY_ORIGINAL_STORAGE_ROWS_OK
shell: set -eu
target="$(python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_uri}' 'ns_${uuid0}' 'verified_mv')"
storage="${target##*/}"
identity="$(curl --silent --show-error --max-time 15 --fail "$target" | python3 -c '
import json, sys
from uuid import UUID
metadata = json.load(sys.stdin)["metadata"]
snapshot = metadata["current-snapshot-id"]
assert isinstance(snapshot, int) and snapshot > 0
assert metadata["refs"]["main"]["snapshot-id"] == snapshot
print(UUID(metadata["table-uuid"]), snapshot)
')"
table_uuid="${identity%% *}"
snapshot="${identity#* }"
script="$(mktemp "${TMPDIR:-/tmp}/novarocks-mv-apply-storage-XXXXXX")"
trap 'rm -f "$script"' EXIT
cat >"$script" <<SPARK_SCALA
try {
  import org.apache.iceberg.spark.Spark3Util
  val name = "ice_rest_mv.ns_${uuid0}.$storage"
  val table = Spark3Util.loadIcebergTable(spark, name)
  require(table.uuid().toString == "$table_uuid" && table.currentSnapshot().snapshotId().toString == "$snapshot")
  val rows = spark.read.format("iceberg").option("snapshot-id", "$snapshot").load(name)
    .select("k").collect().toVector.map { row =>
      require(!row.isNullAt(0))
      row.getLong(0)
    }.sorted
  require(rows == Vector(10L, 20L), rows.toString)
  println("MV_APPLY_ORIGINAL_STORAGE_ROWS_OK")
} catch { case error: Throwable => error.printStackTrace(); System.exit(1) }
SPARK_SCALA
"${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-shell.sh" "$script"

-- query 9
-- @mv_rest_document_graph=ns_${uuid0}.verified_mv,publications=1,view=true,table-commits=2,full-refreshes=1,logical-rows=2
-- @skip_result_check=true
-- @result_contains=MV refresh: ContentLocate
EXPLAIN REFRESH MATERIALIZED VIEW verified_mv;

-- query 10
-- @expect_update_count=2
-- @mv_rest_document_graph=ns_${uuid0}.verified_mv,publications=2,view=true,table-commits=3,full-refreshes=1,source=source_rows,logical-rows=2
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW verified_mv;

-- query 11
-- @imv_equivalence_check=verified_mv
SELECT k FROM verified_mv ORDER BY k;

-- query 12
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS verified_mv;
DROP TABLE IF EXISTS source_rows;
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0};
