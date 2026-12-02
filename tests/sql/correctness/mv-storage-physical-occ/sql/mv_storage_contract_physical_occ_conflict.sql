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
-- @tags=mv,iceberg,rest,minio,storage-contract,concurrency
-- The runner's private REST proxy holds only the MV's target commit. Spark
-- advances the real target through the downstream catalog before that exact
-- request can reach the catalog requirement check.

-- query 1
-- @skip_result_check=true

-- query 2
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};

-- query 3
-- @skip_result_check=true
CREATE TABLE ice_rest.ns_${uuid0}.fact (k VARCHAR, v BIGINT) WITH (format_version = 3);
INSERT INTO ice_rest.ns_${uuid0}.fact VALUES ROW('east', 10);

-- query 4
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};
CREATE MATERIALIZED VIEW mv_conflict AS SELECT k, v FROM fact;

-- query 5
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.mv_conflict,publications=1,slot-changes=0,full-refreshes=1,view=true
REFRESH MATERIALIZED VIEW mv_conflict;

-- query 6
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.fact VALUES ROW('west', 20);

-- query 7
-- Spark moves main before the held commit. FULL builds a fresh pair on that
-- exact parent and publishes all rows from the original source.
-- @skip_result_check=true
-- @publication_catalog_fault=table-commit,before-requirement-check-hold-for-concurrent-shell
-- @publication_catalog_fault_target=namespace=ns_${uuid0},view=mv_conflict
-- @publication_catalog_concurrent_shell=set -eu; s_name=$(python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_view_storage.py" "${iceberg_rest_uri}" 'ns_${uuid0}' 'mv_conflict' --name); tmp_sql=$(mktemp "${TMPDIR:-/tmp}/novarocks-mv-occ-XXXXXX.sql"); trap 'rm -f "$tmp_sql"' EXIT; printf '%s\n' "DELETE FROM ice_rest.ns_${uuid0}.$s_name WHERE k = 'east';" > "$tmp_sql"; "${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-sql.sh" "$tmp_sql"
USE ice_rest.ns_${uuid0};
SET SESSION "ice_rest".incremental_refresh_enabled = false;
REFRESH MATERIALIZED VIEW mv_conflict;

-- query 8
-- @result_contains=MV_FULL_REBASED
shell: set -eu
tmp_scala="$(mktemp "${TMPDIR:-/tmp}/novarocks-mv-occ-XXXXXX.scala")"
trap 'rm -f "$tmp_scala"' EXIT
cat "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iru5-commit-interop/SparkCommitInterop.scala" > "$tmp_scala"
s_name=$(python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_view_storage.py" "${iceberg_rest_uri}" 'ns_${uuid0}' 'mv_conflict' --name)
sed "s/__NR_PRIVATE_RESULT__/$s_name/" >> "$tmp_scala" <<'SPARK_SCALA'
Iru5SparkCommitInterop.checked("MV_FULL_REBASED") {
  val qualified = "ice_rest.ns_${uuid0}.__NR_PRIVATE_RESULT__"
  val table = Iru5SparkCommitInterop.table(spark, qualified)
  val current = table.currentSnapshot()
  val rebuiltDelete = table.snapshot(current.parentId())
  val external = table.snapshot(rebuiltDelete.parentId())
  val original = table.snapshot(external.parentId())
  val oldDelete = table.snapshot(original.parentId())
  require(table.snapshots().asScala.map(_.snapshotId()).toSet ==
    Set(current, rebuiltDelete, external, original, oldDelete).map(_.snapshotId()),
    "Expected exactly the original pair, one external commit and one rebuilt pair")
  require(current.operation() == "append" && rebuiltDelete.operation() == "delete")
  require(original.summary().containsKey("novarocks.doc.v2.record.novarocks.mv~publication") &&
    !external.summary().containsKey("novarocks.doc.v2.record.novarocks.mv~publication") &&
    current.summary().containsKey("novarocks.doc.v2.record.novarocks.mv~publication") &&
    current.summary().get("novarocks.doc.v2.record.novarocks.mv~publication") != original.summary().get("novarocks.doc.v2.record.novarocks.mv~publication"))
  require(oldDelete.summary().containsKey("novarocks.mv.full-refresh-stage.v1") &&
    rebuiltDelete.summary().containsKey("novarocks.mv.full-refresh-stage.v1"))
  val rows = spark.sql(s"SELECT k, v FROM $qualified ORDER BY k, v").collect().toVector
  require(rows.map(r => (r.getString(0), r.getLong(1))) == Vector(("east", 10L), ("west", 20L)))
}
SPARK_SCALA
"${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-shell.sh" "$tmp_scala"

-- query 9
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS ice_rest.ns_${uuid0}.mv_conflict;
DROP TABLE IF EXISTS ice_rest.ns_${uuid0}.fact;
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0};
