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
CREATE SCHEMA IF NOT EXISTS ice_rest_mv.${case_db};
USE ice_rest_mv.${case_db};
SET SESSION novarocks_enable_materialized_view_rewrite = false;
CREATE TABLE recovery_source (rid BIGINT, k BIGINT, visible BOOLEAN, payload VARCHAR)
WITH (format_version = 3);
INSERT INTO recovery_source
SELECT -id, CAST(NULL AS BIGINT), false, to_hex(sha256(to_utf8(CAST(id AS VARCHAR))))
FROM TABLE(sequence(1, 4096)) AS cold(id);
INSERT INTO recovery_source VALUES ROW(1, 10, true, 'old'), ROW(2, 20, true, 'kept');
CREATE MATERIALIZED VIEW equivalent_mv AS SELECT k FROM recovery_source WHERE visible;
REFRESH MATERIALIZED VIEW equivalent_mv;
DELETE FROM recovery_source WHERE rid = 1;
INSERT INTO recovery_source VALUES ROW(3, 30, true, 'next');

-- query 2
-- @retry_count=1
-- @query_lifecycle_fault=mv-content-target-enumeration-close,0
-- @expect_error=MV refresh did not prove complete scan enumeration and delivery
REFRESH MATERIALIZED VIEW equivalent_mv;

-- query 3
-- @skip_result_check=true
-- @result_contains=SPARK_REPLACE_OK
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
out="$workspace/logs/sql-mv-content-interop/${uuid0}"
mkdir -p "$out"
storage="$(python3 "$workspace/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_mv_uri}' '${case_db}' 'equivalent_mv' --name)"
scala="$out/rewrite-target.scala"
cat "$workspace/tests/sql/fixtures/iru5-commit-interop/SparkCommitInterop.scala" > "$scala"
cat >> "$scala" <<SPARK_SCALA
Iru5SparkCommitInterop.checked("SPARK_REPLACE_OK") {
  val target = "ice_rest_mv.${case_db}.$storage"
  val before = Iru5SparkCommitInterop.table(spark, target).currentSnapshot()
  val privateRecord = "novarocks.doc.v2.record.novarocks.mv~publication"
  require(before.summary().containsKey(privateRecord) && before.summary().containsKey("refresh-state"),
    "The original result has no complete publication")
  spark.sql("CALL ice_rest_mv.system.rewrite_data_files(table => '${case_db}.$storage', options => map('rewrite-all', 'true'))").collect()
  val after = Iru5SparkCommitInterop.table(spark, target).currentSnapshot()
  require(after.snapshotId() != before.snapshotId() && after.operation() == "replace" &&
    after.parentId().longValue() == before.snapshotId(),
    "Expected a physical replacement with the exact published parent")
  require(!after.summary().containsKey(privateRecord) && !after.summary().containsKey("refresh-state"),
    "Pure Spark replacement must use its parent's managed publication evidence")
  val rows = spark.sql(s"SELECT k FROM \$target ORDER BY k").collect().map(_.getLong(0)).toVector
  require(rows == Vector(10L, 20L), "Physical replacement must retain the original S bag")
}
SPARK_SCALA
"$workspace/docker/iceberg-rest/spark-shell.sh" "$scala" > "$out/rewrite-target.log" 2>&1 || {
  cat "$out/rewrite-target.log"
  exit 1
}
tr '\r' '\n' < "$out/rewrite-target.log" | grep -Fx SPARK_REPLACE_OK || {
  cat "$out/rewrite-target.log"
  exit 1
}

-- query 4
-- @skip_result_check=true
-- @result_contains=MV refresh: ContentLocate
EXPLAIN REFRESH MATERIALIZED VIEW equivalent_mv;

-- query 5
-- @skip_result_check=true
-- @expect_update_count=2
REFRESH MATERIALIZED VIEW equivalent_mv;

-- query 6
-- @imv_equivalence_check=equivalent_mv
SELECT k FROM equivalent_mv ORDER BY k;

-- query 7
-- @skip_result_check=true
CREATE MATERIALIZED VIEW changed_mv AS SELECT k FROM recovery_source WHERE visible;
REFRESH MATERIALIZED VIEW changed_mv;
DELETE FROM recovery_source WHERE rid = 3;
INSERT INTO recovery_source VALUES ROW(4, 40, true, 'replacement');

-- query 8
-- @retry_count=1
-- @query_lifecycle_fault=mv-content-target-enumeration-close,0
-- @expect_error=MV refresh did not prove complete scan enumeration and delivery
REFRESH MATERIALIZED VIEW changed_mv;

-- query 9
-- @skip_result_check=true
-- @result_contains=SPARK_APPEND_OK
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
out="$workspace/logs/sql-mv-content-interop/${uuid0}"
mkdir -p "$out"
storage="$(python3 "$workspace/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_mv_uri}' '${case_db}' 'changed_mv' --name)"
scala="$out/append-target.scala"
cat "$workspace/tests/sql/fixtures/iru5-commit-interop/SparkCommitInterop.scala" > "$scala"
cat >> "$scala" <<SPARK_SCALA
Iru5SparkCommitInterop.checked("SPARK_APPEND_OK") {
  val target = "ice_rest_mv.${case_db}.$storage"
  val before = Iru5SparkCommitInterop.table(spark, target).currentSnapshot().snapshotId()
  spark.sql(s"INSERT INTO \$target VALUES (999)")
  val after = Iru5SparkCommitInterop.table(spark, target).currentSnapshot()
  require(after.snapshotId() != before && after.operation() == "append", "Expected an actual Spark external append")
  require(!after.summary().containsKey("novarocks.doc.v2.record.novarocks.mv~publication") &&
    !after.summary().containsKey("refresh-state"), "The external append must be unattributed")
  val rows = spark.sql(s"SELECT k FROM \$target ORDER BY k").collect().map(_.getLong(0)).toVector
  require(rows == Vector(20L, 30L, 999L), "Expected the original S rows plus the external append")
}
SPARK_SCALA
"$workspace/docker/iceberg-rest/spark-shell.sh" "$scala" > "$out/append-target.log" 2>&1 || {
  cat "$out/append-target.log"
  exit 1
}
tr '\r' '\n' < "$out/append-target.log" | grep -Fx SPARK_APPEND_OK || {
  cat "$out/append-target.log"
  exit 1
}

-- query 10
-- @skip_result_check=true
-- @result_contains=MV refresh: FullReplace
EXPLAIN REFRESH MATERIALIZED VIEW changed_mv;

-- query 11
-- @skip_result_check=true
-- @expect_update_count=2
REFRESH MATERIALIZED VIEW changed_mv;

-- query 12
-- @imv_equivalence_check=changed_mv
SELECT k FROM changed_mv ORDER BY k;

-- query 13
-- @skip_result_check=true
CREATE MATERIALIZED VIEW missing_mv AS SELECT k FROM recovery_source WHERE visible;
REFRESH MATERIALIZED VIEW missing_mv;
DELETE FROM recovery_source WHERE rid = 2;
INSERT INTO recovery_source VALUES ROW(5, 50, true, 'lost');

-- query 14
-- @skip_result_check=true
-- @query_lifecycle_fault=mv-content-apply-drop-insert,0
-- @query_lifecycle_fault=mv-content-apply-drop-insert,1
-- @query_lifecycle_fault=mv-content-apply-drop-insert,2
-- @be_log_contains=NOVAROCKS_MV_CONTENT_APPLY_INSERT_DROPPED
REFRESH MATERIALIZED VIEW missing_mv;

-- query 15
-- @skip_result_check=true
DELETE FROM recovery_source WHERE rid = 5;

-- query 16
-- @retry_count=1
-- @expect_error=MV result delete verification failed: requested=1, matched=0, insufficient_keys=1
REFRESH MATERIALIZED VIEW missing_mv;

-- query 17
-- @skip_result_check=true
-- @result_contains=SPARK_MISSING_REPLACE_OK
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
out="$workspace/logs/sql-mv-content-interop/${uuid0}"
mkdir -p "$out"
storage="$(python3 "$workspace/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_mv_uri}' '${case_db}' 'missing_mv' --name)"
scala="$out/rewrite-missing-row-target.scala"
cat "$workspace/tests/sql/fixtures/iru5-commit-interop/SparkCommitInterop.scala" > "$scala"
cat >> "$scala" <<SPARK_SCALA
Iru5SparkCommitInterop.checked("SPARK_MISSING_REPLACE_OK") {
  val target = "ice_rest_mv.${case_db}.$storage"
  val before = Iru5SparkCommitInterop.table(spark, target).currentSnapshot().snapshotId()
  spark.sql("CALL ice_rest_mv.system.rewrite_data_files(table => '${case_db}.$storage', options => map('rewrite-all', 'true'))").collect()
  val after = Iru5SparkCommitInterop.table(spark, target).currentSnapshot()
  require(after.snapshotId() != before && after.operation() == "replace", "Expected an actual Spark rewrite of missing-row storage")
  val rows = spark.sql(s"SELECT k FROM \$target ORDER BY k").collect().map(_.getLong(0)).toVector
  require(rows == Vector(40L), "Maintenance must preserve the missing-row target's visible bag")
}
SPARK_SCALA
"$workspace/docker/iceberg-rest/spark-shell.sh" "$scala" > "$out/rewrite-missing-row-target.log" 2>&1 || {
  cat "$out/rewrite-missing-row-target.log"
  exit 1
}
tr '\r' '\n' < "$out/rewrite-missing-row-target.log" | grep -Fx SPARK_MISSING_REPLACE_OK || {
  cat "$out/rewrite-missing-row-target.log"
  exit 1
}

-- query 18
-- @skip_result_check=true
SET SESSION ice_rest_mv.incremental_refresh_enabled = false;

-- query 19
-- @skip_result_check=true
-- @result_contains=MV refresh: FullReplace
EXPLAIN REFRESH MATERIALIZED VIEW missing_mv;

-- query 20
-- @skip_result_check=true
-- @expect_update_count=1
REFRESH MATERIALIZED VIEW missing_mv;

-- query 21
-- @skip_result_check=true
RESET SESSION ice_rest_mv.incremental_refresh_enabled;

-- query 22
-- @imv_equivalence_check=missing_mv
SELECT k FROM missing_mv ORDER BY k;

-- query 23
-- @skip_result_check=true
INSERT INTO recovery_source VALUES ROW(60, 60, true, 'versioned baseline');
CREATE MATERIALIZED VIEW versioned_mv AS SELECT k FROM recovery_source WHERE visible;
REFRESH MATERIALIZED VIEW versioned_mv;

-- query 24
-- @skip_result_check=true
-- @result_contains=SPARK_VERSIONED_BASELINE_OK
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
out="$workspace/logs/sql-mv-content-interop/${uuid0}"
mkdir -p "$out"
storage="$(python3 "$workspace/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_mv_uri}' '${case_db}' 'versioned_mv' --name)"
curl --silent --show-error --fail \
  '${iceberg_rest_mv_uri}/v1/namespaces/${case_db}/tables/recovery_source' \
  > "$out/versioned-source-from.json"
scala="$out/rewrite-versioned-baseline.scala"
cat "$workspace/tests/sql/fixtures/iru5-commit-interop/SparkCommitInterop.scala" > "$scala"
cat >> "$scala" <<SPARK_SCALA
Iru5SparkCommitInterop.checked("SPARK_VERSIONED_BASELINE_OK") {
  val target = "ice_rest_mv.${case_db}.$storage"
  val before = Iru5SparkCommitInterop.table(spark, target).currentSnapshot()
  val publication = "novarocks.doc.v2.record.novarocks.mv~publication"
  require(before.summary().containsKey(publication) && before.summary().containsKey("refresh-state"),
    "Expected a complete publication at the original record carrier")
  spark.sql("CALL ice_rest_mv.system.rewrite_data_files(table => '${case_db}.$storage', options => map('rewrite-all', 'true'))").collect()
  val after = Iru5SparkCommitInterop.table(spark, target).currentSnapshot()
  require(after.operation() == "replace" && after.parentId().longValue() == before.snapshotId(),
    "Expected a pure Spark replacement of the original publication")
  require(!after.summary().containsKey(publication) && !after.summary().containsKey("refresh-state"),
    "Expected the publication to remain on the ancestor")
  val rows = spark.sql(s"SELECT k FROM \$target ORDER BY k").collect().map(_.getLong(0)).toVector
  require(rows == Vector(40L, 60L), "The replacement must preserve the original S bag")
}
SPARK_SCALA
"$workspace/docker/iceberg-rest/spark-shell.sh" "$scala" > "$out/rewrite-versioned-baseline.log" 2>&1 || {
  cat "$out/rewrite-versioned-baseline.log"
  exit 1
}
tr '\r' '\n' < "$out/rewrite-versioned-baseline.log" | grep -Fx SPARK_VERSIONED_BASELINE_OK || {
  cat "$out/rewrite-versioned-baseline.log"
  exit 1
}
curl --silent --show-error --fail "${iceberg_rest_mv_uri}/v1/namespaces/${case_db}/tables/$storage" \
  > "$out/versioned-s-before.json"

-- query 25
-- @skip_result_check=true
DELETE FROM recovery_source WHERE rid = 4;
INSERT INTO recovery_source VALUES ROW(61, 61, true, 'versioned replacement');

-- query 26
-- @retry_count=1
-- @query_lifecycle_fault=mv-content-target-enumeration-close,0
-- @expect_error=MV refresh did not prove complete scan enumeration and delivery
REFRESH MATERIALIZED VIEW versioned_mv;

-- query 27
-- @skip_result_check=true
-- @result_contains=VERSIONED_BASELINE_CAPTURED
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
out="$workspace/logs/sql-mv-content-interop/${uuid0}"
table="$(python3 "$workspace/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_mv_uri}' '${case_db}' 'versioned_mv')"
view='${iceberg_rest_mv_uri}/v1/namespaces/${case_db}/views/versioned_mv'
curl --silent --show-error --fail "$table" > "$out/versioned-s-failed.json"
curl --silent --show-error --fail "$view" > "$out/versioned-v-original.json"
curl --silent --show-error --fail \
  '${iceberg_rest_mv_uri}/v1/namespaces/${case_db}/tables/recovery_source' \
  > "$out/versioned-source-to.json"
python3 - "$out" <<'PY'
import json
import pathlib
import sys

out = pathlib.Path(sys.argv[1])


def metadata(name):
    return json.loads((out / f"versioned-{name}.json").read_text(encoding="utf-8"))["metadata"]


storage, view = metadata("s-failed"), metadata("v-original")
source_from, source_to = metadata("source-from"), metadata("source-to")
snapshots = {item["snapshot-id"]: item for item in storage["snapshots"]}
replacement = snapshots[storage["current-snapshot-id"]]
assert replacement["summary"]["operation"] == "replace"
carrier = snapshots[replacement["parent-snapshot-id"]]
assert "novarocks.doc.v2.record.novarocks.mv~publication" in carrier["summary"]
refresh_state = json.loads(carrier["summary"]["refresh-state"])
assert refresh_state["view-version-id"] == view["current-version-id"]
assert len(refresh_state["source-states"]) == 1
assert refresh_state["source-states"][0]["uuid"] == source_from["table-uuid"]
assert refresh_state["source-states"][0]["snapshot-id"] == source_from["current-snapshot-id"]
assert storage == metadata("s-before"), "Incomplete enumeration mutated S"
assert source_from["table-uuid"] == source_to["table-uuid"]
assert source_from["current-snapshot-id"] != source_to["current-snapshot-id"]
print("VERSIONED_BASELINE_CAPTURED")
PY

-- query 28
-- @skip_result_check=true
-- @kill_fe_after_step=true
COMMENT ON COLUMN ice_rest_mv.${case_db}.versioned_mv.k IS 'version advanced after the failed refresh';

-- query 29
-- @skip_result_check=true
-- @result_contains=VERSIONED_COLD_BASELINE_CAPTURED
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
out="$workspace/logs/sql-mv-content-interop/${uuid0}"
table="$(python3 "$workspace/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_mv_uri}' '${case_db}' 'versioned_mv')"
view='${iceberg_rest_mv_uri}/v1/namespaces/${case_db}/views/versioned_mv'
curl --silent --show-error --fail "$table" > "$out/versioned-s-cold.json"
curl --silent --show-error --fail "$view" > "$out/versioned-v-cold.json"
python3 - "$out" <<'PY'
import json
import pathlib
import sys

out = pathlib.Path(sys.argv[1])
original = json.loads((out / "versioned-v-original.json").read_text())["metadata"]
cold = json.loads((out / "versioned-v-cold.json").read_text())["metadata"]
assert original["view-uuid"] == cold["view-uuid"]
assert original["current-version-id"] < cold["current-version-id"]
before = json.loads((out / "versioned-s-before.json").read_text())["metadata"]
after = json.loads((out / "versioned-s-cold.json").read_text())["metadata"]
assert before["table-uuid"] == after["table-uuid"]
history = {item["snapshot-id"]: item for item in after["snapshots"]}
carry = history[after["current-snapshot-id"]]
assert carry["parent-snapshot-id"] == before["current-snapshot-id"]
assert carry["summary"]["operation"] == "replace"
carrier = history[history[before["current-snapshot-id"]]["parent-snapshot-id"]]
publication = "novarocks.doc.v2.record.novarocks.mv~publication"
assert carry["summary"][publication] == carrier["summary"][publication]
state = json.loads(carrier["summary"]["refresh-state"])
assert json.loads(carry["summary"]["refresh-state"]) == {
    **state, "view-version-id": cold["current-version-id"]
}
print("VERSIONED_COLD_BASELINE_CAPTURED")
PY

-- query 30
-- @skip_result_check=true
-- @result_contains=MV refresh: ContentLocate
EXPLAIN REFRESH MATERIALIZED VIEW ice_rest_mv.${case_db}.versioned_mv;

-- query 31
-- @skip_result_check=true
-- @result_contains=VERSIONED_EXPLAIN_LEFT_LAKE_UNCHANGED
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
out="$workspace/logs/sql-mv-content-interop/${uuid0}"
table="$(python3 "$workspace/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_mv_uri}' '${case_db}' 'versioned_mv')"
view='${iceberg_rest_mv_uri}/v1/namespaces/${case_db}/views/versioned_mv'
curl --silent --show-error --fail "$table" > "$out/versioned-s-explained.json"
curl --silent --show-error --fail "$view" > "$out/versioned-v-explained.json"
python3 - "$out" <<'PY'
import json
import pathlib
import sys

out = pathlib.Path(sys.argv[1])
for target in ("v", "s"):
    assert json.loads((out / f"versioned-{target}-cold.json").read_text()) == json.loads(
        (out / f"versioned-{target}-explained.json").read_text()), f"Cold EXPLAIN mutated {target.upper()}"
print("VERSIONED_EXPLAIN_LEFT_LAKE_UNCHANGED")
PY

-- query 32
-- @skip_result_check=true
-- @expect_update_count=2
REFRESH MATERIALIZED VIEW ice_rest_mv.${case_db}.versioned_mv;

-- query 33
SELECT k FROM ice_rest_mv.${case_db}.versioned_mv ORDER BY k;

-- query 34
-- @skip_result_check=true
-- @result_contains=SPARK_VERSIONED_REFRESHED_OK
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
out="$workspace/logs/sql-mv-content-interop/${uuid0}"
storage="$(python3 "$workspace/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_mv_uri}' '${case_db}' 'versioned_mv' --name)"
curl --silent --show-error --fail '${iceberg_rest_mv_uri}/v1/namespaces/${case_db}/views/versioned_mv' \
  > "$out/versioned-v-refreshed.json"
curl --silent --show-error --fail "${iceberg_rest_mv_uri}/v1/namespaces/${case_db}/tables/$storage" \
  > "$out/versioned-s-refreshed.json"
python3 - "$out" <<'PY'
import json
import pathlib
import sys

out = pathlib.Path(sys.argv[1])


def metadata(name):
    return json.loads((out / f"versioned-{name}.json").read_text(encoding="utf-8"))["metadata"]


cold_storage = metadata("s-cold")
storage = metadata("s-refreshed")
view = metadata("v-refreshed")
source = metadata("source-to")
assert view == metadata("v-cold"), "Refresh changed the public definition"
assert storage["table-uuid"] == cold_storage["table-uuid"]
assert storage["current-snapshot-id"] != cold_storage["current-snapshot-id"]
current = next(item for item in storage["snapshots"]
               if item["snapshot-id"] == storage["current-snapshot-id"])
assert current["parent-snapshot-id"] == cold_storage["current-snapshot-id"]
assert "novarocks.doc.v2.record.novarocks.mv~publication" in current["summary"]
state = json.loads(current["summary"]["refresh-state"])
assert state["view-version-id"] == view["current-version-id"]
assert len(state["source-states"]) == 1
assert state["source-states"][0]["uuid"] == source["table-uuid"]
assert state["source-states"][0]["snapshot-id"] == source["current-snapshot-id"]
PY
equivalent="$(python3 "$workspace/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_mv_uri}' '${case_db}' 'equivalent_mv' --name)"
changed="$(python3 "$workspace/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_mv_uri}' '${case_db}' 'changed_mv' --name)"
missing="$(python3 "$workspace/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_mv_uri}' '${case_db}' 'missing_mv' --name)"
scala="$out/versioned-refreshed.scala"
cat "$workspace/tests/sql/fixtures/iru5-commit-interop/SparkCommitInterop.scala" > "$scala"
cat >> "$scala" <<SPARK_SCALA
Iru5SparkCommitInterop.checked("SPARK_VERSIONED_REFRESHED_OK") {
  def checkPublished(view: String, expected: Vector[Long], overwritten: Boolean): Unit = {
    val table = Iru5SparkCommitInterop.table(spark, view)
    val head = table.currentSnapshot()
    val parent = table.snapshot(head.parentId().longValue())
    require(head.summary().containsKey("novarocks.doc.v2.record.novarocks.mv~publication") &&
      head.summary().containsKey("refresh-state"), "Missing native publication pair")
    if (overwritten) {
      require(head.operation() == "append" && parent.operation() == "delete" &&
        parent.summary().containsKey("novarocks.mv.full-refresh-stage.v1"),
        "An unattributed append or a requested full refresh requires complete replacement")
    } else {
      require(parent.operation() == "replace", "Expected incremental publication on the compacted head")
    }
    val rows = spark.sql(s"SELECT k FROM \$view ORDER BY k").collect().map(_.getLong(0)).toVector
    require(rows == expected, "Physical S differs from the expected source bag")
  }
  checkPublished("ice_rest_mv.${case_db}.$equivalent", Vector(20L, 30L), false)
  checkPublished("ice_rest_mv.${case_db}.$changed", Vector(20L, 40L), true)
  checkPublished("ice_rest_mv.${case_db}.$missing", Vector(40L), true)
  val rows = spark.sql("SELECT k FROM ice_rest_mv.${case_db}.$storage ORDER BY k")
    .collect().map(_.getLong(0)).toVector
  require(rows == Vector(60L, 61L), "Refresh must publish the current source bag")
}
SPARK_SCALA
"$workspace/docker/iceberg-rest/spark-shell.sh" "$scala" > "$out/versioned-refreshed.log" 2>&1 || {
  cat "$out/versioned-refreshed.log"
  exit 1
}
tr '\r' '\n' < "$out/versioned-refreshed.log" | grep -Fx SPARK_VERSIONED_REFRESHED_OK || {
  cat "$out/versioned-refreshed.log"
  exit 1
}

-- query 35
-- @skip_result_check=true
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW ice_rest_mv.${case_db}.versioned_mv;

-- query 36
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS ice_rest_mv.${case_db}.versioned_mv;
DROP MATERIALIZED VIEW IF EXISTS ice_rest_mv.${case_db}.missing_mv;
DROP MATERIALIZED VIEW IF EXISTS ice_rest_mv.${case_db}.changed_mv;
DROP MATERIALIZED VIEW IF EXISTS ice_rest_mv.${case_db}.equivalent_mv;
DROP TABLE IF EXISTS ice_rest_mv.${case_db}.recovery_source;
DROP SCHEMA IF EXISTS ice_rest_mv.${case_db};
