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
CREATE MATERIALIZED VIEW pending_equivalent_mv AS SELECT k FROM recovery_source WHERE visible;
REFRESH MATERIALIZED VIEW pending_equivalent_mv;
DELETE FROM recovery_source WHERE rid = 1;
INSERT INTO recovery_source VALUES ROW(3, 30, true, 'next');

-- query 2
-- @retry_count=1
-- @query_lifecycle_fault=mv-content-target-enumeration-close,0
-- @expect_error=MV refresh did not prove complete scan enumeration and delivery
REFRESH MATERIALIZED VIEW pending_equivalent_mv;

-- query 3
-- @skip_result_check=true
-- @result_contains=SPARK_PENDING_REPLACE_OK
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
out="$workspace/logs/sql-mv-content-interop/${uuid0}"
mkdir -p "$out"
storage="$(python3 "$workspace/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_mv_uri}' '${case_db}' 'pending_equivalent_mv' --name)"
scala="$out/rewrite-pending-target.scala"
cat "$workspace/tests/sql/fixtures/iru5-commit-interop/SparkCommitInterop.scala" > "$scala"
cat >> "$scala" <<SPARK_SCALA
Iru5SparkCommitInterop.checked("SPARK_PENDING_REPLACE_OK") {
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
"$workspace/docker/iceberg-rest/spark-shell.sh" "$scala" > "$out/rewrite-pending-target.log" 2>&1 || {
  cat "$out/rewrite-pending-target.log"
  exit 1
}
tr '\r' '\n' < "$out/rewrite-pending-target.log" | grep -Fx SPARK_PENDING_REPLACE_OK || {
  cat "$out/rewrite-pending-target.log"
  exit 1
}

-- query 4
-- @skip_result_check=true
-- @result_contains=MV refresh: StrictRecovery
EXPLAIN REFRESH MATERIALIZED VIEW pending_equivalent_mv;

-- query 5
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW pending_equivalent_mv;

-- query 6
-- @imv_equivalence_check=pending_equivalent_mv
SELECT k FROM pending_equivalent_mv ORDER BY k;

-- query 7
-- @skip_result_check=true
CREATE MATERIALIZED VIEW pending_changed_mv AS SELECT k FROM recovery_source WHERE visible;
REFRESH MATERIALIZED VIEW pending_changed_mv;
DELETE FROM recovery_source WHERE rid = 3;
INSERT INTO recovery_source VALUES ROW(4, 40, true, 'replacement');

-- query 8
-- @retry_count=1
-- @query_lifecycle_fault=mv-content-target-enumeration-close,0
-- @expect_error=MV refresh did not prove complete scan enumeration and delivery
REFRESH MATERIALIZED VIEW pending_changed_mv;

-- query 9
-- @skip_result_check=true
-- @result_contains=SPARK_PENDING_APPEND_OK
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
out="$workspace/logs/sql-mv-content-interop/${uuid0}"
mkdir -p "$out"
storage="$(python3 "$workspace/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_mv_uri}' '${case_db}' 'pending_changed_mv' --name)"
scala="$out/append-pending-target.scala"
cat "$workspace/tests/sql/fixtures/iru5-commit-interop/SparkCommitInterop.scala" > "$scala"
cat >> "$scala" <<SPARK_SCALA
Iru5SparkCommitInterop.checked("SPARK_PENDING_APPEND_OK") {
  val target = "ice_rest_mv.${case_db}.$storage"
  val before = Iru5SparkCommitInterop.table(spark, target).currentSnapshot().snapshotId()
  spark.sql(s"INSERT INTO \$target VALUES (999)")
  val after = Iru5SparkCommitInterop.table(spark, target).currentSnapshot()
  require(after.snapshotId() != before && after.operation() == "append", "Expected an actual Spark external append")
  val rows = spark.sql(s"SELECT k FROM \$target ORDER BY k").collect().map(_.getLong(0)).toVector
  require(rows == Vector(20L, 30L, 999L), "Expected the original S rows plus the external append")
}
SPARK_SCALA
"$workspace/docker/iceberg-rest/spark-shell.sh" "$scala" > "$out/append-pending-target.log" 2>&1 || {
  cat "$out/append-pending-target.log"
  exit 1
}
tr '\r' '\n' < "$out/append-pending-target.log" | grep -Fx SPARK_PENDING_APPEND_OK || {
  cat "$out/append-pending-target.log"
  exit 1
}

-- query 10
-- @expect_error=explicit rebuild is required
REFRESH MATERIALIZED VIEW pending_changed_mv;

-- query 11
-- @skip_result_check=true
CREATE MATERIALIZED VIEW retired_mv AS SELECT k FROM recovery_source WHERE visible;
REFRESH MATERIALIZED VIEW retired_mv;
DELETE FROM recovery_source WHERE rid = 2;
INSERT INTO recovery_source VALUES ROW(5, 50, true, 'lost');

-- query 12
-- @skip_result_check=true
-- @query_lifecycle_fault=mv-content-apply-drop-insert,0
-- @query_lifecycle_fault=mv-content-apply-drop-insert,1
-- @query_lifecycle_fault=mv-content-apply-drop-insert,2
-- @be_log_contains=NOVAROCKS_MV_CONTENT_APPLY_INSERT_DROPPED
REFRESH MATERIALIZED VIEW retired_mv;

-- query 13
-- @skip_result_check=true
DELETE FROM recovery_source WHERE rid = 5;

-- query 14
-- @expect_error=MV delete verification failed and the target requires an explicit rebuild
REFRESH MATERIALIZED VIEW retired_mv;

-- query 15
-- @skip_result_check=true
-- @result_contains=SPARK_RETIRED_REPLACE_OK
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
out="$workspace/logs/sql-mv-content-interop/${uuid0}"
mkdir -p "$out"
storage="$(python3 "$workspace/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_mv_uri}' '${case_db}' 'retired_mv' --name)"
scala="$out/rewrite-retired-target.scala"
cat "$workspace/tests/sql/fixtures/iru5-commit-interop/SparkCommitInterop.scala" > "$scala"
cat >> "$scala" <<SPARK_SCALA
Iru5SparkCommitInterop.checked("SPARK_RETIRED_REPLACE_OK") {
  val target = "ice_rest_mv.${case_db}.$storage"
  val before = Iru5SparkCommitInterop.table(spark, target).currentSnapshot().snapshotId()
  spark.sql("CALL ice_rest_mv.system.rewrite_data_files(table => '${case_db}.$storage', options => map('rewrite-all', 'true'))").collect()
  val after = Iru5SparkCommitInterop.table(spark, target).currentSnapshot()
  require(after.snapshotId() != before && after.operation() == "replace", "Expected an actual Spark rewrite of retired storage")
  val rows = spark.sql(s"SELECT k FROM \$target ORDER BY k").collect().map(_.getLong(0)).toVector
  require(rows == Vector(40L), "Maintenance must preserve the retired target's visible bag")
}
SPARK_SCALA
"$workspace/docker/iceberg-rest/spark-shell.sh" "$scala" > "$out/rewrite-retired-target.log" 2>&1 || {
  cat "$out/rewrite-retired-target.log"
  exit 1
}
tr '\r' '\n' < "$out/rewrite-retired-target.log" | grep -Fx SPARK_RETIRED_REPLACE_OK || {
  cat "$out/rewrite-retired-target.log"
  exit 1
}

-- query 16
-- @expect_error=requires an explicit rebuild
REFRESH MATERIALIZED VIEW retired_mv;

-- query 17
-- @skip_result_check=true
INSERT INTO recovery_source VALUES ROW(60, 60, true, 'versioned baseline');
CREATE MATERIALIZED VIEW pending_versioned_mv AS SELECT k FROM recovery_source WHERE visible;
REFRESH MATERIALIZED VIEW pending_versioned_mv;

-- query 18
-- @skip_result_check=true
-- @result_contains=SPARK_PENDING_VERSIONED_BASELINE_OK
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
out="$workspace/logs/sql-mv-content-interop/${uuid0}"
mkdir -p "$out"
storage="$(python3 "$workspace/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_mv_uri}' '${case_db}' 'pending_versioned_mv' --name)"
curl --silent --show-error --fail \
  '${iceberg_rest_mv_uri}/v1/namespaces/${case_db}/tables/recovery_source' \
  > "$out/versioned-source-from.json"
scala="$out/rewrite-versioned-baseline.scala"
cat "$workspace/tests/sql/fixtures/iru5-commit-interop/SparkCommitInterop.scala" > "$scala"
cat >> "$scala" <<SPARK_SCALA
Iru5SparkCommitInterop.checked("SPARK_PENDING_VERSIONED_BASELINE_OK") {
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
tr '\r' '\n' < "$out/rewrite-versioned-baseline.log" | grep -Fx SPARK_PENDING_VERSIONED_BASELINE_OK || {
  cat "$out/rewrite-versioned-baseline.log"
  exit 1
}

-- query 19
-- @skip_result_check=true
DELETE FROM recovery_source WHERE rid = 4;
INSERT INTO recovery_source VALUES ROW(61, 61, true, 'versioned replacement');

-- query 20
-- @retry_count=1
-- @query_lifecycle_fault=mv-content-target-enumeration-close,0
-- @expect_error=MV refresh did not prove complete scan enumeration and delivery
REFRESH MATERIALIZED VIEW pending_versioned_mv;

-- query 21
-- @skip_result_check=true
-- @result_contains=PENDING_VERSIONED_BASELINE_CAPTURED
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
out="$workspace/logs/sql-mv-content-interop/${uuid0}"
table="$(python3 "$workspace/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_mv_uri}' '${case_db}' 'pending_versioned_mv')"
view='${iceberg_rest_mv_uri}/v1/namespaces/${case_db}/views/pending_versioned_mv'
curl --silent --show-error --fail "$table" > "$out/versioned-s-pending.json"
curl --silent --show-error --fail "$view" > "$out/versioned-v-original.json"
curl --silent --show-error --fail \
  '${iceberg_rest_mv_uri}/v1/namespaces/${case_db}/tables/recovery_source' \
  > "$out/versioned-source-to.json"
python3 - "$out" <<'PY'
import base64
import json
import pathlib
import sys
import uuid


def protobuf_fields(data):
    offset = 0
    result = {}

    def varint():
        nonlocal offset
        value = 0
        for shift in range(0, 70, 7):
            byte = data[offset]
            offset += 1
            value |= (byte & 127) << shift
            if byte < 128:
                return value
        raise ValueError("Invalid protobuf varint")

    while offset < len(data):
        tag = varint()
        number, wire = tag >> 3, tag & 7
        if wire == 0:
            value = varint()
        else:
            assert wire == 2, tag
            size = varint()
            value = data[offset:offset + size]
            assert len(value) == size, tag
            offset += size
        result.setdefault(number, []).append(value)
    return result


def signed(value):
    return (value >> 1) ^ -(value & 1)

def iceberg_snapshot_fact(snapshot_id):
    provider, fact_format = b"iceberg", b"connector-snapshot-id"
    value = b"\x01" + snapshot_id.to_bytes(8, "big", signed=True)
    return (b"NRMVFCT1" + len(provider).to_bytes(2, "big") + provider
            + len(fact_format).to_bytes(2, "big") + fact_format
            + b"\x00\x01" + len(value).to_bytes(2, "big") + value)


out = pathlib.Path(sys.argv[1])


def metadata(name):
    return json.loads((out / f"versioned-{name}.json").read_text(encoding="utf-8"))["metadata"]


storage, view = metadata("s-pending"), metadata("v-original")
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
pending = [json.loads(value) for name, value in storage["properties"].items()
           if name.startswith("novarocks.doc.v2.mark.novarocks.mv~pending~")]
assert len(pending) == 1 and pending[0]["format"]["version"] == 2, pending
payload = pending[0]["content"]
marker = protobuf_fields(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
assert marker[1] == [2]
evidence = protobuf_fields(marker[4][0])
assert evidence[4] == [uuid.UUID(storage["table-uuid"]).bytes]
assert list(map(signed, evidence[5])) == [replacement["snapshot-id"]]
assert list(map(signed, evidence[8])) == [carrier["snapshot-id"]]
assert len(evidence[9]) == 1 and len(evidence[9][0]) == 32
assert evidence[10] == [uuid.UUID(view["view-uuid"]).bytes]
assert list(map(signed, evidence[11])) == [view["current-version-id"]]
assert evidence[12][0] >= refresh_state["refresh-start-timestamp-ms"]
assert len(evidence[3]) == 1
window = protobuf_fields(evidence[3][0])
assert window[1] == [0]
assert source_from["table-uuid"] == source_to["table-uuid"]
assert source_from["current-snapshot-id"] != source_to["current-snapshot-id"]
assert window[2] == [iceberg_snapshot_fact(source_from["current-snapshot-id"])]
assert window[3] == [iceberg_snapshot_fact(source_to["current-snapshot-id"])]
print("PENDING_VERSIONED_BASELINE_CAPTURED")
PY

-- query 22
-- @skip_result_check=true
-- @kill_fe_after_step=true
COMMENT ON COLUMN ice_rest_mv.${case_db}.pending_versioned_mv.k IS 'version advanced while Pending';

-- query 23
-- @skip_result_check=true
-- @result_contains=PENDING_VERSIONED_COLD_BASELINE_CAPTURED
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
out="$workspace/logs/sql-mv-content-interop/${uuid0}"
table="$(python3 "$workspace/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_mv_uri}' '${case_db}' 'pending_versioned_mv')"
view='${iceberg_rest_mv_uri}/v1/namespaces/${case_db}/views/pending_versioned_mv'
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
assert json.loads((out / "versioned-s-pending.json").read_text()) == json.loads(
    (out / "versioned-s-cold.json").read_text()), "COMMENT or restart changed Pending S"
print("PENDING_VERSIONED_COLD_BASELINE_CAPTURED")
PY

-- query 24
-- @retry_count=1
-- @expect_error=MV strict recovery cannot replay the original view version and requires an explicit rebuild
REFRESH MATERIALIZED VIEW ice_rest_mv.${case_db}.pending_versioned_mv;

-- query 25
-- @skip_result_check=true
-- @result_contains=PENDING_VERSIONED_RETRY_LEFT_LAKE_UNCHANGED
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
out="$workspace/logs/sql-mv-content-interop/${uuid0}"
table="$(python3 "$workspace/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_mv_uri}' '${case_db}' 'pending_versioned_mv')"
view='${iceberg_rest_mv_uri}/v1/namespaces/${case_db}/views/pending_versioned_mv'
curl --silent --show-error --fail "$table" > "$out/versioned-s-rejected.json"
curl --silent --show-error --fail "$view" > "$out/versioned-v-rejected.json"
python3 - "$out" <<'PY'
import json
import pathlib
import sys

out = pathlib.Path(sys.argv[1])
for target in ("v", "s"):
    assert json.loads((out / f"versioned-{target}-cold.json").read_text()) == json.loads(
        (out / f"versioned-{target}-rejected.json").read_text()), f"Cold REFRESH mutated {target.upper()}"
print("PENDING_VERSIONED_RETRY_LEFT_LAKE_UNCHANGED")
PY

-- query 26
-- @skip_result_check=true
ALTER MATERIALIZED VIEW ice_rest_mv.${case_db}.pending_versioned_mv EXECUTE rebuild;

-- query 27
SELECT k FROM ice_rest_mv.${case_db}.pending_versioned_mv ORDER BY k;

-- query 28
-- @skip_result_check=true
-- @result_contains=SPARK_PENDING_VERSIONED_REBUILT_OK
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
out="$workspace/logs/sql-mv-content-interop/${uuid0}"
storage="$(python3 "$workspace/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_mv_uri}' '${case_db}' 'pending_versioned_mv' --name)"
curl --silent --show-error --fail '${iceberg_rest_mv_uri}/v1/namespaces/${case_db}/views/pending_versioned_mv' \
  > "$out/versioned-v-rebuilt.json"
curl --silent --show-error --fail "${iceberg_rest_mv_uri}/v1/namespaces/${case_db}/tables/$storage" \
  > "$out/versioned-s-rebuilt.json"
python3 - "$out" <<'PY'
import json
import pathlib
import sys

out = pathlib.Path(sys.argv[1])


def metadata(name):
    return json.loads((out / f"versioned-{name}.json").read_text(encoding="utf-8"))["metadata"]


cold_storage = metadata("s-cold")
storage = metadata("s-rebuilt")
view = metadata("v-rebuilt")
source = metadata("source-to")
assert view == metadata("v-cold"), "Rebuild changed the public definition"
assert storage["table-uuid"] == cold_storage["table-uuid"]
assert storage["current-snapshot-id"] != cold_storage["current-snapshot-id"]
assert not any(name.startswith("novarocks.doc.v2.mark.novarocks.mv~pending~")
               for name in storage["properties"]), "Rebuild retained the resolved Pending"
current = next(item for item in storage["snapshots"]
               if item["snapshot-id"] == storage["current-snapshot-id"])
assert "novarocks.doc.v2.record.novarocks.mv~publication" in current["summary"]
state = json.loads(current["summary"]["refresh-state"])
assert state["view-version-id"] == view["current-version-id"]
assert len(state["source-states"]) == 1
assert state["source-states"][0]["uuid"] == source["table-uuid"]
assert state["source-states"][0]["snapshot-id"] == source["current-snapshot-id"]
PY
scala="$out/versioned-rebuilt.scala"
cat "$workspace/tests/sql/fixtures/iru5-commit-interop/SparkCommitInterop.scala" > "$scala"
cat >> "$scala" <<SPARK_SCALA
Iru5SparkCommitInterop.checked("SPARK_PENDING_VERSIONED_REBUILT_OK") {
  val rows = spark.sql("SELECT k FROM ice_rest_mv.${case_db}.$storage ORDER BY k")
    .collect().map(_.getLong(0)).toVector
  require(rows == Vector(60L, 61L), "Rebuild must publish the current source bag")
}
SPARK_SCALA
"$workspace/docker/iceberg-rest/spark-shell.sh" "$scala" > "$out/versioned-rebuilt.log" 2>&1 || {
  cat "$out/versioned-rebuilt.log"
  exit 1
}
tr '\r' '\n' < "$out/versioned-rebuilt.log" | grep -Fx SPARK_PENDING_VERSIONED_REBUILT_OK || {
  cat "$out/versioned-rebuilt.log"
  exit 1
}

-- query 29
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS ice_rest_mv.${case_db}.pending_versioned_mv;
DROP MATERIALIZED VIEW IF EXISTS ice_rest_mv.${case_db}.retired_mv;
DROP MATERIALIZED VIEW IF EXISTS ice_rest_mv.${case_db}.pending_changed_mv;
DROP MATERIALIZED VIEW IF EXISTS ice_rest_mv.${case_db}.pending_equivalent_mv;
DROP TABLE IF EXISTS ice_rest_mv.${case_db}.recovery_source;
DROP SCHEMA IF EXISTS ice_rest_mv.${case_db};
