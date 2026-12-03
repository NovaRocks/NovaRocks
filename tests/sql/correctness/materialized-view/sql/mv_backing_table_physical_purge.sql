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
-- @tags=mv,iceberg,lake_native,purge
-- Independent Spark FileIO checks both backing tables and a separate control table.

-- query 1
-- @skip_result_check=true
CREATE TABLE purge_control (id BIGINT NOT NULL, grp VARCHAR NOT NULL)
WITH (format_version = 3, gc_enabled = true);
INSERT INTO purge_control VALUES ROW(1, 'east'), ROW(2, 'west');
CREATE MATERIALIZED VIEW purge_mv WITH (gc_enabled = true) AS
SELECT grp, count(*) AS entries FROM purge_control GROUP BY grp;
REFRESH MATERIALIZED VIEW purge_mv;

-- query 2
-- @result_contains=MV_PURGE_FILES_EXIST
shell: set -eu
script="$(mktemp "${TMPDIR:-/tmp}/novarocks-purge-before-XXXXXX.scala")"
trap 'rm -f "$script"' EXIT
paths="${TMPDIR:-/tmp}/novarocks-purge-files-${uuid0}.txt"
: > "$paths"
storage="$(python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_uri}' '${case_db}' purge_mv --name)"
state="$(curl --silent --show-error --fail '${iceberg_rest_uri}/v1/namespaces/${case_db}/tables' | python3 -c '
import json, re, sys
names = [i["name"] for i in json.load(sys.stdin)["identifiers"]]
state = [name for name in names if re.fullmatch(r"__novarocks_mv_state_[0-9a-f]{32}", name)]
assert len(state) == 1
print(state[0])
')"
sed "s/__RESULT_NAME__/$storage/;s/__STATE_NAME__/$state/" > "$script" <<'SCALA'
try {
  import org.apache.iceberg.HasTableOperations
  import org.apache.iceberg.spark.Spark3Util
  val tables = Seq(
    "S" -> "ice_rest.${case_db}.__RESULT_NAME__",
    "T" -> "ice_rest.${case_db}.__STATE_NAME__",
    "control" -> "ice_rest.${case_db}.purge_control"
  ).map { case (label, name) => (label, Spark3Util.loadIcebergTable(spark, name)) }
  val locations = tables.map(_._2.location().stripSuffix("/") + "/")
  require(locations.distinct.size == 3 && !locations.combinations(2).exists {
    case Seq(left, right) => left.startsWith(right) || right.startsWith(left)
    case _ => false
  })
  tables.foreach { case (label, table) =>
    if (label == "T") { table.updateProperties().set("gc.enabled", "true").commit(); table.refresh() }
    require(table.properties().get("gc.enabled") == "true")
    val metadata = table.asInstanceOf[HasTableOperations].operations().current().metadataFileLocation()
    val scan = table.newScan().planFiles()
    val data = try scan.iterator().next().file().location() finally scan.close()
    for ((kind, path) <- Seq("metadata" -> metadata, "data" -> data)) {
      require(path.startsWith(table.location().stripSuffix("/") + "/"))
      require(table.io().newInputFile(path).exists(), path)
      println(s"MV_PURGE_PATH $label $kind $path")
    }
  }
} catch { case t: Throwable => t.printStackTrace(); System.exit(1) }
SCALA
status=0
spark="$("${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-shell.sh" "$script" 2>&1)" || status=$?
test "$status" = 0 || { printf '%s\n' "$spark" >&2; exit "$status"; }
printf '%s\n' "$spark" | awk '$1=="MV_PURGE_PATH" {print $2, $3, $4}' > "$paths"
test "$(wc -l < "$paths" | tr -d ' ')" = 6
printf '%s\n' MV_PURGE_FILES_EXIST

-- query 3
-- @skip_result_check=true
DROP MATERIALIZED VIEW purge_mv;

-- query 4
-- @result_contains=MV_PURGE_FILES_GONE_CONTROL_EXISTS
shell: set -eu
script="$(mktemp "${TMPDIR:-/tmp}/novarocks-purge-after-XXXXXX.scala")"
trap 'rm -f "$script"' EXIT
paths="${TMPDIR:-/tmp}/novarocks-purge-files-${uuid0}.txt"
python3 - "$paths" '${case_db}' > "$script" <<'PYTHON'
import json, sys

with open(sys.argv[1], encoding="utf-8") as file:
    entries = [line.split() for line in file]
assert {(label, kind) for label, kind, _ in entries} == {
    (label, kind) for label in ("S", "T", "control") for kind in ("data", "metadata")
}
table = json.dumps(f"ice_rest.{sys.argv[2]}.purge_control")
print("try {")
print(f"val io = org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark, {table}).io()")
for label, kind, path in entries:
    expected = "true" if label == "control" else "false"
    print(f'require(io.newInputFile({json.dumps(path)}).exists() == {expected}, "{label} {kind} {path}")')
print('println("MV_PURGE_FILES_GONE_CONTROL_EXISTS")')
print("} catch { case t: Throwable => t.printStackTrace(); System.exit(1) }")
PYTHON
status=0
spark="$("${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-shell.sh" "$script" 2>&1)" || status=$?
test "$status" = 0 || { printf '%s\n' "$spark" >&2; exit "$status"; }
printf '%s\n' "$spark" | grep -Fx MV_PURGE_FILES_GONE_CONTROL_EXISTS

-- query 5
SELECT count(*) AS control_rows FROM purge_control;

-- query 6
-- @cleanup=true
-- @skip_result_check=true
shell: rm -f "${TMPDIR:-/tmp}/novarocks-purge-files-${uuid0}.txt"

-- query 7
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS purge_mv;
DROP TABLE IF EXISTS purge_control;
