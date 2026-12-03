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
CREATE TABLE rwm13_base_${uuid0} (p BIGINT NOT NULL, id BIGINT) WITH (format_version = 3);
INSERT INTO rwm13_base_${uuid0} VALUES ROW(1, 1), ROW(2, 2), ROW(3, 3);
INSERT INTO rwm13_base_${uuid0} VALUES ROW(1, 4), ROW(2, 5), ROW(3, 6);
INSERT INTO rwm13_base_${uuid0} VALUES ROW(1, 7), ROW(2, 8), ROW(3, 9);
CREATE MATERIALIZED VIEW rwm13_mv_${uuid0}
WITH (partitioning = ARRAY['p'])
AS SELECT p, id FROM rwm13_base_${uuid0};
REFRESH MATERIALIZED VIEW rwm13_mv_${uuid0};

-- query 2
SELECT p, count(*) AS n, sum(id) AS id_sum FROM rwm13_mv_${uuid0}
GROUP BY p ORDER BY p;

-- query 3
-- @result_contains=AFFINITY_DATA_FILE_COUNT_OK
shell: set -eu
target="$(python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_uri}' '${case_db}' 'rwm13_mv_${uuid0}')"
curl --silent --show-error --fail "$target" | python3 -c '
import json, sys
m = json.load(sys.stdin)["metadata"]
current = next(s for s in m["snapshots"] if s["snapshot-id"] == m["current-snapshot-id"])
assert int(current["summary"]["total-data-files"]) == 3, current["summary"]
print("AFFINITY_DATA_FILE_COUNT_OK")
'

-- query 4
-- @result_contains=AFFINITY_PARTITION_COUNT_OK
shell: set -eu
script="$(mktemp "${TMPDIR:-/tmp}/novarocks-partition-affinity-XXXXXX.scala")"
trap 'rm -f "$script"' EXIT
storage="$(python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_uri}' '${case_db}' 'rwm13_mv_${uuid0}' --name)"
snapshot="$(curl --silent --show-error --fail "${iceberg_rest_uri}/v1/namespaces/${case_db}/tables/$storage" | python3 -c 'import json, sys; print(json.load(sys.stdin)["metadata"]["current-snapshot-id"])')"
sed "s/__RESULT_NAME__/$storage/;s/__RESULT_SNAPSHOT__/$snapshot/" > "$script" <<'SCALA'
try {
  import org.apache.iceberg.spark.Spark3Util
  val table = Spark3Util.loadIcebergTable(spark, "ice_rest.${case_db}.__RESULT_NAME__")
  val snapshot = table.snapshot(__RESULT_SNAPSHOT__L)
  require(snapshot != null)
  require(snapshot.parentId() == null ||
    Option(table.snapshot(snapshot.parentId()).summary().get("total-data-files")).forall(_ == "0"))
  val files = table.newScan().useSnapshot(snapshot.snapshotId()).planFiles()
  val partitions = scala.collection.mutable.ArrayBuffer.empty[Long]
  try {
    val tasks = files.iterator()
    while (tasks.hasNext) {
      partitions += tasks.next().file().partition().get(0, classOf[java.lang.Long]).longValue()
    }
  } finally files.close()
  require(partitions.sorted == Seq(1L, 2L, 3L), partitions.toString)
  println("AFFINITY_PARTITION_COUNT_OK")
} catch { case t: Throwable => t.printStackTrace(); System.exit(1) }
SCALA
status=0
spark="$("${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-shell.sh" "$script" 2>&1)" || status=$?
test "$status" = 0 || { printf '%s\n' "$spark" >&2; exit "$status"; }
printf '%s\n' "$spark" | grep -Fx AFFINITY_PARTITION_COUNT_OK

-- query 5
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS rwm13_mv_${uuid0};
DROP TABLE IF EXISTS rwm13_base_${uuid0} ;
