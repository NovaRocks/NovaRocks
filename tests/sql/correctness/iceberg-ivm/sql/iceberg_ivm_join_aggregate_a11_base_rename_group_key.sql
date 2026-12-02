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
-- @tags=mv,iceberg,ivm,a11,join,aggregate,base_rename
-- A referenced rename makes the original definition stale and preserves the published bag.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.fact (
  id BIGINT NOT NULL,
  dim_id BIGINT,
  amount BIGINT
) WITH (format_version = 3);
CREATE TABLE ice_rest.ns_${uuid0}.dim (
  id BIGINT NOT NULL,
  region VARCHAR
) WITH (format_version = 3);
USE ice_rest.ns_${uuid0};
INSERT INTO dim VALUES ROW(10, 'east'), ROW(20, 'west');
INSERT INTO fact VALUES ROW(1, 10, 100), ROW(2, 10, 200), ROW(3, 20, 50);
CREATE MATERIALIZED VIEW join_agg_mv_${uuid0} AS SELECT d.region, COUNT(*) AS c, SUM(f.amount) AS s
FROM fact AS f
JOIN dim AS d ON f.dim_id = d.id
GROUP BY d.region;

-- query 2
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW join_agg_mv_${uuid0};

-- query 3
SELECT region, c, s FROM join_agg_mv_${uuid0} ORDER BY region;

-- query 4
-- @result_contains=SPARK_SQL_OK
shell: set -eu
tmp_sql="$(mktemp "${TMPDIR:-/tmp}/novarocks-a11-join-group-XXXXXX.sql")"
trap 'rm -f "$tmp_sql"' EXIT
cat > "$tmp_sql" <<'SPARK_SQL'
ALTER TABLE ice_rest.ns_${uuid0}.dim RENAME COLUMN region TO area;
SPARK_SQL
"${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-sql.sh" "$tmp_sql"
printf 'SPARK_SQL_OK\n'

-- query 5
-- @skip_result_check=true
INSERT INTO dim VALUES ROW(30, 'north');
INSERT INTO fact VALUES ROW(4, 30, 7);

-- query 6
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
REFRESH MATERIALIZED VIEW join_agg_mv_${uuid0};

-- query 7
-- Resolving d.region reports its qualifier in the stored-view error.
-- @expect_sql_code=sql.analyze.invalid_view
-- @expect_error=Column 'd' cannot be resolved.
SELECT region, c, s FROM join_agg_mv_${uuid0} ORDER BY region;

-- query 8
SELECT d.area AS region, COUNT(*) AS c, SUM(f.amount) AS s
FROM fact AS f
JOIN dim AS d ON f.dim_id = d.id
GROUP BY d.area
ORDER BY d.area;

-- query 9
-- @result_contains=MV_ORIGINAL_JOIN_AGGREGATE_STORAGE_RETAINED
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
target="$(python3 "$workspace/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_uri}' 'ns_${uuid0}' 'join_agg_mv_${uuid0}')"
storage="${target##*/}"
identity="$(curl --silent --show-error --max-time 15 --fail "$target" | python3 -c '
import json
import sys
from uuid import UUID

metadata = json.load(sys.stdin)["metadata"]
record = "novarocks.doc.v2.record.novarocks.mv~publication"
snapshot = metadata["current-snapshot-id"]
assert isinstance(snapshot, int) and snapshot > 0
assert metadata["refs"]["main"]["snapshot-id"] == snapshot
(current,) = [snap for snap in metadata["snapshots"] if snap["snapshot-id"] == snapshot]
assert [snap for snap in metadata["snapshots"] if record in snap["summary"]] == [current]
assert current["summary"][record].startswith("2.")
print(UUID(metadata["table-uuid"]), snapshot)
')"
table_uuid="${identity%% *}"
snapshot="${identity#* }"
script="$(mktemp "${TMPDIR:-/tmp}/novarocks-a11-join-retained-XXXXXX.scala")"
trap 'rm -f "$script"' EXIT
cat > "$script" <<SPARK_SCALA
try {
  import org.apache.iceberg.spark.Spark3Util
  val name = "ice_rest_mv.ns_${uuid0}.$storage"
  val table = Spark3Util.loadIcebergTable(spark, name)
  require(table.uuid().toString == "$table_uuid" && table.currentSnapshot().snapshotId().toString == "$snapshot")
  val rows = spark.read.format("iceberg").option("snapshot-id", "$snapshot").load(name)
    .select("region", "c", "s").collect().toVector.map { row =>
      require(!row.isNullAt(0) && !row.isNullAt(1) && !row.isNullAt(2))
      (row.getString(0), row.getLong(1), row.getLong(2))
    }.sortBy(_._1)
  require(rows == Vector(("east", 2L, 300L), ("west", 1L, 50L)), rows.toString)
  println("MV_ORIGINAL_JOIN_AGGREGATE_STORAGE_RETAINED")
} catch {
  case error: Throwable => error.printStackTrace(); System.exit(1)
}
SPARK_SCALA
"$workspace/docker/iceberg-rest/spark-shell.sh" "$script"

-- query 10
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW join_agg_mv_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.fact ;
DROP TABLE ice_rest.ns_${uuid0}.dim ;
DROP SCHEMA ice_rest.ns_${uuid0};
