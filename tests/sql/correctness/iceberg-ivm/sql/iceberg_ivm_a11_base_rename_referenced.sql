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
-- @tags=mv,iceberg,ivm,a11,base_rename,projection,filter
-- An invalid original definition is stale on refresh and invalid on direct read. The original storage remains.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_a11_rename_${uuid0};
CREATE TABLE ice_rest.ns_a11_rename_${uuid0}.base_${uuid0} (
  id INT NOT NULL,
  region VARCHAR,
  amount BIGINT
) WITH (format_version = 3);
INSERT INTO ice_rest.ns_a11_rename_${uuid0}.base_${uuid0} VALUES
  ROW(1, 'US', 100),
  ROW(2, 'EU', 50),
  ROW(3, 'US', 200);

-- query 2
-- @skip_result_check=true
USE ice_rest.ns_a11_rename_${uuid0};
CREATE MATERIALIZED VIEW mv_${uuid0} AS SELECT id, region, amount FROM base_${uuid0} WHERE region = 'US';

-- query 3
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW mv_${uuid0};

-- query 4
-- Initial MV state: US rows only.
SELECT id, region, amount FROM mv_${uuid0} ORDER BY id;

-- query 5
-- Spark: rename base column `region` -> `area` (same field id).
-- The INSERT is done by NovaRocks in query 6 so that first_row_id is set
-- correctly for row-lineage tracking (Spark 1.8.x does not write first_row_id).
-- @result_contains=SPARK_SQL_OK
shell: set -eu
tmp_sql="$(mktemp "${TMPDIR:-/tmp}/novarocks-a11-rename-XXXXXX.sql")"
trap 'rm -f "$tmp_sql"' EXIT
cat > "$tmp_sql" <<'SPARK_SQL'
ALTER TABLE ice_rest.ns_a11_rename_${uuid0}.base_${uuid0} RENAME COLUMN region TO area;
SPARK_SQL
"${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-sql.sh" "$tmp_sql"
printf 'SPARK_SQL_OK\n'

-- query 6
-- NovaRocks INSERT using positional syntax (column order: id, area, amount after rename).
-- Positional insert bypasses the session-cached column name check and lets the
-- sink reload the schema from the REST catalog.
-- @skip_result_check=true
INSERT INTO ice_rest.ns_a11_rename_${uuid0}.base_${uuid0} VALUES ROW(4, 'US', 300);

-- query 7
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
REFRESH MATERIALIZED VIEW mv_${uuid0};

-- query 8
-- @expect_sql_code=sql.analyze.invalid_view
-- @expect_error=Column 'region' cannot be resolved.
SELECT id, region, amount FROM mv_${uuid0} ORDER BY id;

-- query 9
-- @result_contains=MV_ORIGINAL_PROJECTION_STORAGE_RETAINED
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
target="$(python3 "$workspace/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_uri}' 'ns_a11_rename_${uuid0}' 'mv_${uuid0}')"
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
script="$(mktemp "${TMPDIR:-/tmp}/novarocks-a11-retained-XXXXXX.scala")"
trap 'rm -f "$script"' EXIT
cat > "$script" <<SPARK_SCALA
try {
  import org.apache.iceberg.spark.Spark3Util
  val name = "ice_rest_mv.ns_a11_rename_${uuid0}.$storage"
  val table = Spark3Util.loadIcebergTable(spark, name)
  require(table.uuid().toString == "$table_uuid" && table.currentSnapshot().snapshotId().toString == "$snapshot")
  val rows = spark.read.format("iceberg").option("snapshot-id", "$snapshot").load(name)
    .select("id", "region", "amount").collect().toVector.map { row =>
      require(!row.isNullAt(0) && !row.isNullAt(1) && !row.isNullAt(2))
      (row.getInt(0), row.getString(1), row.getLong(2))
    }.sortBy(_._1)
  require(rows == Vector((1, "US", 100L), (3, "US", 200L)), rows.toString)
  println("MV_ORIGINAL_PROJECTION_STORAGE_RETAINED")
} catch {
  case error: Throwable => error.printStackTrace(); System.exit(1)
}
SPARK_SCALA
"$workspace/docker/iceberg-rest/spark-shell.sh" "$script"

-- query 10
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW mv_${uuid0};
DROP TABLE ice_rest.ns_a11_rename_${uuid0}.base_${uuid0} ;
DROP SCHEMA ice_rest.ns_a11_rename_${uuid0};
