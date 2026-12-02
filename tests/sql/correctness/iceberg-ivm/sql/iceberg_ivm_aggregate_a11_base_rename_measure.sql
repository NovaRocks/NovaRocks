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
-- @tags=mv,iceberg,ivm,a11,aggregate,base_rename
-- The stale definition cannot be read by name. The original S publication and its rows remain.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.orders (
  region VARCHAR,
  amount BIGINT
) WITH (format_version = 3);
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES
  ROW('east', 10),
  ROW('east', 20),
  ROW('west', 5);
USE ice_rest.ns_${uuid0};
CREATE MATERIALIZED VIEW agg_mv_${uuid0} AS SELECT region, COUNT(amount) AS c_amount, SUM(amount) AS s
FROM orders
GROUP BY region;

-- query 2
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW agg_mv_${uuid0};

-- query 3
SELECT region, c_amount, s FROM agg_mv_${uuid0} ORDER BY region;

-- query 4
-- @result_contains=SPARK_SQL_OK
shell: set -eu
tmp_sql="$(mktemp "${TMPDIR:-/tmp}/novarocks-a11-agg-measure-XXXXXX.sql")"
trap 'rm -f "$tmp_sql"' EXIT
cat > "$tmp_sql" <<'SPARK_SQL'
ALTER TABLE ice_rest.ns_${uuid0}.orders RENAME COLUMN amount TO gross_amount;
SPARK_SQL
"${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-sql.sh" "$tmp_sql"
printf 'SPARK_SQL_OK\n'

-- query 5
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES ROW('east', 30), ROW('north', 7);

-- query 6
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
REFRESH MATERIALIZED VIEW agg_mv_${uuid0};

-- query 7
-- @expect_trino_error=INVALID_VIEW,USER_ERROR
-- @expect_error=Column 'amount' cannot be resolved.
SELECT region, c_amount, s FROM agg_mv_${uuid0} ORDER BY region;

-- query 8
SELECT region, COUNT(gross_amount) AS c_amount, SUM(gross_amount) AS s
FROM orders
GROUP BY region
ORDER BY region;

-- query 9
-- @result_contains=MV_ORIGINAL_AGGREGATE_STORAGE_RETAINED
shell: set -eu
probe="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_view_storage.py"
target="$(python3 "$probe" '${iceberg_rest_uri}' 'ns_${uuid0}' 'agg_mv_${uuid0}')"
storage="${target##*/}"
curl --silent --show-error --max-time 15 --fail "$target" | python3 -c '
import json
import sys

metadata = json.load(sys.stdin)["metadata"]
record = "novarocks.doc.v2.record.novarocks.mv~publication"
(current,) = [snap for snap in metadata["snapshots"] if snap["snapshot-id"] == metadata["current-snapshot-id"]]
assert [snap for snap in metadata["snapshots"] if record in snap["summary"]] == [current]
assert current["summary"][record].startswith("2.")
'
script="$(mktemp "${TMPDIR:-/tmp}/novarocks-a11-retained-XXXXXX.scala")"
trap 'rm -f "$script"' EXIT
cat > "$script" <<SPARK_SCALA
try {
  val rows = spark.sql("SELECT region, c_amount, s FROM ice_rest.ns_${uuid0}.$storage ORDER BY region")
    .collect().toVector.map(row => (row.getString(0), row.getLong(1), row.getLong(2)))
  require(rows == Vector(("east", 2L, 30L), ("west", 1L, 5L)), rows.toString)
  println("MV_ORIGINAL_AGGREGATE_STORAGE_RETAINED")
} catch {
  case error: Throwable => error.printStackTrace(); System.exit(1)
}
SPARK_SCALA
"${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-shell.sh" "$script"

-- query 10
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW agg_mv_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.orders ;
DROP SCHEMA ice_rest.ns_${uuid0};
