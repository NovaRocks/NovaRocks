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
CREATE MATERIALIZED VIEW join_agg_mv_${uuid0} GRACE PERIOD INTERVAL '0' SECOND AS SELECT d.region, COUNT(*) AS c, SUM(f.amount) AS s
FROM fact AS f
JOIN dim AS d ON f.dim_id = d.id
GROUP BY d.region;

-- query 2
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW join_agg_mv_${uuid0};

-- query 3
SELECT region, c, s FROM join_agg_mv_${uuid0} ORDER BY region;

-- query 4
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
table_tool="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py"
python3 "$table_tool" '${iceberg_rest_uri}' 'ns_${uuid0}' 'dim' rename-column region area

-- query 5
-- @skip_result_check=true
INSERT INTO dim VALUES ROW(30, 'north');
INSERT INTO fact VALUES ROW(4, 30, 7);

-- query 6
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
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
-- The view cannot be read, so give its exact storage metadata a fixed table name.
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
target="$(python3 "$workspace/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_uri}' 'ns_${uuid0}' 'join_agg_mv_${uuid0}')"
storage="${target##*/}"
curl --silent --show-error --max-time 15 --fail "$target" | python3 -c '
import json
import sys

metadata = json.load(sys.stdin)["metadata"]
record = "novarocks.doc.v2.record.novarocks.mv~publication"
snapshot = metadata["current-snapshot-id"]
assert isinstance(snapshot, int) and snapshot > 0
assert metadata["refs"]["main"]["snapshot-id"] == snapshot
(current,) = [snap for snap in metadata["snapshots"] if snap["snapshot-id"] == snapshot]
assert [snap for snap in metadata["snapshots"] if record in snap["summary"]] == [current]
assert current["summary"][record].startswith("2.")
'
python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' 'ns_${uuid0}' "$storage" register retained_${uuid0}

-- query 10
-- The original rows remain in the storage.
SELECT region, c, s FROM ice_rest.ns_${uuid0}.retained_${uuid0} ORDER BY region;

-- query 11
-- @cleanup=true
-- @skip_result_check=true
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' 'ns_${uuid0}' retained_${uuid0} drop --if-exists

-- query 12
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW join_agg_mv_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.fact ;
DROP TABLE ice_rest.ns_${uuid0}.dim ;
DROP SCHEMA ice_rest.ns_${uuid0};
