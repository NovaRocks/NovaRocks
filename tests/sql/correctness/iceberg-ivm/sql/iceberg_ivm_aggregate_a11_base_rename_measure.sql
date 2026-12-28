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
CREATE MATERIALIZED VIEW agg_mv_${uuid0} GRACE PERIOD INTERVAL '0' SECOND AS SELECT region, COUNT(amount) AS c_amount, SUM(amount) AS s
FROM orders
GROUP BY region;

-- query 2
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW agg_mv_${uuid0};

-- query 3
SELECT region, c_amount, s FROM agg_mv_${uuid0} ORDER BY region;

-- query 4
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
table_tool="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py"
python3 "$table_tool" '${iceberg_rest_uri}' 'ns_${uuid0}' 'orders' rename-column amount gross_amount

-- query 5
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES ROW('east', 30), ROW('north', 7);

-- query 6
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
REFRESH MATERIALIZED VIEW agg_mv_${uuid0};

-- query 7
-- @expect_sql_code=sql.analyze.invalid_view
-- @expect_error=Column 'amount' cannot be resolved.
SELECT region, c_amount, s FROM agg_mv_${uuid0} ORDER BY region;

-- query 8
SELECT region, COUNT(gross_amount) AS c_amount, SUM(gross_amount) AS s
FROM orders
GROUP BY region
ORDER BY region;

-- query 9
-- The view cannot be read, so give its exact storage metadata a fixed table name.
-- @result_contains=ICEBERG_TABLE_CHANGED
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
python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' 'ns_${uuid0}' "$storage" register retained_${uuid0}

-- query 10
-- The original rows remain in the storage.
SELECT region, c_amount, s FROM ice_rest.ns_${uuid0}.retained_${uuid0} ORDER BY region;

-- query 11
-- @cleanup=true
-- @skip_result_check=true
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' 'ns_${uuid0}' retained_${uuid0} drop --if-exists

-- query 12
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW agg_mv_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.orders ;
DROP SCHEMA ice_rest.ns_${uuid0};
