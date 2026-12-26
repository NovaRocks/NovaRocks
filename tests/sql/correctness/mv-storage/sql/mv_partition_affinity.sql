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
parent = [s for s in m["snapshots"] if s["snapshot-id"] == current.get("parent-snapshot-id")]
assert all(s["summary"].get("total-data-files", "0") == "0" for s in parent), parent
print("AFFINITY_DATA_FILE_COUNT_OK")
'

-- query 4
-- Give the private storage table a name that a query can use.
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
fixtures="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures"
storage="$(python3 "$fixtures/mv_view_storage.py" '${iceberg_rest_uri}' '${case_db}' 'rwm13_mv_${uuid0}' --name)"
python3 "$fixtures/iceberg_table.py" '${iceberg_rest_uri}' '${case_db}' "$storage" register affinity_storage

-- query 5
SELECT f."partition".p AS p, count(*) AS files FROM "affinity_storage$files" AS f
WHERE f.content = 0 GROUP BY 1 ORDER BY 1;

-- query 6
-- @cleanup=true
-- @skip_result_check=true
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' '${case_db}' 'affinity_storage' drop --if-exists

-- query 7
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS rwm13_mv_${uuid0};
DROP TABLE IF EXISTS rwm13_base_${uuid0} ;
