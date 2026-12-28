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
-- Only a REST commit changes V. Before refresh, SQL runs the new definition.
-- Refresh rebinds the changed definition on the same storage layout and publishes one full result.

-- query 1
-- @skip_result_check=true
CREATE TABLE external_definition_source (id BIGINT NOT NULL) WITH (format_version = 3);
INSERT INTO external_definition_source VALUES ROW(1), ROW(2);
CREATE MATERIALIZED VIEW external_definition_mv GRACE PERIOD INTERVAL '0' SECOND AS SELECT id FROM external_definition_source;
REFRESH MATERIALIZED VIEW external_definition_mv;

-- query 2
-- @result_contains=EXTERNAL_VIEW_VERSION_PUBLISHED
shell: set -eu
out="${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-external-definition/${uuid0}"
mkdir -p "$out"
receipt="$out/before.json"
target="$(python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_uri}' '${case_db}' external_definition_mv)"
python3 - '${iceberg_rest_uri}' '${case_db}' "$target" "$receipt" <<'PYTHON'
import copy
import json
import sys
import time
from urllib.request import Request, urlopen

rest, ns, target, receipt = sys.argv[1:]
view = f"{rest}/v1/namespaces/{ns}/views/external_definition_mv"

def get(url):
    with urlopen(url, timeout=15) as response:
        return json.load(response)["metadata"]

before = get(view)
old_version = next(v for v in before["versions"] if v["version-id"] == before["current-version-id"])
next_version = copy.deepcopy(old_version)
next_version["version-id"] = max(v["version-id"] for v in before["versions"]) + 1
next_version["timestamp-ms"] = time.time_ns() // 1_000_000
next_version["summary"] = {"engine-name": "lifecycle-test"}
representations = [rep for rep in next_version["representations"] if rep["dialect"] == "trino"]
assert len(representations) == 1
representations[0]["sql"] = "SELECT id + 10 AS id FROM external_definition_source"
storage = get(target)
body = {
    "identifier": {"namespace": [ns], "name": "external_definition_mv"},
    "requirements": [{"type": "assert-view-uuid", "uuid": before["view-uuid"]}],
    "updates": [
        {"action": "add-view-version", "view-version": next_version},
        {"action": "set-current-view-version", "view-version-id": -1},
    ],
}
with urlopen(Request(view, json.dumps(body).encode(), {"Content-Type": "application/json"}), timeout=15) as response:
    assert response.status == 200
after = get(view)
observed = next(v for v in after["versions"] if v["version-id"] == after["current-version-id"])
assert before["view-uuid"] == after["view-uuid"]
assert before["current-version-id"] != after["current-version-id"]
assert observed["storage-table"] == old_version["storage-table"]
assert observed["representations"] == next_version["representations"]
assert get(target) == storage, "committing V alone changed S"
with open(receipt, "w", encoding="utf-8") as file:
    json.dump({"storage": storage, "version": observed}, file)
print("EXTERNAL_VIEW_VERSION_PUBLISHED")
PYTHON

-- query 3
SELECT id FROM external_definition_mv ORDER BY id;

-- query 4
-- @skip_result_check=true
-- @expect_update_count=2
REFRESH MATERIALIZED VIEW external_definition_mv;

-- query 5
-- @result_contains=EXTERNAL_VIEW_STORAGE_REPLACED_AND_PUBLISHED
shell: set -eu
out="${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-external-definition/${uuid0}"
receipt="$out/before.json"
target="$(python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_uri}' '${case_db}' external_definition_mv)"
curl --silent --show-error --fail "$target" > "$out/refreshed.json"
python3 -c '
import json
import sys

with open(sys.argv[1], encoding="utf-8") as receipt:
    original = json.load(receipt)
prior = original["storage"]
current = json.load(sys.stdin)["metadata"]
assert current["table-uuid"] == prior["table-uuid"]
assert current["location"] == prior["location"]
root = "novarocks.doc.v2.root.novarocks.mv"
reset = "novarocks.doc.v2.record.novarocks.mv~storage-reset"
publication = "novarocks.doc.v2.record.novarocks.mv~publication"
standard = "refresh-state"
old_root, new_root = prior["properties"][root], current["properties"][root]
assert old_root != new_root
assert all(current[key] == prior[key] for key in ("current-schema-id", "default-spec-id", "default-sort-order-id"))
assert current["schemas"] == prior["schemas"]
for binding in (old_root, new_root):
    envelope = json.loads(current["properties"]["novarocks.doc.v2.rev." + binding])
    assert envelope["id"] == binding and envelope["name"] == "binding"
history = {item["snapshot-id"]: item for item in current["snapshots"]}
retained = {item["snapshot-id"]: item for item in prior["snapshots"]}
assert all(history[snapshot_id] == item for snapshot_id, item in retained.items())
append = history[current["current-snapshot-id"]]
delete = history[append["parent-snapshot-id"]]
assert history.keys() - retained.keys() == {append["snapshot-id"], delete["snapshot-id"]}
assert delete["parent-snapshot-id"] == prior["current-snapshot-id"]
assert delete["summary"]["operation"] == "delete"
assert append["summary"]["operation"] == "append"
assert all(key not in delete["summary"] for key in (reset, publication, standard))
assert reset not in append["summary"] and publication in append["summary"]
original_summary = retained[prior["current-snapshot-id"]]["summary"]
assert original_summary[publication].split(".")[1] == old_root
assert append["summary"][publication].split(".")[1] == new_root
old = json.loads(original_summary[standard])
new = json.loads(append["summary"][standard])
assert new["view-version-id"] == original["version"]["version-id"]
assert old["view-version-id"] != new["view-version-id"]
assert old["source-states"] == new["source-states"]
assert int(append["summary"]["total-records"]) == 2
print("EXTERNAL_VIEW_STORAGE_REPLACED_AND_PUBLISHED")
' "$receipt" < "$out/refreshed.json"

-- query 6
SELECT id FROM external_definition_mv ORDER BY id;

-- query 7
-- @skip_result_check=true
CREATE MATERIALIZED VIEW grace_version GRACE PERIOD INTERVAL '1' DAY WHEN STALE FAIL
AS SELECT id FROM external_definition_source;
REFRESH MATERIALIZED VIEW grace_version;

-- query 8
-- @skip_result_check=true
-- @result_contains=EXTERNAL_VIEW_VERSION_PUBLISHED
shell: set -eu
out="${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-external-definition/${uuid0}"
mkdir -p "$out"
receipt="$out/grace.json"
target="$(python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_uri}' '${case_db}' grace_version)"
python3 - '${iceberg_rest_uri}' '${case_db}' "$target" "$receipt" <<'PYTHON'
import copy
import json
import sys
import time
from urllib.request import Request, urlopen

rest, ns, target, receipt = sys.argv[1:]
view = f"{rest}/v1/namespaces/{ns}/views/grace_version"

def get(url):
    with urlopen(url, timeout=15) as response:
        return json.load(response)["metadata"]

before = get(view)
old_version = next(v for v in before["versions"] if v["version-id"] == before["current-version-id"])
next_version = copy.deepcopy(old_version)
next_version["version-id"] = max(v["version-id"] for v in before["versions"]) + 1
next_version["timestamp-ms"] = time.time_ns() // 1_000_000
next_version["summary"] = {"engine-name": "lifecycle-test"}
representations = [rep for rep in next_version["representations"] if rep["dialect"] == "trino"]
assert len(representations) == 1
representations[0]["sql"] = "SELECT (id) AS id FROM external_definition_source"
storage = get(target)
body = {
    "identifier": {"namespace": [ns], "name": "grace_version"},
    "requirements": [{"type": "assert-view-uuid", "uuid": before["view-uuid"]}],
    "updates": [
        {"action": "add-view-version", "view-version": next_version},
        {"action": "set-current-view-version", "view-version-id": -1},
    ],
}
with urlopen(Request(view, json.dumps(body).encode(), {"Content-Type": "application/json"}), timeout=15) as response:
    assert response.status == 200
after = get(view)
observed = next(v for v in after["versions"] if v["version-id"] == after["current-version-id"])
assert before["view-uuid"] == after["view-uuid"]
assert before["current-version-id"] != after["current-version-id"]
assert observed["storage-table"] == old_version["storage-table"]
assert observed["representations"] == next_version["representations"]
snapshot, = [s for s in storage["snapshots"] if s["snapshot-id"] == storage["current-snapshot-id"]]
published = json.loads(snapshot["summary"]["refresh-state"])["view-version-id"]
assert published == old_version["version-id"] and published != after["current-version-id"]
assert get(target) == storage, "committing V alone changed S"
with open(receipt, "w", encoding="utf-8") as file:
    json.dump({"storage": storage, "version": observed}, file)
print("EXTERNAL_VIEW_VERSION_PUBLISHED")
PYTHON

-- query 9
-- @skip_result_check=true
-- @result_rows_where=matched=1
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = '${case_db}' AND name IN ('grace_version')
  AND freshness = 'STALE';

-- query 10
-- @skip_result_check=true
-- @result_rows_where=n=2
-- @result_rows_expect=total=3
-- @result_rows_count=1
SELECT count(*) AS n, sum(id) AS total FROM grace_version;

-- query 11
-- @skip_result_check=true
-- @result_not_contains=rewritten with mv:
EXPLAIN SELECT id FROM external_definition_source;

-- query 12
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
table_tool="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py"
python3 "$table_tool" '${iceberg_rest_uri}' '${case_db}' external_definition_source rename-column id old_id

-- query 13
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
SELECT * FROM grace_version;

-- query 14
-- @skip_result_check=true
-- @result_contains=MV refresh: InvalidDefinition
-- @mv_rest_document_graph=${case_db}.grace_version,publications=1,view=true,full-refreshes=1
EXPLAIN REFRESH MATERIALIZED VIEW grace_version;

-- query 15
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
-- @expect_error=[sql.analyze.unknown_column] Failed analyzing stored view 'ice_rest.${case_db}.grace_version'
REFRESH MATERIALIZED VIEW grace_version;

-- query 16
-- @skip_result_check=true
-- @mv_rest_document_graph=${case_db}.grace_version,publications=1,view=true,full-refreshes=1
SELECT 1;

-- query 17
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS grace_version;
DROP MATERIALIZED VIEW IF EXISTS external_definition_mv;
DROP TABLE IF EXISTS external_definition_source;
