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
-- @tags=mv,iceberg,lake_native,lifecycle
-- Only a REST commit changes V. Before refresh, SQL runs the new definition.
-- After refresh, S keeps its UUID and adds a documented reset and a new publication.

-- query 1
-- @skip_result_check=true
CREATE TABLE external_definition_source (id BIGINT NOT NULL) WITH (format_version = 3);
INSERT INTO external_definition_source VALUES ROW(1), ROW(2);
CREATE MATERIALIZED VIEW external_definition_mv AS SELECT id FROM external_definition_source;
REFRESH MATERIALIZED VIEW external_definition_mv;

-- query 2
-- @result_contains=EXTERNAL_VIEW_VERSION_PUBLISHED
shell: set -eu
receipt="${TMPDIR:-/tmp}/novarocks-external-v-${uuid0}.json"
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
REFRESH MATERIALIZED VIEW external_definition_mv;

-- query 5
-- @result_contains=EXTERNAL_VIEW_STORAGE_RESET_AND_PUBLISHED
shell: set -eu
receipt="${TMPDIR:-/tmp}/novarocks-external-v-${uuid0}.json"
target="$(python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_uri}' '${case_db}' external_definition_mv)"
curl --silent --show-error --fail "$target" | python3 -c '
import json
import sys

with open(sys.argv[1], encoding="utf-8") as receipt:
    prior = json.load(receipt)["storage"]
current = json.load(sys.stdin)["metadata"]
assert current["table-uuid"] == prior["table-uuid"]
assert current["location"] == prior["location"]
root = "novarocks.doc.v2.root.novarocks.mv"
reset = "novarocks.doc.v2.record.novarocks.mv~storage-reset"
publication = "novarocks.doc.v2.record.novarocks.mv~publication"
assert current["properties"][root] != prior["properties"][root]
history = {item["snapshot-id"]: item for item in current["snapshots"]}
assert all(history[s["snapshot-id"]] == s for s in prior["snapshots"])
added = [s for s in current["snapshots"] if s["snapshot-id"] not in {p["snapshot-id"] for p in prior["snapshots"]}]
reset_snapshots = [s for s in added if reset in s["summary"]]
assert len(reset_snapshots) == 1
reset_snapshot = reset_snapshots[0]
assert reset_snapshot["parent-snapshot-id"] == prior["current-snapshot-id"]
assert publication not in reset_snapshot["summary"]
assert int(reset_snapshot["summary"]["total-data-files"]) == 0
assert publication in history[current["current-snapshot-id"]]["summary"]
print("EXTERNAL_VIEW_STORAGE_RESET_AND_PUBLISHED")
' "$receipt"

-- query 6
SELECT id FROM external_definition_mv ORDER BY id;

-- query 7
-- @cleanup=true
-- @skip_result_check=true
shell: rm -f "${TMPDIR:-/tmp}/novarocks-external-v-${uuid0}.json"

-- query 8
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS external_definition_mv;
DROP TABLE IF EXISTS external_definition_source;
