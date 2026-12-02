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
-- A new result generation reuses T. Its live schema and files change together on first refresh.

-- query 1
-- @skip_result_check=true
CREATE TABLE state_transition_source (id BIGINT NOT NULL, grp VARCHAR NOT NULL, v BIGINT NOT NULL)
WITH (format_version = 3);
INSERT INTO state_transition_source VALUES ROW(1, 'west', 10), ROW(2, 'west', 20), ROW(3, 'east', 30);
CREATE MATERIALIZED VIEW state_transition_mv AS
SELECT grp, sum(v) AS total FROM state_transition_source GROUP BY grp;
REFRESH MATERIALIZED VIEW state_transition_mv;

-- query 2
-- @result_contains=MV_STATE_TRANSITION_BASELINE
shell: set -eu
scratch="${TMPDIR:-/tmp}/novarocks-state-transition-${uuid0}.json"
target="$(python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_uri}' '${case_db}' state_transition_mv)"
python3 - '${iceberg_rest_uri}' '${case_db}' "$target" "$scratch" <<'PYTHON'
import json
import sys
from urllib.request import urlopen

rest, ns, target, scratch = sys.argv[1:]
catalog = f"{rest}/v1/namespaces/{ns}/tables"
def get(url):
    with urlopen(url, timeout=15) as response:
        return json.load(response)
names = get(catalog)["identifiers"]
states = [item["name"] for item in names if item["name"].startswith("__novarocks_mv_state_")]
assert len(states) == 1, states
state = f"{catalog}/{states[0]}"
storage = get(target)["metadata"]
aggregate = get(state)["metadata"]
assert storage["current-snapshot-id"] > 0 and aggregate["current-snapshot-id"] > 0
with open(scratch, "w", encoding="utf-8") as file:
    json.dump({"storage": storage, "aggregate": aggregate, "state": state}, file)
print("MV_STATE_TRANSITION_BASELINE")
PYTHON

-- query 3
-- @skip_result_check=true
CREATE OR REPLACE MATERIALIZED VIEW state_transition_mv AS
SELECT id, count(*) AS rows_in FROM state_transition_source GROUP BY id;

-- query 4
-- @result_contains=MV_STATE_TRANSITION_RETAINED_OLD_HEAD
shell: set -eu
scratch="${TMPDIR:-/tmp}/novarocks-state-transition-${uuid0}.json"
target="$(python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_uri}' '${case_db}' state_transition_mv)"
python3 - "$target" "$scratch" <<'PYTHON'
import json
import sys
from urllib.request import urlopen

with open(sys.argv[2], encoding="utf-8") as file:
    prior = json.load(file)
with urlopen(sys.argv[1], timeout=15) as response:
    storage = json.load(response)["metadata"]
with urlopen(prior["state"], timeout=15) as response:
    aggregate = json.load(response)["metadata"]
assert storage["table-uuid"] == prior["storage"]["table-uuid"]
assert storage["current-snapshot-id"] != prior["storage"]["current-snapshot-id"]
assert aggregate == prior["aggregate"], "OR REPLACE wrote T before refreshing"
print("MV_STATE_TRANSITION_RETAINED_OLD_HEAD")
PYTHON

-- query 5
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW state_transition_mv;

-- query 6
SELECT id, rows_in FROM state_transition_mv ORDER BY id;

-- query 7
-- @result_contains=MV_STATE_TRANSITION_SAME_OBJECT_COMPLETE
shell: set -eu
scratch="${TMPDIR:-/tmp}/novarocks-state-transition-${uuid0}.json"
python3 - "$scratch" <<'PYTHON'
import json
import sys
from urllib.request import urlopen

with open(sys.argv[1], encoding="utf-8") as file:
    prior = json.load(file)
with urlopen(prior["state"], timeout=15) as response:
    aggregate = json.load(response)["metadata"]
old = prior["aggregate"]
assert aggregate["table-uuid"] == old["table-uuid"]
assert aggregate["current-schema-id"] != old["current-schema-id"]
history = {s["snapshot-id"]: s for s in aggregate["snapshots"]}
assert all(history[s["snapshot-id"]] == s for s in old["snapshots"])
head = history[aggregate["current-snapshot-id"]]
assert head["parent-snapshot-id"] == old["current-snapshot-id"]
assert "novarocks.doc.v2.record.novarocks.mv.aggregate-state~aggregate-state" in head["summary"]
print("MV_STATE_TRANSITION_SAME_OBJECT_COMPLETE")
PYTHON

-- query 8
-- @skip_result_check=true
CREATE OR REPLACE MATERIALIZED VIEW state_transition_mv AS SELECT id FROM state_transition_source;

-- query 9
-- @result_contains=MV_STATE_TRANSITION_RETIRED_OBJECT_ABSENT
shell: set -eu
scratch="${TMPDIR:-/tmp}/novarocks-state-transition-${uuid0}.json"
python3 - "$scratch" <<'PYTHON'
import json
import sys
from urllib.error import HTTPError
from urllib.request import urlopen

with open(sys.argv[1], encoding="utf-8") as file:
    prior = json.load(file)
try:
    with urlopen(prior["state"], timeout=15):
        raise AssertionError("Retired T is still registered")
except HTTPError as error:
    assert error.code == 404, error
print("MV_STATE_TRANSITION_RETIRED_OBJECT_ABSENT")
PYTHON

-- query 10
-- @cleanup=true
-- @skip_result_check=true
shell: rm -f "${TMPDIR:-/tmp}/novarocks-state-transition-${uuid0}.json"

-- query 11
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS state_transition_mv;
DROP TABLE IF EXISTS state_transition_source;
