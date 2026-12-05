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
-- Test Objective:
-- An external drop changes the physical result layout. The current V
-- can still represent its declared output, so REFRESH resets the original
-- S in place before publishing a complete recomputation.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.base_${uuid0} (
  id INT NOT NULL,
  region VARCHAR,
  amount BIGINT
) WITH (format_version = 3);
INSERT INTO ice_rest.ns_${uuid0}.base_${uuid0} VALUES
  ROW(1, 'US', 100),
  ROW(2, 'EU', 50);

-- query 2
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};
CREATE MATERIALIZED VIEW mv_${uuid0} AS SELECT id, region, amount FROM base_${uuid0};

-- query 3
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW mv_${uuid0};

-- query 4
-- Initial MV state.
SELECT id, region, amount FROM mv_${uuid0} ORDER BY id;

-- query 5
-- Insert new data into base and refresh once more to get a stable contract baseline.
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.base_${uuid0} VALUES ROW(3, 'AP', 300);
REFRESH MATERIALIZED VIEW mv_${uuid0};

-- query 6
-- Spark: externally drop `amount` from the target MV Iceberg table.
-- @result_contains=SPARK_SQL_OK
shell: set -eu
tmp_sql="$(mktemp "${TMPDIR:-/tmp}/novarocks-a11-tgt-fid-XXXXXX.sql")"
trap 'rm -f "$tmp_sql"' EXIT
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
rest='${iceberg_rest_uri}'
namespace='ns_${uuid0}'
view='mv_${uuid0}'
evidence="$workspace/logs/sql-mv-a11-target-layout/${uuid0}"
mkdir -p "$evidence"
storage="$(python3 "$workspace/tests/sql/fixtures/mv_view_storage.py" "$rest" "$namespace" "$view")"
s_name="${storage##*/}"
curl --silent --show-error --fail "$rest/v1/namespaces/$namespace/views/$view" > "$evidence/before-view.json"
curl --silent --show-error --fail "$storage" > "$evidence/before-storage.json"
printf '%s\n' "ALTER TABLE ice_rest.$namespace.$s_name DROP COLUMN amount;" > "$tmp_sql"
"$workspace/docker/iceberg-rest/spark-sql.sh" "$tmp_sql"
curl --silent --show-error --fail "$storage" > "$evidence/after-drop-storage.json"
printf 'SPARK_SQL_OK\n'

-- query 7
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.base_${uuid0} VALUES ROW(4, 'US', 400);

-- query 8
-- @skip_result_check=true
-- @expect_update_count=4
REFRESH MATERIALIZED VIEW mv_${uuid0};

-- query 9
-- @skip_result_check=true
-- @result_contains=MV_TARGET_LAYOUT_RESET_OK
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
rest='${iceberg_rest_uri}'
namespace='ns_${uuid0}'
view='mv_${uuid0}'
source='base_${uuid0}'
evidence="$workspace/logs/sql-mv-a11-target-layout/${uuid0}"
storage="$(python3 "$workspace/tests/sql/fixtures/mv_view_storage.py" "$rest" "$namespace" "$view")"
curl --silent --show-error --fail "$rest/v1/namespaces/$namespace/views/$view" > "$evidence/after-view.json"
curl --silent --show-error --fail "$storage" > "$evidence/after-storage.json"
curl --silent --show-error --fail "$rest/v1/namespaces/$namespace/tables/$source" > "$evidence/after-source.json"
python3 - "$evidence" "$namespace" "$source" <<'PYTHON_ORACLE'
import base64
import json
from pathlib import Path
import sys

evidence, namespace, source_name = Path(sys.argv[1]), sys.argv[2], sys.argv[3]


def response(stage):
    return json.loads((evidence / f"{stage}.json").read_text(encoding="utf-8"))


def fields(table):
    current, = [schema for schema in table["schemas"]
                if schema["schema-id"] == table["current-schema-id"]]
    return {field["name"]: field for field in current["fields"]}


before_v = response("before-view")
after_v = response("after-view")
assert after_v["metadata-location"] == before_v["metadata-location"]
assert after_v["metadata"] == before_v["metadata"], "Storage reset changed the public V"
before = response("before-storage")["metadata"]
dropped = response("after-drop-storage")["metadata"]
after = response("after-storage")["metadata"]
source = response("after-source")["metadata"]
assert before["table-uuid"] == dropped["table-uuid"] == after["table-uuid"]
parent = before["current-snapshot-id"]
assert dropped["current-snapshot-id"] == dropped["refs"]["main"]["snapshot-id"] == parent
assert set(fields(before)) == set(fields(after)) == {"id", "region", "amount"}
assert set(fields(dropped)) == {"id", "region"}
assert fields(after)["id"] == fields(dropped)["id"]
assert fields(after)["region"] == fields(dropped)["region"]
assert fields(after)["amount"]["id"] > dropped["last-column-id"]
assert fields(after)["amount"]["id"] != fields(before)["amount"]["id"]
assert fields(after)["amount"]["type"] == fields(before)["amount"]["type"]

root = "novarocks.doc.v2.root.novarocks.mv"
record = "novarocks.doc.v2.record.novarocks.mv~publication"
reset_record = "novarocks.doc.v2.record.novarocks.mv~storage-reset"
assert before["properties"][root] == dropped["properties"][root] != after["properties"][root]
snapshots = {snapshot["snapshot-id"]: snapshot for snapshot in after["snapshots"]}
head = snapshots[after["current-snapshot-id"]]
assert after["refs"]["main"]["snapshot-id"] == head["snapshot-id"]
delete = snapshots[head["parent-snapshot-id"]]
reset = snapshots[delete["parent-snapshot-id"]]
assert reset["parent-snapshot-id"] == parent
assert reset["summary"]["operation"] == delete["summary"]["operation"] == "delete"
assert head["summary"]["operation"] == "append"
assert reset["schema-id"] == after["current-schema-id"]
assert sum(reset_record in snapshot["summary"] for snapshot in snapshots.values()) == 1
assert reset["summary"][reset_record].split(".")[:2] == ["2", after["properties"][root]]
for intermediate in (reset, delete):
    assert record not in intermediate["summary"] and "refresh-state" not in intermediate["summary"]

prefix, binding, content = head["summary"][record].split(".")
assert (prefix, binding) == ("2", after["properties"][root])
payload = base64.urlsafe_b64decode(content + "=" * (-len(content) % 4))
assert len(payload) == 25 and payload[0] == 3 and int.from_bytes(payload[17:], "big") == 4
standard = json.loads(head["summary"]["refresh-state"])
assert standard["view-version-id"] == after_v["metadata"]["current-version-id"]
assert standard["source-states"] == [{
    "type": "table", "catalog": "ice_rest", "namespace": [namespace],
    "name": source_name, "uuid": source["table-uuid"], "ref": "main",
    "snapshot-id": source["current-snapshot-id"],
}]
assert int(head["summary"]["total-records"]) == 4
print("MV_TARGET_LAYOUT_RESET_OK")
PYTHON_ORACLE

-- query 10
SELECT id, region, amount FROM mv_${uuid0} ORDER BY id;

-- query 11
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW mv_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.base_${uuid0} ;
DROP SCHEMA ice_rest.ns_${uuid0};
