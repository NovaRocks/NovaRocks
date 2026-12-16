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
-- Independent C1/C2 fixture. A stable private name lets the ordinary SQL
-- runner issue the explicit DROP while the public view retains its UUID.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA IF NOT EXISTS ice_rest.${case_db};
CREATE SCHEMA ice_rest.mv_inventory_other_${uuid0};
USE ice_rest.${case_db};
CREATE TABLE inventory_base (id BIGINT NOT NULL) WITH (format_version = 3);
INSERT INTO inventory_base VALUES ROW(1), ROW(2);
CREATE VIEW inventory_view AS SELECT id FROM inventory_base;
CREATE MATERIALIZED VIEW inventory_mv COMMENT 'inventory' AS SELECT id FROM inventory_base;

-- query 2
SHOW TABLES FROM ice_rest.${case_db};

-- query 3
SELECT table_name, table_type
FROM ice_rest.information_schema.tables
WHERE table_schema = '${case_db}'
ORDER BY table_name;

-- query 4
SELECT table_name
FROM ice_rest.information_schema.views
WHERE table_schema = '${case_db}'
ORDER BY table_name;

-- query 5
-- @result_contains=MV_INVENTORY_STORAGE_NAMED
shell: set -eu
python3 - '${iceberg_rest_uri}' '${case_db}' <<'PYTHON'
import json
import sys
import time
import urllib.request

base, namespace = sys.argv[1:]
new_storage = "__novarocks_mv_storage_orphan_probe"

def request(path, payload=None):
    data = None if payload is None else json.dumps(payload).encode()
    req = urllib.request.Request(base + path, data=data, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=25) as response:
        body = response.read()
        return json.loads(body) if body else None

view_path = f"/v1/namespaces/{namespace}/views/inventory_mv"
metadata = request(view_path)["metadata"]
version = next(item for item in metadata["versions"] if item["version-id"] == metadata["current-version-id"])
pointer = version["storage-table"]
assert pointer["namespace"] == [namespace] and pointer.get("catalog") is None
assert pointer["name"].startswith("__novarocks_mv_storage_")
before = request(f"/v1/namespaces/{namespace}/tables/{pointer['name']}")["metadata"]
request("/v1/tables/rename", {
    "source": {"namespace": [namespace], "name": pointer["name"]},
    "destination": {"namespace": [namespace], "name": new_storage},
})
retained = request(f"/v1/namespaces/{namespace}/tables/{new_storage}")["metadata"]
assert retained["table-uuid"] == before["table-uuid"] and retained["location"] == before["location"]

version["version-id"] = max(item["version-id"] for item in metadata["versions"]) + 1
version["timestamp-ms"] = max(int(time.time() * 1000), version["timestamp-ms"] + 1)
# Give the standard version builder a distinguishable SQL representation.
for representation in version["representations"]:
    if representation["type"] == "sql" and representation["dialect"] == "trino":
        representation["sql"] += " /* fixture result table name */"
version["storage-table"] = {"namespace": [namespace], "name": new_storage}
request(view_path, {
    "identifier": {"namespace": [namespace], "name": "inventory_mv"},
    "requirements": [{"type": "assert-view-uuid", "uuid": metadata["view-uuid"]}],
    "updates": [
        {"action": "add-view-version", "view-version": version},
        {"action": "set-current-view-version", "view-version-id": -1},
    ],
})
current = request(view_path)["metadata"]
assert current["view-uuid"] == metadata["view-uuid"]
selected = next(item for item in current["versions"] if item["version-id"] == current["current-version-id"])
assert selected["storage-table"]["name"] == new_storage
print("MV_INVENTORY_STORAGE_NAMED")
PYTHON

-- query 6
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW inventory_mv;

-- query 7
SELECT name, storage_catalog = catalog_name AS catalog_matches,
       storage_schema = schema_name AS schema_matches, storage_table
FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = '${case_db}' AND name = 'inventory_mv';

-- query 8
SELECT name, manageability, data_eligibility
FROM system.runtime.materialized_view_states
WHERE catalog_name = 'ice_rest' AND schema_name = '${case_db}';

-- query 9
-- @result_contains=MV_INVENTORY_VIEW_MOVED
shell: set -eu
python3 - '${iceberg_rest_uri}' '${case_db}' 'mv_inventory_other_${uuid0}' <<'PYTHON'
import json
import sys
import urllib.request

base, source, destination = sys.argv[1:]
name = "inventory_mv"

def get(path):
    with urllib.request.urlopen(base + path, timeout=25) as response:
        return json.load(response)["metadata"]

before = get(f"/v1/namespaces/{source}/views/{name}")
payload = json.dumps({
    "source": {"namespace": [source], "name": name},
    "destination": {"namespace": [destination], "name": name},
}).encode()
request = urllib.request.Request(
    base + "/v1/views/rename", data=payload, headers={"Content-Type": "application/json"},
)
with urllib.request.urlopen(request, timeout=25) as response:
    assert response.status in (200, 204) and not response.read()
after = get(f"/v1/namespaces/{destination}/views/{name}")
assert before["view-uuid"] == after["view-uuid"]
assert before["current-version-id"] == after["current-version-id"]
assert before["versions"] == after["versions"]
print("MV_INVENTORY_VIEW_MOVED")
PYTHON

-- query 10
SELECT table_name, storage_kind, length(table_uuid) = 36 AS has_uuid, reason
FROM system.runtime.materialized_view_storage_orphans
WHERE catalog_name = 'ice_rest' AND schema_name = '${case_db}';

-- query 11
SELECT id FROM ice_rest.mv_inventory_other_${uuid0}.inventory_mv ORDER BY id;

-- query 12
-- @expect_error=Private MV storage is referenced by view
DROP TABLE ice_rest.${case_db}.__novarocks_mv_storage_orphan_probe;

-- query 13
-- @result_contains=MV_INVENTORY_EXTERNAL_VIEW_REMOVED
shell: set -eu
status="$(curl --silent --show-error --max-time 25 --output /dev/null --write-out '%{http_code}' --request DELETE '${iceberg_rest_uri}/v1/namespaces/mv_inventory_other_${uuid0}/views/inventory_mv')"
case "$status" in 200|204) ;; *) exit 1;; esac
status="$(curl --silent --show-error --max-time 25 --output /dev/null --write-out '%{http_code}' '${iceberg_rest_uri}/v1/namespaces/mv_inventory_other_${uuid0}/views/inventory_mv')"
test "$status" = 404
echo MV_INVENTORY_EXTERNAL_VIEW_REMOVED

-- query 14
-- The REFRESH response can precede the last local request's exit.
-- Retry only the isolated orphan DROP. A retained registration must still fail.
-- @retry_count=40
-- @retry_interval_ms=250
-- @skip_result_check=true
DROP TABLE ice_rest.${case_db}.__novarocks_mv_storage_orphan_probe;

-- query 15
-- @skip_result_check=true
CREATE TABLE ice_rest.mv_inventory_other_${uuid0}.inventory_other_table (id BIGINT) WITH (format_version = 3);
CREATE VIEW ice_rest.mv_inventory_other_${uuid0}.inventory_other_view AS
SELECT id FROM ice_rest.mv_inventory_other_${uuid0}.inventory_other_table;
CREATE MATERIALIZED VIEW ice_rest.mv_inventory_other_${uuid0}.inventory_cascade_mv AS
SELECT id FROM ice_rest.mv_inventory_other_${uuid0}.inventory_other_table;
DROP SCHEMA ice_rest.mv_inventory_other_${uuid0} CASCADE;

-- query 16
SELECT count(*) AS remaining_namespaces
FROM ice_rest.information_schema.schemata
WHERE schema_name = 'mv_inventory_other_${uuid0}';

-- query 17
-- @result_contains=MV_INVENTORY_ORPHAN_REMOVED
shell: set -eu
status="$(curl --silent --show-error --max-time 25 --output /dev/null --write-out '%{http_code}' '${iceberg_rest_uri}/v1/namespaces/${case_db}/tables/__novarocks_mv_storage_orphan_probe')"
test "$status" = 404
echo MV_INVENTORY_ORPHAN_REMOVED

-- query 18
SELECT id FROM inventory_view ORDER BY id;

-- query 19
-- @skip_result_check=true
CREATE SCHEMA ice_rest.mv_inventory_source_${uuid0};
CREATE SCHEMA ice_rest.mv_inventory_hidden_${uuid0};
CREATE SCHEMA ice_rest.mv_inventory_public_${uuid0};
CREATE TABLE ice_rest.mv_inventory_source_${uuid0}.private_probe_base (
    id BIGINT NOT NULL
) WITH (format_version = 3);
INSERT INTO ice_rest.mv_inventory_source_${uuid0}.private_probe_base VALUES ROW(7), ROW(9);
CREATE MATERIALIZED VIEW ice_rest.mv_inventory_hidden_${uuid0}.private_probe_mv AS
SELECT id FROM ice_rest.mv_inventory_source_${uuid0}.private_probe_base;
REFRESH MATERIALIZED VIEW ice_rest.mv_inventory_hidden_${uuid0}.private_probe_mv;

-- query 20
-- @result_contains=MV_INVENTORY_PRIVATE_STORAGE_ONLY
shell: set -eu
python3 - "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_public_view_read_receipts.py" '${iceberg_rest_uri}' 'mv_inventory_hidden_${uuid0}' 'mv_inventory_public_${uuid0}' <<'PYTHON'
import json
from pathlib import Path
import runpy
import sys
import urllib.request

oracle, uri, storage_namespace, view_namespace = sys.argv[1:]
helpers = runpy.run_path(oracle)
capture, read_json = helpers["capture"], helpers["read_json"]
name = "private_probe_mv"

before = capture(uri, storage_namespace, name)
body = json.dumps({
    "source": {"namespace": [storage_namespace], "name": name},
    "destination": {"namespace": [view_namespace], "name": name},
}).encode()
request = urllib.request.Request(
    uri.rstrip("/") + "/v1/views/rename", data=body, headers={"Content-Type": "application/json"},
)
with urllib.request.urlopen(request, timeout=25) as response:
    assert response.status in (200, 204) and not response.read()
moved = capture(uri, view_namespace, name, storage_namespace=storage_namespace)
assert moved == before, (before, moved)

tables = read_json(uri, "v1", "namespaces", storage_namespace, "tables")
views = read_json(uri, "v1", "namespaces", storage_namespace, "views")
assert tables.get("next-page-token") is None and views.get("next-page-token") is None, (tables, views)
assert [(entry["namespace"], entry["name"]) for entry in tables["identifiers"]] == [
    ([storage_namespace], before["storage_pointer"]["name"]),
], tables
assert views["identifiers"] == [], views
view_tables = read_json(uri, "v1", "namespaces", view_namespace, "tables")
view_views = read_json(uri, "v1", "namespaces", view_namespace, "views")
assert view_tables.get("next-page-token") is None and view_views.get("next-page-token") is None
assert view_tables["identifiers"] == [], view_tables
assert [(entry["namespace"], entry["name"]) for entry in view_views["identifiers"]] == [
    ([view_namespace], name),
], view_views

receipt_dir = (
    Path(oracle).resolve().parents[4] / "logs" / "experiments" / "blk2-restrict-private"
    / storage_namespace
)
receipt_dir.mkdir(parents=True)
with (receipt_dir / "before.json").open("x") as receipt:
    json.dump({
        "publication": moved, "tables": tables, "views": views,
        "view_tables": view_tables, "view_views": view_views,
    }, receipt, indent=2)
    receipt.write("\n")
print("MV_INVENTORY_PRIVATE_STORAGE_ONLY")
PYTHON

-- query 21
SELECT count(*) AS visible_relations
FROM ice_rest.information_schema.tables
WHERE table_schema = 'mv_inventory_hidden_${uuid0}';

-- query 22
SELECT m.name, m.schema_name = 'mv_inventory_public_${uuid0}' AS public_schema_matches,
       s.storage_kind
FROM system.metadata.materialized_views AS m,
     system.runtime.materialized_view_storage_orphans AS s
WHERE m.storage_catalog = 'ice_rest' AND m.storage_schema = 'mv_inventory_hidden_${uuid0}'
  AND s.catalog_name = 'ice_rest' AND s.schema_name = 'mv_inventory_hidden_${uuid0}'
  AND m.storage_table = s.table_name;

-- query 23
-- @expect_trino_error=SCHEMA_NOT_EMPTY,USER_ERROR
-- @expect_error=Cannot drop non-empty schema 'mv_inventory_hidden_${uuid0}'. This schema contains hidden materialized view storage. Check system.metadata.materialized_views for result storage references and system.runtime.materialized_view_storage_orphans for orphan candidates.
DROP SCHEMA ice_rest.mv_inventory_hidden_${uuid0};

-- query 24
-- @expect_trino_error=SCHEMA_NOT_EMPTY,USER_ERROR
-- @expect_error=Cannot drop non-empty schema 'mv_inventory_hidden_${uuid0}'. This schema contains hidden materialized view storage. Check system.metadata.materialized_views for result storage references and system.runtime.materialized_view_storage_orphans for orphan candidates.
DROP SCHEMA ice_rest.mv_inventory_hidden_${uuid0} RESTRICT;

-- query 25
-- @expect_trino_error=SCHEMA_NOT_EMPTY,USER_ERROR
-- @expect_error=Cannot drop non-empty schema 'mv_inventory_public_${uuid0}'
DROP SCHEMA ice_rest.mv_inventory_public_${uuid0};

-- query 26
-- @expect_trino_error=SCHEMA_NOT_EMPTY,USER_ERROR
-- @expect_error=Cannot drop non-empty schema 'mv_inventory_public_${uuid0}'
DROP SCHEMA ice_rest.mv_inventory_public_${uuid0} RESTRICT;

-- query 27
-- @result_contains=MV_INVENTORY_PRIVATE_STORAGE_RETAINED
shell: set -eu
python3 - "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_public_view_read_receipts.py" '${iceberg_rest_uri}' 'mv_inventory_hidden_${uuid0}' 'mv_inventory_public_${uuid0}' <<'PYTHON'
import json
from pathlib import Path
import runpy
import sys

oracle, uri, storage_namespace, view_namespace = sys.argv[1:]
helpers = runpy.run_path(oracle)
receipt_dir = (
    Path(oracle).resolve().parents[4] / "logs" / "experiments" / "blk2-restrict-private"
    / storage_namespace
)
after = {
    "publication": helpers["capture"](uri, view_namespace, "private_probe_mv", storage_namespace=storage_namespace),
    "tables": helpers["read_json"](uri, "v1", "namespaces", storage_namespace, "tables"),
    "views": helpers["read_json"](uri, "v1", "namespaces", storage_namespace, "views"),
    "view_tables": helpers["read_json"](uri, "v1", "namespaces", view_namespace, "tables"),
    "view_views": helpers["read_json"](uri, "v1", "namespaces", view_namespace, "views"),
}
with (receipt_dir / "after.json").open("x") as receipt:
    json.dump(after, receipt, indent=2)
    receipt.write("\n")
before = json.loads((receipt_dir / "before.json").read_text())
assert before == after, (before, after)
print("MV_INVENTORY_PRIVATE_STORAGE_RETAINED")
PYTHON

-- query 28
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS ice_rest.mv_inventory_public_${uuid0}.private_probe_mv;
DROP MATERIALIZED VIEW IF EXISTS ice_rest.mv_inventory_hidden_${uuid0}.private_probe_mv;
DROP TABLE IF EXISTS ice_rest.mv_inventory_source_${uuid0}.private_probe_base;
DROP SCHEMA IF EXISTS ice_rest.mv_inventory_hidden_${uuid0};
DROP SCHEMA IF EXISTS ice_rest.mv_inventory_public_${uuid0};
DROP SCHEMA IF EXISTS ice_rest.mv_inventory_source_${uuid0};
DROP MATERIALIZED VIEW IF EXISTS ice_rest.mv_inventory_other_${uuid0}.inventory_cascade_mv;
DROP MATERIALIZED VIEW IF EXISTS ice_rest.mv_inventory_other_${uuid0}.inventory_mv;
DROP MATERIALIZED VIEW IF EXISTS ice_rest.${case_db}.inventory_mv;
DROP VIEW IF EXISTS ice_rest.mv_inventory_other_${uuid0}.inventory_other_view;
DROP TABLE IF EXISTS ice_rest.mv_inventory_other_${uuid0}.inventory_other_table;
DROP SCHEMA IF EXISTS ice_rest.mv_inventory_other_${uuid0};
DROP TABLE IF EXISTS ice_rest.${case_db}.__novarocks_mv_storage_orphan_probe;
DROP VIEW IF EXISTS ice_rest.${case_db}.inventory_view;
DROP TABLE IF EXISTS ice_rest.${case_db}.inventory_base;
