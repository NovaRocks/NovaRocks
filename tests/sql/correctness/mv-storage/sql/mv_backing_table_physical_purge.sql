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
-- Requests to the object store check both backing tables and a separate control table.

-- query 1
-- @skip_result_check=true
CREATE TABLE purge_control (id BIGINT NOT NULL, grp VARCHAR NOT NULL)
WITH (format_version = 3, gc_enabled = true);
INSERT INTO purge_control VALUES ROW(1, 'east'), ROW(2, 'west');
CREATE MATERIALIZED VIEW purge_mv WITH (gc_enabled = true) AS
SELECT grp, count(*) AS entries FROM purge_control GROUP BY grp;
REFRESH MATERIALIZED VIEW purge_mv;

-- query 2
-- @result_contains=MV_PURGE_FILES_EXIST
shell: set -eu
fixtures="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures"
storage="$(python3 "$fixtures/mv_view_storage.py" '${iceberg_rest_uri}' '${case_db}' purge_mv --name)"
PYTHONPATH="$fixtures" python3 - '${iceberg_rest_uri}' '${case_db}' "$storage" \
  "${TMPDIR:-/tmp}/novarocks-purge-files-${uuid0}.json" <<'PYTHON'
import json
import re
import sys

import iceberg_table
import object_store

rest, namespace, storage, output = sys.argv[1:]
tables = iceberg_table.request("GET", f"{rest}/v1/namespaces/{namespace}/tables")["identifiers"]
state, = [table["name"] for table in tables
          if re.fullmatch(r"__novarocks_mv_state_[0-9a-f]{32}", table["name"])]
iceberg_table.Table(rest, namespace, state).set_properties({"gc.enabled": "true"})
paths, locations = {}, []
for label, name in (("S", storage), ("T", state), ("control", "purge_control")):
    loaded = iceberg_table.request("GET", iceberg_table.Table(rest, namespace, name).url)
    location = loaded["metadata"]["location"].rstrip("/") + "/"
    assert loaded["metadata"]["properties"]["gc.enabled"] == "true", name
    assert loaded["metadata-location"].startswith(location), name
    objects = object_store.list_objects(location)
    data = [path for path in objects if path.endswith(".parquet")]
    assert data and loaded["metadata-location"] in objects, (name, objects)
    paths[label] = [loaded["metadata-location"], *data]
    assert not any(location.startswith(other) or other.startswith(location) for other in locations)
    locations.append(location)
with open(output, "w", encoding="utf-8") as file:
    json.dump(paths, file)
print("MV_PURGE_FILES_EXIST")
PYTHON

-- query 3
-- @skip_result_check=true
DROP MATERIALIZED VIEW purge_mv;

-- query 4
-- @result_contains=MV_PURGE_FILES_GONE_CONTROL_EXISTS
shell: set -eu
PYTHONPATH="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures" python3 - \
  "${TMPDIR:-/tmp}/novarocks-purge-files-${uuid0}.json" <<'PYTHON'
import json
import sys

import object_store

with open(sys.argv[1], encoding="utf-8") as file:
    paths = json.load(file)
for label, expected in (("S", False), ("T", False), ("control", True)):
    for path in paths[label]:
        assert object_store.exists(path) == expected, (label, path)
print("MV_PURGE_FILES_GONE_CONTROL_EXISTS")
PYTHON

-- query 5
SELECT count(*) AS control_rows FROM purge_control;

-- query 6
-- @cleanup=true
-- @skip_result_check=true
shell: rm -f "${TMPDIR:-/tmp}/novarocks-purge-files-${uuid0}.json"

-- query 7
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS purge_mv;
DROP TABLE IF EXISTS purge_control;
