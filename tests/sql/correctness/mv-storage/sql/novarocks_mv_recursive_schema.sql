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
-- This case proves recursive schema bindings and ordered content bags,
-- including nullable/empty recursive values, array order and map entry order.
-- The REST catalog creates the source because its nested fields are required.
-- Dictionary/plain page evidence belongs to the separate original encoding case.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA IF NOT EXISTS ice_rest_mv.${case_db};

-- query 2
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_mv_uri}' '${case_db}' 'recursive_source' create \
  id 'long!' label string refresh_cost_payload binary \
  payload '{"type":"struct","fields":[{"id":6,"name":"items","type":{"type":"list","element-id":7,"element":"long","element-required":false},"required":true},{"id":8,"name":"attrs","type":{"type":"map","key-id":9,"key":"string","value-id":10,"value":"long","value-required":true},"required":true},{"id":11,"name":"detail","type":{"type":"struct","fields":[{"id":12,"name":"code","type":"long","required":true},{"id":13,"name":"note","type":"string","required":false}]},"required":false}]}' \
  ordered '{"type":"map","key-id":14,"key":"string","value-id":15,"value":"long","value-required":false}' \
  --property format-version=3 --property write.row-lineage=true

-- query 3
-- The second file carries enough unprojected bytes that a full refresh costs more than the change.
-- @skip_result_check=true
USE ice_rest_mv.${case_db};
SET SESSION novarocks_enable_materialized_view_rewrite = false;
INSERT INTO recursive_source (id, label, payload, ordered) VALUES
  ROW(1, 'same', CAST(ROW(ARRAY[1, NULL], MAP(ARRAY['a'], ARRAY[1]), ROW(7, 'nested')) AS ROW(items ARRAY(BIGINT), attrs MAP(VARCHAR, BIGINT), detail ROW(code BIGINT, note VARCHAR))), CAST(MAP(ARRAY['a', 'b'], ARRAY[1, NULL]) AS MAP(VARCHAR, BIGINT))),
  ROW(2, 'same', CAST(ROW(ARRAY[1, NULL], MAP(ARRAY['a'], ARRAY[1]), ROW(7, 'nested')) AS ROW(items ARRAY(BIGINT), attrs MAP(VARCHAR, BIGINT), detail ROW(code BIGINT, note VARCHAR))), CAST(MAP(ARRAY['a', 'b'], ARRAY[1, NULL]) AS MAP(VARCHAR, BIGINT)));
INSERT INTO recursive_source (id, label, payload, ordered, refresh_cost_payload)
SELECT id, label, payload, ordered,
       to_utf8(array_join(transform(sequence(1, 8192), n -> to_hex(sha512(to_utf8(concat(CAST(id AS VARCHAR), '-', CAST(n AS VARCHAR)))))), ''))
FROM (VALUES
  ROW(3, 'same', CAST(ROW(ARRAY[1, NULL], MAP(ARRAY['a'], ARRAY[1]), ROW(7, 'nested')) AS ROW(items ARRAY(BIGINT), attrs MAP(VARCHAR, BIGINT), detail ROW(code BIGINT, note VARCHAR))), CAST(MAP(ARRAY['b', 'a'], ARRAY[NULL, 1]) AS MAP(VARCHAR, BIGINT))),
  ROW(4, NULL, NULL, NULL),
  ROW(5, 'same', CAST(ROW(ARRAY[], MAP(), NULL) AS ROW(items ARRAY(BIGINT), attrs MAP(VARCHAR, BIGINT), detail ROW(code BIGINT, note VARCHAR))), CAST(MAP() AS MAP(VARCHAR, BIGINT))),
  ROW(6, 'same', CAST(ROW(ARRAY[1, NULL], MAP(ARRAY['a'], ARRAY[1]), ROW(7, NULL)) AS ROW(items ARRAY(BIGINT), attrs MAP(VARCHAR, BIGINT), detail ROW(code BIGINT, note VARCHAR))), CAST(MAP(ARRAY['a', 'b'], ARRAY[1, NULL]) AS MAP(VARCHAR, BIGINT)))
) AS cold(id, label, payload, ordered);
CREATE MATERIALIZED VIEW recursive_mv AS
SELECT label, payload, ordered FROM recursive_source;
REFRESH MATERIALIZED VIEW recursive_mv;

-- query 4
-- The storage table keeps the names, types and required flags, and assigns its own field IDs.
-- @result_contains=RECURSIVE_SCHEMA_BOUND
shell: set -eu
fixtures="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures"
storage="$(python3 "$fixtures/mv_view_storage.py" '${iceberg_rest_mv_uri}' '${case_db}' recursive_mv --name)"
PYTHONPATH="$fixtures" python3 - '${iceberg_rest_mv_uri}' '${case_db}' "$storage" <<'PYTHON'
import sys

import iceberg_table


def walk(path, identifier, required, kind):
    if isinstance(kind, str):
        return [(path, identifier, required, kind)]
    nested = {
        "struct": lambda: [(f["name"], f["id"], f["required"], f["type"]) for f in kind["fields"]],
        "list": lambda: [("element", kind["element-id"], kind["element-required"], kind["element"])],
        "map": lambda: [("key", kind["key-id"], True, kind["key"]),
                        ("value", kind["value-id"], kind["value-required"], kind["value"])],
    }[kind["type"]]()
    return [(path, identifier, required, kind["type"]),
            *(fact for name, *rest in nested for fact in walk(f"{path}.{name}", *rest))]


def facts(table):
    metadata = iceberg_table.Table(*sys.argv[1:3], table).metadata()
    schema, = [s for s in metadata["schemas"] if s["schema-id"] == metadata["current-schema-id"]]
    return {path: (identifier, required, kind) for field in schema["fields"]
            if field["name"] in ("label", "payload", "ordered")
            for path, identifier, required, kind in walk(field["name"], field["id"], field["required"], field["type"])}


source, target = facts("recursive_source"), facts(sys.argv[3])
assert len(source) == 13, source
assert {path: fact[1:] for path, fact in source.items()} == {path: fact[1:] for path, fact in target.items()}
assert all(source[path][0] != target[path][0] for path in source), (source, target)
print("RECURSIVE_SCHEMA_BOUND")
PYTHON

-- query 5
-- A second name gives queries access to the private storage table.
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
fixtures="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures"
storage="$(python3 "$fixtures/mv_view_storage.py" '${iceberg_rest_mv_uri}' '${case_db}' recursive_mv --name)"
python3 "$fixtures/iceberg_table.py" '${iceberg_rest_mv_uri}' '${case_db}' "$storage" register initial_storage

-- query 6
SELECT label, payload, map_entries(ordered) AS ordered_entries
FROM initial_storage
ORDER BY label NULLS LAST, payload.detail.code NULLS LAST, payload.detail.note NULLS LAST, element_at(map_entries(ordered), 1)[1];

-- query 7
-- One row leaves an existing file and two rows arrive.
-- @skip_result_check=true
DELETE FROM recursive_source WHERE id = 1;
INSERT INTO recursive_source (id, label, payload, ordered) VALUES
  ROW(7, 'same', CAST(ROW(ARRAY[1, NULL], MAP(ARRAY['a'], ARRAY[1]), ROW(9, 'nested')) AS ROW(items ARRAY(BIGINT), attrs MAP(VARCHAR, BIGINT), detail ROW(code BIGINT, note VARCHAR))), CAST(MAP(ARRAY['a', 'b'], ARRAY[1, NULL]) AS MAP(VARCHAR, BIGINT))),
  ROW(8, 'same', CAST(ROW(ARRAY[1, NULL], MAP(ARRAY['a'], ARRAY[1]), ROW(9, 'nested')) AS ROW(items ARRAY(BIGINT), attrs MAP(VARCHAR, BIGINT), detail ROW(code BIGINT, note VARCHAR))), CAST(MAP(ARRAY['a', 'b'], ARRAY[1, NULL]) AS MAP(VARCHAR, BIGINT)));

-- query 8
-- @skip_result_check=true
-- @result_contains=MV refresh: ContentLocate
EXPLAIN REFRESH MATERIALIZED VIEW recursive_mv;
REFRESH MATERIALIZED VIEW recursive_mv;

-- query 9
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
fixtures="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures"
storage="$(python3 "$fixtures/mv_view_storage.py" '${iceberg_rest_mv_uri}' '${case_db}' recursive_mv --name)"
python3 "$fixtures/iceberg_table.py" '${iceberg_rest_mv_uri}' '${case_db}' "$storage" register incremental_storage

-- query 10
SELECT label, payload, map_entries(ordered) AS ordered_entries
FROM incremental_storage
ORDER BY label NULLS LAST, payload.detail.code NULLS LAST, payload.detail.note NULLS LAST, element_at(map_entries(ordered), 1)[1];

-- query 11
SELECT count(*) > 0 AS has_retraction_dv FROM "incremental_storage$files"
WHERE content = 1 AND file_format = 'PUFFIN';

-- query 12
-- A new source snapshot with the same rows.
-- @skip_result_check=true
ALTER TABLE recursive_source EXECUTE optimize_manifests;

-- query 13
-- @skip_result_check=true
-- @result_contains=MV refresh: FullReplace
SET SESSION "ice_rest_mv".incremental_refresh_enabled = false;
EXPLAIN REFRESH MATERIALIZED VIEW recursive_mv;
REFRESH MATERIALIZED VIEW recursive_mv;
RESET SESSION "ice_rest_mv".incremental_refresh_enabled;

-- query 14
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
fixtures="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures"
storage="$(python3 "$fixtures/mv_view_storage.py" '${iceberg_rest_mv_uri}' '${case_db}' recursive_mv --name)"
python3 "$fixtures/iceberg_table.py" '${iceberg_rest_mv_uri}' '${case_db}' "$storage" register full_storage

-- query 15
SELECT label, payload, map_entries(ordered) AS ordered_entries
FROM full_storage
ORDER BY label NULLS LAST, payload.detail.code NULLS LAST, payload.detail.note NULLS LAST, element_at(map_entries(ordered), 1)[1];

-- query 16
SELECT count_if(content <> 0) AS delete_files, sum(record_count) AS physical_rows
FROM "full_storage$files";

-- query 17
-- @cleanup=true
-- @skip_result_check=true
shell: set -eu
python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_mv_uri}' '${case_db}' 'initial_storage' drop --if-exists
python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_mv_uri}' '${case_db}' 'incremental_storage' drop --if-exists
python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_mv_uri}' '${case_db}' 'full_storage' drop --if-exists

-- query 18
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS ice_rest_mv.${case_db}.recursive_mv;
DROP TABLE IF EXISTS ice_rest_mv.${case_db}.recursive_source;
DROP SCHEMA IF EXISTS ice_rest_mv.${case_db};
