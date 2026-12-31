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
-- NovaRocks writes snapshot S0 under schema0 (`id BIGINT` only) and tags it;
-- afterwards the REST catalog adds `future INT` and makes identity(future) the
-- default partition spec. Both evolution steps are metadata-only, so S0 stays
-- the only and current snapshot. Historical reads of S0 return schema0 and the
-- complete S0 bag instead of resolving the current default spec against
-- schema0; Current UPDATE/MERGE retain their existing supported partition-moving
-- behavior and commit using the current schema and default spec. The catalog
-- metadata independently shows the current spec and the retained S0.
-- NovaRocks assigns S0's snapshot id at run time and the runner has no
-- variable capture, so the numeric selector is reached through
-- FOR TIMESTAMP AS OF: S0 is the only snapshot-log entry, which resolves to
-- the same SnapshotId(S0) selector the tag and a literal id produce.

-- query 1
-- @skip_result_check=true
USE ice_rest.${case_db};
SET SESSION novarocks_enable_materialized_view_rewrite = false;

-- query 2
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' '${case_db}' 'future_partition_source' create id 'long!' --property format-version=3 --property write.row-lineage=true --property novarocks.update.mode=merge-on-read

-- query 3
-- @skip_result_check=true
INSERT INTO future_partition_source VALUES (1);
ALTER TABLE future_partition_source EXECUTE create_tag(name => 'future_before_partition', replace => false, if_not_exists => false);

-- query 4
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' '${case_db}' 'future_partition_source' add-column future int
python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' '${case_db}' 'future_partition_source' add-partition-field 'identity(future)'

-- query 5
-- Tag read of S0: the relation is schema0, whose only visible column is `id`.
SELECT * FROM future_partition_source FOR VERSION AS OF 'future_before_partition';

-- query 6
SELECT id, typeof(id) AS id_type FROM future_partition_source FOR VERSION AS OF 'future_before_partition' ORDER BY id;

-- query 7
-- Snapshot-log resolution of the same SnapshotId(S0) selector.
SELECT * FROM future_partition_source FOR TIMESTAMP AS OF (CURRENT_TIMESTAMP - INTERVAL '0.001' SECOND);

-- query 8
-- The Current relation reads S0 through the current schema.
SELECT id, future FROM future_partition_source ORDER BY id;

-- query 9
SELECT count() AS snapshot_count FROM "future_partition_source$snapshots";

-- query 10
-- @skip_result_check=true
UPDATE future_partition_source SET future = 7 WHERE id = 1;

-- query 11
-- @skip_result_check=true
MERGE INTO future_partition_source AS t
USING (SELECT 1 AS id, 9 AS future) AS s
ON t.id = s.id
WHEN MATCHED THEN UPDATE SET future = s.future;

-- query 12
SELECT count() AS snapshot_count FROM "future_partition_source$snapshots";

-- query 13
SELECT id, future FROM future_partition_source ORDER BY id;

-- query 14
SELECT * FROM future_partition_source FOR VERSION AS OF 'future_before_partition';

-- query 15
-- The rows are now in the file of the current partition.
SELECT f."partition".future AS future, f.record_count
FROM "future_partition_source$files" AS f WHERE f.content = 0 AND f."partition".future = 9;

-- query 16
-- @result_contains=FUTURE_PARTITION_SOURCE_CURRENT
shell: python3 - '${iceberg_rest_uri}/v1/namespaces/${case_db}/tables/future_partition_source' <<'PYTHON'
import json
import sys
from urllib.request import urlopen

with urlopen(sys.argv[1], timeout=15) as response:
    metadata = json.load(response)["metadata"]
schemas = {schema["schema-id"]: schema["fields"] for schema in metadata["schemas"]}
specs = {spec["spec-id"]: spec["fields"] for spec in metadata["partition-specs"]}
tagged = metadata["refs"]["future_before_partition"]["snapshot-id"]
historical, = [item for item in metadata["snapshots"] if item["snapshot-id"] == tagged]
history = [entry["snapshot-id"] for entry in metadata["snapshot-log"]]
assert len(history) == len(metadata["snapshots"]) == 3 and history[0] == tagged
assert metadata["current-snapshot-id"] == history[-1] != tagged
assert [field["name"] for field in schemas[historical["schema-id"]]] == ["id"]
identifier, future = schemas[metadata["current-schema-id"]]
assert (identifier["name"], future["name"], future["type"], future["required"]) == ("id", "future", "int", False)
field, = specs[metadata["default-spec-id"]]
assert (field["source-id"], field["transform"]) == (future["id"], "identity")
assert [] in specs.values()
print("FUTURE_PARTITION_SOURCE_CURRENT")
PYTHON

-- query 17
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ice_rest.${case_db}.future_partition_source ;
DROP SCHEMA ice_rest.${case_db};
