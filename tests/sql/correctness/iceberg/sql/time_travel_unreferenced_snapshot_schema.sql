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
-- The first snapshot remains in history without a branch or tag. Current
-- and historical reads have different schemas, and CTAS writes the old one.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.history_schema_${uuid0};

-- query 2
-- @result_contains=SPARK_UNREFERENCED_HISTORY_READY
shell: set -eu
repo="${NOVAROCKS_WORKSPACE_ROOT:-.}"
tmp_scala="$(mktemp "${TMPDIR:-/tmp}/novarocks-unreferenced-history-XXXXXX")"
trap 'rm -f "$tmp_scala"' EXIT
cat "$repo/tests/sql/fixtures/iru5-commit-interop/SparkCommitInterop.scala" > "$tmp_scala"
cat >> "$tmp_scala" <<'SPARK_SCALA'
Iru5SparkCommitInterop.checked("SPARK_UNREFERENCED_HISTORY_READY") {
  import scala.collection.JavaConverters._
  val qualified = "ice_rest.history_schema_${uuid0}.history_${uuid0}"
  Iru5SparkCommitInterop.createUnreferencedHistory(spark, qualified)
  val t = Iru5SparkCommitInterop.table(spark, qualified)
  val before = Iru5SparkCommitInterop.metadata(t)
  val addedId = t.schema().findField("added").fieldId()
  t.updateProperties()
    .set("novarocks.mv.hidden-columns", "value")
    .set("novarocks.mv.apply-key.column", "added")
    .set("novarocks.mv.apply-key.source", "base._row_id")
    .set("novarocks.mv.apply-key.field-id", addedId.toString)
    .commit()
  t.refresh()
  val after = Iru5SparkCommitInterop.metadata(t)
  require(after.uuid() == before.uuid() && after.currentSchemaId() == before.currentSchemaId())
  require(after.currentSnapshot().snapshotId() == before.currentSnapshot().snapshotId())
  require(t.snapshot(42L) != null && !t.refs().values().asScala.exists(_.snapshotId() == 42L))
}
SPARK_SCALA
"$repo/docker/iceberg-rest/spark-shell.sh" "$tmp_scala"

-- query 3
SELECT current_rows.added, historical_rows.*
FROM ice_rest.history_schema_${uuid0}.history_${uuid0} current_rows
CROSS JOIN ice_rest.history_schema_${uuid0}.history_${uuid0}
  FOR VERSION AS OF 42 historical_rows
WHERE current_rows.id = 2;

-- query 4
-- @skip_result_check=true
CREATE TABLE ice_rest.history_schema_${uuid0}.historical_copy_${uuid0} AS
SELECT * FROM ice_rest.history_schema_${uuid0}.history_${uuid0}
  FOR VERSION AS OF 42;

-- query 5
SELECT * FROM ice_rest.history_schema_${uuid0}.historical_copy_${uuid0};

-- query 6
-- @skip_result_check=true
MERGE INTO ice_rest.history_schema_${uuid0}.history_${uuid0} target
USING (
  SELECT id + 2 AS id, value
  FROM ice_rest.history_schema_${uuid0}.history_${uuid0} FOR VERSION AS OF 42
) source ON target.id = source.id
WHEN NOT MATCHED THEN INSERT (id, value, added) VALUES (source.id, source.value, 9);

-- query 7
SELECT id, value, added FROM ice_rest.history_schema_${uuid0}.history_${uuid0} WHERE id = 3;

-- query 8
SELECT column_name, data_type
FROM ice_rest.information_schema.columns
WHERE table_schema = 'history_schema_${uuid0}' AND table_name = 'history_${uuid0}'
ORDER BY ordinal_position;

-- query 9
-- @skip_result_check=true
INSERT INTO ice_rest.history_schema_${uuid0}.history_${uuid0} VALUES (4, 40, 11);

-- query 10
SELECT * FROM ice_rest.history_schema_${uuid0}.history_${uuid0} ORDER BY id;

-- query 11
-- @result_contains=HISTORY_AND_PROPERTIES_RETAINED
shell: set -eu
python3 - '${iceberg_rest_uri}' 'history_schema_${uuid0}' 'history_${uuid0}' <<'PYTHON'
import json, sys
from urllib.request import urlopen

base, namespace, table = sys.argv[1:]
with urlopen(f"{base}/v1/namespaces/{namespace}/tables/{table}", timeout=15) as response:
    metadata = json.load(response)["metadata"]
schemas = {schema["schema-id"]: schema["fields"] for schema in metadata["schemas"]}
[added_id] = [f["id"] for f in schemas[metadata["current-schema-id"]] if f["name"] == "added"]
props = metadata["properties"]
assert props["novarocks.mv.hidden-columns"] == "value"
assert props["novarocks.mv.apply-key.column"] == "added"
assert props["novarocks.mv.apply-key.source"] == "base._row_id"
assert props["novarocks.mv.apply-key.field-id"] == str(added_id)
[historical] = [s for s in metadata["snapshots"] if s["snapshot-id"] == 42]
assert [f["name"] for f in schemas[historical["schema-id"]]] == ["id", "value"]
assert all(ref["snapshot-id"] != 42 for ref in metadata["refs"].values())
print("HISTORY_AND_PROPERTIES_RETAINED")
PYTHON

-- query 12
-- @skip_result_check=true
DROP TABLE ice_rest.history_schema_${uuid0}.historical_copy_${uuid0};
DROP TABLE ice_rest.history_schema_${uuid0}.history_${uuid0};
DROP SCHEMA ice_rest.history_schema_${uuid0};
