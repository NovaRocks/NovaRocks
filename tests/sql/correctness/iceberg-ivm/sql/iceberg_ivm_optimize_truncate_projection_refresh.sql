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
-- @tags=iceberg,ivm,projection,optimize,truncate
-- Exercise both replacement and full-file deletion with the same projection MV.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
USE ice_rest.ns_${uuid0};
SET SESSION novarocks_enable_materialized_view_rewrite = false;
CREATE TABLE orders (
  id BIGINT NOT NULL,
  customer VARCHAR,
  amount BIGINT
) WITH (format_version = 3);
INSERT INTO orders VALUES ROW(1, 'A', 10), ROW(2, 'A', 20);
INSERT INTO orders VALUES ROW(3, 'B', 30);
CREATE MATERIALIZED VIEW orders_maintenance_mv AS
SELECT customer, amount FROM orders WHERE amount >= 10;

-- query 2
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW orders_maintenance_mv;

-- query 3
-- @imv_equivalence_check=orders_maintenance_mv
SELECT customer, amount FROM orders_maintenance_mv ORDER BY customer, amount;

-- query 4
-- The metric golden requires an actual two-file rewrite.
ALTER TABLE orders EXECUTE optimize;

-- query 5
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW orders_maintenance_mv;

-- query 6
-- @imv_equivalence_check=orders_maintenance_mv
SELECT customer, amount FROM orders_maintenance_mv ORDER BY customer, amount;

-- query 7
-- @skip_result_check=true
TRUNCATE TABLE orders;

-- query 8
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW orders_maintenance_mv;

-- query 9
-- @imv_equivalence_check=orders_maintenance_mv
SELECT count(*) AS live_rows FROM orders_maintenance_mv;

-- query 10
SELECT count(*) AS live_rows FROM orders;

-- query 11
-- @skip_result_check=true
-- Seed two fresh files, including repeated projected rows, after the TRUNCATE control.
INSERT INTO orders VALUES ROW(11, 'A', 10), ROW(12, 'A', 10);
INSERT INTO orders VALUES ROW(13, 'B', 30), ROW(14, 'B', 30), ROW(15, 'X', 0);
REFRESH MATERIALIZED VIEW orders_maintenance_mv;

-- query 12
-- @skip_result_check=true
-- @expect_update_count=1
DELETE FROM orders WHERE id = 11;

-- query 13
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW orders_maintenance_mv;
CREATE TABLE refresh_checkpoints (
  phase VARCHAR NOT NULL,
  snapshot_id BIGINT NOT NULL,
  total_records BIGINT,
  publication VARCHAR
) WITH (format_version = 3);
INSERT INTO refresh_checkpoints
SELECT 'a8_source_before', s.snapshot_id, CAST(element_at(s.summary, 'total-records') AS BIGINT), CAST(NULL AS VARCHAR)
FROM "orders$snapshots" AS s JOIN "orders$refs" AS r ON s.snapshot_id = r.snapshot_id
WHERE r.name = 'main';

-- query 14
-- @result_contains=MV_MAINTENANCE_PREDECESSOR
shell: set -eu
target="$(python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_uri}' 'ns_${uuid0}' orders_maintenance_mv)"
checkpoint="${TMPDIR:-/tmp}/novarocks-a8-result-${uuid0}.json"
curl --silent --show-error --fail "$target" --output "$checkpoint"
python3 -c '
import json, sys
table = json.load(open(sys.argv[1]))["metadata"]
main = table["current-snapshot-id"]
assert table["refs"]["main"]["snapshot-id"] == main
current = next(s for s in table["snapshots"] if s["snapshot-id"] == main)
assert current["summary"]["novarocks.doc.v2.record.novarocks.mv~publication"]
print("MV_MAINTENANCE_PREDECESSOR")
' "$checkpoint"

-- query 15
-- @result_contains=RWM10A_SCHEMA_AND_REPLACE_OK
-- Spark compacts the existing files under the evolved schema and applies the old DV.
shell: set -eu
sql_file="$(mktemp "${TMPDIR:-/tmp}/novarocks-rwm10a-replace-XXXXXX.sql")"
trap 'rm -f "$sql_file"' EXIT
cat > "$sql_file" <<'SPARK_SQL'
ALTER TABLE ice_rest.ns_${uuid0}.orders ADD COLUMN optional_note STRING;
CALL ice_rest.system.rewrite_data_files(table => 'ns_${uuid0}.orders', options => map('rewrite-all', 'true'));
SPARK_SQL
"${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-sql.sh" "$sql_file"
printf 'RWM10A_SCHEMA_AND_REPLACE_OK\n'

-- query 16
SELECT s.operation, s.parent_id = p.snapshot_id AS direct_child,
       CAST(element_at(s.summary, 'total-records') AS BIGINT) < p.total_records AS applied_delete
FROM "orders$snapshots" AS s JOIN "orders$refs" AS r ON s.snapshot_id = r.snapshot_id
CROSS JOIN refresh_checkpoints AS p
WHERE r.name = 'main' AND p.phase = 'a8_source_before';

-- query 17
-- @skip_result_check=true
INSERT INTO refresh_checkpoints
SELECT 'a8_source_to', s.snapshot_id, CAST(element_at(s.summary, 'total-records') AS BIGINT), CAST(NULL AS VARCHAR)
FROM "orders$snapshots" AS s JOIN "orders$refs" AS r ON s.snapshot_id = r.snapshot_id
WHERE r.name = 'main';
SET SESSION novarocks_explain_detail = 'VERBOSE';

-- query 18
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW orders_maintenance_mv;

-- query 19
-- @result_contains=MV_METADATA_ONLY_PUBLICATION_CHAIN
shell: set -eu
target="$(python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_uri}' 'ns_${uuid0}' orders_maintenance_mv)"
checkpoint="${TMPDIR:-/tmp}/novarocks-a8-result-${uuid0}.json"
curl --silent --show-error --fail "$target" | python3 -c '
import json, sys
old = json.load(open(sys.argv[1]))["metadata"]
actual = json.load(sys.stdin)["metadata"]
assert actual["table-uuid"] == old["table-uuid"]
main = actual["current-snapshot-id"]
assert actual["refs"]["main"]["snapshot-id"] == main
snapshots = {s["snapshot-id"]: s for s in actual["snapshots"]}
current = snapshots[main]
previous = next(s for s in old["snapshots"] if s["snapshot-id"] == old["current-snapshot-id"])
assert snapshots[previous["snapshot-id"]] == previous
summary = current["summary"]
prior = previous["summary"]
publication = "novarocks.doc.v2.record.novarocks.mv~publication"
assert prior[publication] != summary[publication]
changes = ("added-data-files", "deleted-data-files", "added-delete-files", "removed-delete-files")
assert current["parent-snapshot-id"] == previous["snapshot-id"]
assert int(summary["total-records"]) == int(prior["total-records"])
assert all(int(summary.get(key, 0)) == 0 for key in changes)
print("MV_METADATA_ONLY_PUBLICATION_CHAIN")
' "$checkpoint"

-- query 20
-- @imv_equivalence_check=orders_maintenance_mv
SELECT customer, amount FROM orders_maintenance_mv ORDER BY customer, amount;

-- query 21
-- @skip_result_check=true
INSERT INTO orders (id, customer, amount) VALUES ROW(16, 'A', 10), ROW(17, 'B', 30);

-- query 22
-- @skip_result_check=true
-- @result_contains=MV refresh: FullReplace
-- @result_contains=MV optimizer cost AppendOnly:
-- @result_contains=exact change-window volume and source manifests
-- @result_contains=MV optimizer cost FullReplace:
-- @result_contains=complete source manifests
EXPLAIN REFRESH MATERIALIZED VIEW orders_maintenance_mv;

-- query 23
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW orders_maintenance_mv;
INSERT INTO refresh_checkpoints
SELECT 'a9_source_before', s.snapshot_id, CAST(element_at(s.summary, 'total-records') AS BIGINT), CAST(NULL AS VARCHAR)
FROM "orders$snapshots" AS s JOIN "orders$refs" AS r ON s.snapshot_id = r.snapshot_id
WHERE r.name = 'main';

-- query 24
-- @result_contains=MV_MAINTENANCE_PREDECESSOR
shell: set -eu
target="$(python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_uri}' 'ns_${uuid0}' orders_maintenance_mv)"
checkpoint="${TMPDIR:-/tmp}/novarocks-a9-result-${uuid0}.json"
curl --silent --show-error --fail "$target" --output "$checkpoint"
python3 -c '
import json, sys
table = json.load(open(sys.argv[1]))["metadata"]
main = table["current-snapshot-id"]
assert table["refs"]["main"]["snapshot-id"] == main
current = next(s for s in table["snapshots"] if s["snapshot-id"] == main)
assert current["summary"]["novarocks.doc.v2.record.novarocks.mv~publication"]
print("MV_MAINTENANCE_PREDECESSOR")
' "$checkpoint"

-- query 25
-- @skip_result_check=true
-- @expect_update_count=1
DELETE FROM orders WHERE id = 13;

-- query 26
-- @skip_result_check=true
ALTER TABLE orders EXECUTE optimize;

-- query 27
SELECT d.operation AS delete_operation, s.operation AS optimize_operation,
       d.parent_id = p.snapshot_id AS directly_after_refresh,
       COALESCE(CAST(element_at(d.summary, 'added-position-delete-files') AS BIGINT), 0) > 0 AS added_dv,
       CAST(element_at(s.summary, 'total-records') AS BIGINT) < p.total_records AS applied_delete
FROM "orders$snapshots" AS s JOIN "orders$refs" AS r ON s.snapshot_id = r.snapshot_id
JOIN "orders$snapshots" AS d ON s.parent_id = d.snapshot_id
CROSS JOIN refresh_checkpoints AS p
WHERE r.name = 'main' AND p.phase = 'a9_source_before';

-- query 28
-- @skip_result_check=true
-- @result_contains_any=MV refresh: ContentLocate
-- @result_contains_any=MV refresh: FullReplace
-- @result_contains=MV optimizer cost ContentLocate:
-- @result_contains=exact change-window volume, source and target manifests
-- @result_contains=MV optimizer cost FullReplace:
-- @result_contains=complete source manifests
EXPLAIN REFRESH MATERIALIZED VIEW orders_maintenance_mv;

-- query 29
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW orders_maintenance_mv;

-- query 30
-- @result_contains=MV_DATA_PUBLICATION_CHAIN
shell: set -eu
target="$(python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_uri}' 'ns_${uuid0}' orders_maintenance_mv)"
checkpoint="${TMPDIR:-/tmp}/novarocks-a9-result-${uuid0}.json"
curl --silent --show-error --fail "$target" | python3 -c '
import json, sys
old = json.load(open(sys.argv[1]))["metadata"]
actual = json.load(sys.stdin)["metadata"]
assert actual["table-uuid"] == old["table-uuid"]
main = actual["current-snapshot-id"]
assert actual["refs"]["main"]["snapshot-id"] == main
snapshots = {s["snapshot-id"]: s for s in actual["snapshots"]}
current = snapshots[main]
previous = next(s for s in old["snapshots"] if s["snapshot-id"] == old["current-snapshot-id"])
assert snapshots[previous["snapshot-id"]] == previous
summary = current["summary"]
prior = previous["summary"]
publication = "novarocks.doc.v2.record.novarocks.mv~publication"
write_session = "novarocks.write.session.v1"
stage_key = "novarocks.mv.full-refresh-stage.v1"
assert prior[publication] != summary[publication]
changes = ("added-data-files", "deleted-data-files", "added-delete-files", "removed-delete-files")
session = summary[write_session]
parent = snapshots[current["parent-snapshot-id"]]
if parent["snapshot-id"] == previous["snapshot-id"]:
    assert summary["operation"] in ("delete", "overwrite")
    assert int(summary.get("added-position-delete-files", 0)) > 0
else:
    stage = json.loads(parent["summary"][stage_key])
    assert parent["parent-snapshot-id"] == previous["snapshot-id"]
    assert parent["summary"]["operation"] == "delete" and summary["operation"] == "append"
    assert stage["version"] == 1
    assert stage["asserted_parent"] == previous["snapshot-id"]
    assert stage["delete_snapshot"] == parent["snapshot-id"]
    assert stage["append_snapshot"] == current["snapshot-id"]
    assert len(stage["operation_id"]) == 16
    assert bytes(stage["operation_id"]).hex() == session.replace("-", "")
    assert write_session not in parent["summary"] and publication not in parent["summary"]
    assert all(int(parent["summary"][key]) == 0 for key in (
        "total-records", "total-data-files", "total-delete-files"))
assert any(int(summary.get(key, 0)) > 0 for key in changes)
print("MV_DATA_PUBLICATION_CHAIN")
' "$checkpoint"

-- query 31
-- @imv_equivalence_check=orders_maintenance_mv
SELECT customer, amount FROM orders_maintenance_mv ORDER BY customer, amount;

-- query 32
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW orders_maintenance_mv;
DROP TABLE IF EXISTS ice_rest.ns_${uuid0}.refresh_checkpoints;
DROP TABLE ice_rest.ns_${uuid0}.orders;
DROP SCHEMA ice_rest.ns_${uuid0};

-- query 33
-- @cleanup=true
-- @skip_result_check=true
shell: rm -f "${TMPDIR:-/tmp}/novarocks-a8-result-${uuid0}.json" "${TMPDIR:-/tmp}/novarocks-a9-result-${uuid0}.json"
