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

-- @order_sensitive=true
-- Test Point: an incremental aggregate MV crosses an Iceberg OPTIMIZE replace
-- snapshot and still accounts for the append before and after the rewrite.
-- Projection MVs also cross a DELETE followed by a physical rewrite of the live rows.
-- Method: initial REFRESH, append a second batch, OPTIMIZE the base table,
-- append a third batch, then REFRESH and compare with the base aggregate.
-- Scope: native FE/BE writer, DML, OPTIMIZE and IMV refresh lifecycle.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.fact (
  id BIGINT NOT NULL,
  region VARCHAR,
  amount BIGINT
) WITH (format_version = 3);
USE ice_rest.ns_${uuid0};
INSERT INTO fact VALUES ROW(1, 'east', 10);
CREATE MATERIALIZED VIEW fact_mv_${uuid0} AS SELECT region, COUNT(*) AS c, SUM(amount) AS s
FROM fact
GROUP BY region;
REFRESH MATERIALIZED VIEW fact_mv_${uuid0};

-- query 2
-- @skip_result_check=true
INSERT INTO fact VALUES ROW(2, 'west', 5);

-- query 3
ALTER TABLE fact EXECUTE optimize;

-- query 4
-- @skip_result_check=true
INSERT INTO fact VALUES ROW(3, 'east', 7);
REFRESH MATERIALIZED VIEW fact_mv_${uuid0};

-- query 5
-- @imv_equivalence_check=fact_mv_${uuid0}
SELECT region, c, s
FROM fact_mv_${uuid0}
ORDER BY region;

-- query 6
-- @skip_result_check=true
CREATE MATERIALIZED VIEW zero_grace GRACE PERIOD INTERVAL '0' SECOND WHEN STALE FAIL AS SELECT id FROM fact;
CREATE MATERIALIZED VIEW one_day GRACE PERIOD INTERVAL '1' DAY WHEN STALE FAIL AS SELECT id FROM fact;
REFRESH MATERIALIZED VIEW zero_grace;
REFRESH MATERIALIZED VIEW one_day;
ALTER TABLE fact EXECUTE optimize;

-- query 7
-- @skip_result_check=true
-- @result_contains=SOURCE_VERIFIED
shell: set -eu
PYTHONPATH="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures" python3 - '${iceberg_rest_uri}' 'ns_${uuid0}' <<'PYTHON'
import sys
from iceberg_table import Table

table = Table(*sys.argv[1:], "fact")
base = table.metadata()
head = base["current-snapshot-id"]
by_id = {s["snapshot-id"]: s for s in base["snapshots"]}
assert by_id[head]["summary"]["operation"] == "replace"
assert by_id[head]["parent-snapshot-id"] != head
print("SOURCE_VERIFIED")
PYTHON

-- query 8
-- @skip_result_check=true
-- @result_rows_where=matched=3
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' AND name IN ('fact_mv_${uuid0}', 'zero_grace', 'one_day')
  AND freshness = 'FRESH';

-- query 9
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.fact_mv_${uuid0},publications=3,view=true,full-refreshes=2
REFRESH MATERIALIZED VIEW fact_mv_${uuid0};

-- query 10
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.fact_mv_${uuid0},publications=3,view=true,full-refreshes=2
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW fact_mv_${uuid0};

-- query 11
-- @skip_result_check=true
-- @result_contains=SOURCE_VERIFIED
shell: set -eu
PYTHONPATH="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures" python3 - '${iceberg_rest_uri}' 'ns_${uuid0}' <<'PYTHON'
import sys
from iceberg_table import Table

table = Table(*sys.argv[1:], "fact")
base = table.metadata()
head = base["current-snapshot-id"]
by_id = {s["snapshot-id"]: s for s in base["snapshots"]}
previous = by_id[head]["parent-snapshot-id"]
target = by_id[previous]["parent-snapshot-id"]
table.commit(base, [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": head}],
             [{"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": target}])
assert table.metadata()["current-snapshot-id"] == target
print("SOURCE_VERIFIED")
PYTHON

-- query 12
-- @skip_result_check=true
-- @result_rows_where=matched=3
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' AND name IN ('fact_mv_${uuid0}', 'zero_grace', 'one_day')
  AND freshness = 'STALE';

-- query 13
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
SELECT * FROM zero_grace;

-- query 14
-- @skip_result_check=true
-- @result_rows_where=n=3
-- @result_rows_expect=total=6
-- @result_rows_count=1
SELECT count(*) AS n, sum(id) AS total FROM one_day;

-- query 15
-- @skip_result_check=true
INSERT INTO fact VALUES (4, 'west', 9);

-- query 16
-- @skip_result_check=true
-- @result_rows_where=matched=2
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' AND name IN ('zero_grace', 'one_day')
  AND freshness = 'STALE';

-- query 17
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
SELECT * FROM zero_grace;

-- query 18
-- @skip_result_check=true
-- @result_not_contains=rewritten with mv:
EXPLAIN SELECT id FROM fact;

-- query 19
-- @skip_result_check=true
-- @result_rows_where=n=3
-- @result_rows_expect=total=6
-- @result_rows_count=1
SELECT count(*) AS n, sum(id) AS total FROM one_day;

-- query 20
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.zero_grace,publications=2,view=true,full-refreshes=2,full-refresh-last=true
REFRESH MATERIALIZED VIEW zero_grace;

-- query 21
-- @skip_result_check=true
-- @result_rows_where=n=3
-- @result_rows_expect=total=7
-- @result_rows_count=1
SELECT count(*) AS n, sum(id) AS total FROM zero_grace;

-- query 22
-- @skip_result_check=true
INSERT INTO fact VALUES (5, 'east', 11);
INSERT INTO fact VALUES (6, 'east', 13);

-- query 23
-- @skip_result_check=true
-- @result_contains=SOURCE_VERIFIED
shell: set -eu
PYTHONPATH="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures" python3 - '${iceberg_rest_uri}' 'ns_${uuid0}' <<'PYTHON'
import sys
from iceberg_table import Table

table = Table(*sys.argv[1:], "fact")
base = table.metadata()
head = base["current-snapshot-id"]
by_id = {s["snapshot-id"]: s for s in base["snapshots"]}
middle = by_id[head]["parent-snapshot-id"]
table.commit(base, [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": head}],
             [{"action": "remove-snapshots", "snapshot-ids": [middle]}])
after = table.metadata()
assert after["current-snapshot-id"] == head
assert middle not in [s["snapshot-id"] for s in after["snapshots"]]
print("SOURCE_VERIFIED")
PYTHON

-- query 24
-- @skip_result_check=true
-- @result_rows_where=matched=1
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' AND name IN ('zero_grace')
  AND freshness = 'STALE';

-- query 25
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
SELECT * FROM zero_grace;

-- query 26
-- @skip_result_check=true
-- @result_not_contains=rewritten with mv:
EXPLAIN SELECT id FROM fact;

-- query 27
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.zero_grace,publications=3,view=true,full-refreshes=3,full-refresh-last=true
REFRESH MATERIALIZED VIEW zero_grace;

-- query 28
-- @skip_result_check=true
-- @result_rows_where=n=5
-- @result_rows_expect=total=18
-- @result_rows_count=1
SELECT count(*) AS n, sum(id) AS total FROM zero_grace;

-- query 29
-- Each delete touches a different file and leaves live rows in that file.
-- The two rows projected as 32 have distinct keys.
-- @skip_result_check=true
SET SESSION novarocks_enable_materialized_view_rewrite = false;
CREATE TABLE mixed_small (rid BIGINT NOT NULL, k BIGINT) WITH (format_version = 3);
INSERT INTO mixed_small VALUES (1, 30), (2, 31);
INSERT INTO mixed_small VALUES (3, 32), (4, 33), (5, 32);
DELETE FROM mixed_small WHERE rid = 1;
CREATE MATERIALIZED VIEW mixed_small_mv AS SELECT k FROM mixed_small;

CREATE TABLE mixed_bg (
  rid BIGINT NOT NULL, k BIGINT, include_row BOOLEAN, payload VARCHAR, p BIGINT
) WITH (format_version = 3, partitioning = ARRAY['p']);
INSERT INTO mixed_bg
SELECT -id, CAST(NULL AS BIGINT), false, to_hex(sha256(to_utf8(CAST(id AS VARCHAR)))), 0
FROM TABLE(sequence(1, 4096)) AS cold(id);
INSERT INTO mixed_bg VALUES (1, 30, true, 'a', 1), (2, 31, true, 'b', 1);
INSERT INTO mixed_bg VALUES (3, 32, true, 'c', 1), (4, 33, true, 'd', 1), (5, 32, true, 'e', 1);
DELETE FROM mixed_bg WHERE rid = 1;
CREATE MATERIALIZED VIEW mixed_bg_mv AS SELECT k FROM mixed_bg WHERE include_row;
CREATE TABLE files_before (p BIGINT, file_path VARCHAR, records BIGINT);
INSERT INTO files_before
SELECT f."partition".p, f.file_path, f.record_count FROM "mixed_bg$files" AS f WHERE f.content = 0;

-- query 30
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.mixed_small_mv,publications=1,view=true,full-refreshes=1,source=mixed_small,logical-rows=4
REFRESH MATERIALIZED VIEW mixed_small_mv;

-- query 31
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.mixed_bg_mv,publications=1,view=true,full-refreshes=1,source=mixed_bg,logical-rows=4
REFRESH MATERIALIZED VIEW mixed_bg_mv;

-- query 32
-- @imv_equivalence_check=mixed_small_mv
SELECT k FROM mixed_small_mv ORDER BY k;

-- query 33
-- @imv_equivalence_check=mixed_bg_mv
SELECT k FROM mixed_bg_mv ORDER BY k;

-- query 34
-- The background is a single current-spec file. The changed partition has two files.
SELECT p, count(*) AS data_files, sum(records) AS physical_rows
FROM files_before GROUP BY p ORDER BY p;

-- query 35
-- @skip_result_check=true
-- @expect_update_count=1
DELETE FROM mixed_small WHERE rid = 3;

-- query 36
-- @skip_result_check=true
-- @expect_update_count=1
DELETE FROM mixed_bg WHERE rid = 3;

-- query 37
ALTER TABLE mixed_small EXECUTE optimize;

-- query 38
ALTER TABLE mixed_bg EXECUTE optimize;

-- query 39
-- Match the saved physical paths, including the untouched background file.
SELECT f."partition".p AS part_id, count(*) AS data_files, sum(f.record_count) AS physical_rows,
       count(b.file_path) AS unchanged_files
FROM "mixed_bg$files" AS f LEFT JOIN files_before AS b ON f.file_path = b.file_path
WHERE f.content = 0 GROUP BY f."partition".p ORDER BY part_id;

-- query 40
-- @result_contains_any=MV refresh: ContentLocate
-- @result_contains_any=MV refresh: FullReplace
-- @result_contains=MV optimizer cost ContentLocate:
-- @result_contains=MV optimizer cost FullReplace:
EXPLAIN REFRESH MATERIALIZED VIEW mixed_small_mv;

-- query 41
-- @result_contains=MV refresh: ContentLocate
-- @result_contains=MV optimizer cost ContentLocate:
-- @result_contains=exact change-window volume, source and target manifests
-- @result_contains=MV optimizer cost FullReplace:
-- @result_contains=complete source manifests
EXPLAIN REFRESH MATERIALIZED VIEW mixed_bg_mv;

-- query 42
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW mixed_small_mv;

-- query 43
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.mixed_bg_mv,publications=2,view=true,full-refreshes=1,source=mixed_bg,logical-rows=3,delete-files-min=1
REFRESH MATERIALIZED VIEW mixed_bg_mv;

-- query 44
-- @imv_equivalence_check=mixed_small_mv
SELECT k FROM mixed_small_mv ORDER BY k;

-- query 45
-- @imv_equivalence_check=mixed_bg_mv
SELECT k FROM mixed_bg_mv ORDER BY k;

-- query 46
-- Pair both publications with the exact endpoints of the DELETE then REPLACE window.
-- Only the small input may have a staged full refresh as its second publication.
-- @result_contains=WINDOW_PUBLICATIONS_VERIFIED
shell: set -eu
PYTHONPATH="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures" python3 - '${iceberg_rest_uri}' 'ns_${uuid0}' <<'PYTHON'
import base64, json, sys
from iceberg_table import Table
from mv_view_storage import storage_target

rest, namespace = sys.argv[1:]
record = "novarocks.doc.v2.record.novarocks.mv~publication"

def history(name):
    table = Table(rest, namespace, name).metadata()
    head = table["current-snapshot-id"]
    assert table["refs"]["main"]["snapshot-id"] == head
    snapshots = {s["snapshot-id"]: s for s in table["snapshots"]}
    return table["table-uuid"], snapshots, snapshots[head]

def publication(snapshot, rows):
    summary = snapshot["summary"]
    encoded = summary[record].split(".")[2]
    payload = base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4))
    assert len(payload) == 27 and payload[0] == 7
    assert int.from_bytes(payload[17:25], "big") == rows
    assert payload[25:] == b"\x18\x00"
    state, = json.loads(summary["refresh-state"])["source-states"]
    assert state["ref"] == "main"
    return payload[1:17].hex(), state["uuid"], state["snapshot-id"]

for name in ("mixed_small", "mixed_bg"):
    uuid, source, end = history(name)
    deletion = source[end["parent-snapshot-id"]]
    start = source[deletion["parent-snapshot-id"]]
    assert [s["summary"]["operation"] for s in (start, deletion, end)] == ["delete", "delete", "replace"]
    assert int(deletion["summary"]["added-position-delete-files"]) > 0
    assert int(end["summary"]["total-records"]) < int(start["summary"]["total-records"])
    _, storage = storage_target(rest, namespace, name + "_mv")
    _, target, current = history(storage)
    previous, = [s for s in target.values() if s is not current and record in s["summary"]]
    prior, old_uuid, old_id = publication(previous, 4)
    published, new_uuid, new_id = publication(current, 3)
    assert prior != published and old_uuid == new_uuid == uuid
    assert old_id == start["snapshot-id"] and new_id == end["snapshot-id"]
    summary = current["summary"]
    parent = target[current["parent-snapshot-id"]]
    if parent is previous:
        assert summary["operation"] in ("delete", "overwrite")
        assert int(summary["added-position-delete-files"]) > 0
    else:
        assert name == "mixed_small" and parent["parent-snapshot-id"] == previous["snapshot-id"]
        assert parent["summary"]["operation"] == "delete" and summary["operation"] == "append"
        stage = json.loads(parent["summary"]["novarocks.mv.full-refresh-stage.v1"])
        assert stage["asserted_parent"] == previous["snapshot-id"]
        assert stage["delete_snapshot"] == parent["snapshot-id"] and stage["append_snapshot"] == current["snapshot-id"]
    print(name, "publication", published, summary["operation"])
print("WINDOW_PUBLICATIONS_VERIFIED")
PYTHON

-- query 47
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS mixed_bg_mv;
DROP MATERIALIZED VIEW IF EXISTS mixed_small_mv;
DROP TABLE IF EXISTS files_before;
DROP TABLE IF EXISTS mixed_bg;
DROP TABLE IF EXISTS mixed_small;
DROP MATERIALIZED VIEW IF EXISTS one_day;
DROP MATERIALIZED VIEW IF EXISTS zero_grace;
DROP MATERIALIZED VIEW fact_mv_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.fact ;
DROP SCHEMA ice_rest.ns_${uuid0};
