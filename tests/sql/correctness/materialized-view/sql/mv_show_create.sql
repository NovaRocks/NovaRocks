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

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.show_create_base (
  id integer NOT NULL,
  value bigint
) WITH (format_version = 3);
INSERT INTO ${case_db}.show_create_base VALUES ROW(1, 10);
CREATE MATERIALIZED VIEW ${case_db}.show_create_mv
WITH (partitioning = ARRAY['id'], gc_enabled = false)
AS SELECT /* saved query body */ id,  value
FROM ${case_db}.show_create_base;
CREATE VIEW ${case_db}.show_create_view AS SELECT /* saved view body */ id
FROM ${case_db}.show_create_base;

-- query 2
-- @result_contains=CREATE MATERIALIZED VIEW
-- @result_contains=format = 'PARQUET'
-- @result_contains=format_version = 3
-- @result_contains=gc_enabled = FALSE
-- @result_contains=partitioning = ARRAY['id']
-- @result_not_contains=refresh_policy
-- @result_not_contains=refresh_paused
-- @result_not_contains=GRACE PERIOD
-- @result_contains=WHEN STALE INLINE
-- @result_contains=SELECT /* saved query body */ id,  value
-- @result_not_contains=extra_properties
SHOW CREATE MATERIALIZED VIEW ${case_db}.show_create_mv;

-- query 3
-- @result_contains=CREATE VIEW
-- @result_contains=SELECT /* saved view body */ id
SHOW CREATE VIEW ${case_db}.show_create_view;

-- query 4
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SHOW CREATE MATERIALIZED VIEW ${case_db}.show_create_base;

-- query 5
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SHOW CREATE MATERIALIZED VIEW ${case_db}.show_create_view;

-- query 6
-- @expect_trino_error=TABLE_NOT_FOUND,USER_ERROR
SHOW CREATE MATERIALIZED VIEW ${case_db}.missing_mv;

-- query 7
-- The public strategy is present even before the first S publication.
-- @result_contains=MV_READ_RECEIPTS_STRATEGY
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_public_view_read_receipts.py" strategy '${iceberg_rest_uri}' '${case_db}' show_create_mv absent INLINE

-- query 8
-- @skip_result_check=true
CREATE OR REPLACE MATERIALIZED VIEW ${case_db}.show_create_mv
GRACE PERIOD INTERVAL '1' DAY WHEN STALE FAIL
WITH (partitioning = ARRAY['id'], gc_enabled = false)
AS SELECT id, value FROM ${case_db}.show_create_base;

-- query 9
-- @result_contains=GRACE PERIOD INTERVAL '1 0:00:00' DAY TO SECOND
-- @result_contains=WHEN STALE FAIL
SHOW CREATE MATERIALIZED VIEW ${case_db}.show_create_mv;

-- query 10
-- @skip_result_check=true
CREATE OR REPLACE MATERIALIZED VIEW ${case_db}.show_create_mv
GRACE PERIOD INTERVAL '1' MINUTE
WITH (partitioning = ARRAY['id'], gc_enabled = false)
AS SELECT id, value FROM ${case_db}.show_create_base;
COMMENT ON COLUMN ${case_db}.show_create_mv.value IS 'retains the current policy';

-- query 11
-- @result_contains=GRACE PERIOD INTERVAL '0 0:01:00' DAY TO SECOND
-- @result_contains=WHEN STALE INLINE
SHOW CREATE MATERIALIZED VIEW ${case_db}.show_create_mv;

-- query 12
-- @skip_result_check=true
CREATE OR REPLACE MATERIALIZED VIEW ${case_db}.show_create_mv
GRACE PERIOD INTERVAL '0' SECOND WHEN STALE FAIL
WITH (partitioning = ARRAY['id'], gc_enabled = false)
AS SELECT id, value FROM ${case_db}.show_create_base;
REFRESH MATERIALIZED VIEW ${case_db}.show_create_mv;
INSERT INTO ${case_db}.show_create_base VALUES ROW(2, 20);

-- query 13
-- @result_contains=GRACE PERIOD INTERVAL '0 0:00:00' DAY TO SECOND
-- @result_contains=WHEN STALE FAIL
SHOW CREATE MATERIALIZED VIEW ${case_db}.show_create_mv;

-- query 14
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
SELECT * FROM ${case_db}.show_create_mv;

-- query 15
-- @skip_result_check=true
CREATE OR REPLACE MATERIALIZED VIEW ${case_db}.show_create_mv
WITH (partitioning = ARRAY['id'], gc_enabled = false)
AS SELECT id, value FROM ${case_db}.show_create_base;

-- query 16
-- @result_not_contains=GRACE PERIOD
-- @result_contains=WHEN STALE INLINE
SHOW CREATE MATERIALIZED VIEW ${case_db}.show_create_mv;

-- query 17
-- @skip_result_check=true
CREATE TABLE ${case_db}.route_source (amount BIGINT, stable_id BIGINT) WITH (format_version = 3);
INSERT INTO ${case_db}.route_source VALUES ROW(10, 1), ROW(20, 2);
CREATE MATERIALIZED VIEW ${case_db}.route_upstream GRACE PERIOD INTERVAL '0' SECOND WHEN STALE FAIL AS
SELECT sum(amount) AS total FROM ${case_db}.route_source;
REFRESH MATERIALIZED VIEW ${case_db}.route_upstream;
CREATE MATERIALIZED VIEW ${case_db}.route_downstream GRACE PERIOD INTERVAL '1' DAY AS
SELECT total FROM ${case_db}.route_upstream;
REFRESH MATERIALIZED VIEW ${case_db}.route_downstream;
INSERT INTO ${case_db}.route_source VALUES ROW(6, 3);

-- query 18
-- An upstream FAIL belongs to a named read of U, while D can serve its own
-- publication inside its grace period.
-- @skip_result_check=true
-- @result_rows_where=total=30
-- @result_rows_count=1
SELECT total FROM ${case_db}.route_downstream;

-- query 19
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
SELECT total FROM ${case_db}.route_upstream;

-- query 20
-- @skip_result_check=true
CREATE OR REPLACE MATERIALIZED VIEW ${case_db}.route_downstream AS
SELECT total FROM ${case_db}.route_upstream;

-- query 21
-- Expansion now directly reads the upstream MV and applies its FAIL policy.
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
SELECT total FROM ${case_db}.route_downstream;

-- query 22
-- @skip_result_check=true
CREATE MATERIALIZED VIEW ${case_db}.route_left GRACE PERIOD INTERVAL '0' SECOND WHEN STALE FAIL AS
SELECT CAST(1 AS BIGINT) AS k, total FROM ${case_db}.route_upstream;
REFRESH MATERIALIZED VIEW ${case_db}.route_left;
REFRESH MATERIALIZED VIEW ${case_db}.route_upstream;
CREATE MATERIALIZED VIEW ${case_db}.route_right GRACE PERIOD INTERVAL '0' SECOND WHEN STALE FAIL AS
SELECT CAST(1 AS BIGINT) AS k, total FROM ${case_db}.route_upstream;
REFRESH MATERIALIZED VIEW ${case_db}.route_right;
CREATE MATERIALIZED VIEW ${case_db}.route_diamond GRACE PERIOD INTERVAL '1' DAY WHEN STALE FAIL AS
SELECT l.total AS left_total, r.total AS right_total
FROM ${case_db}.route_left l JOIN ${case_db}.route_right r ON l.k = r.k;
REFRESH MATERIALIZED VIEW ${case_db}.route_diamond;

-- query 23
-- One stale diamond branch still binds to the older upstream endpoint.
-- @skip_result_check=true
-- @result_rows_where=row_count=1
-- @result_rows_expect=left_total=30
-- @result_rows_expect=right_total=36
-- @result_rows_count=1
SELECT count(*) AS row_count, max(left_total) AS left_total, max(right_total) AS right_total
FROM ${case_db}.route_diamond;

-- query 24
-- Evolve the source through its external catalog, outside FE's dependency guard.
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' '${case_db}' 'route_source' drop-column amount
python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' '${case_db}' 'route_source' add-column amount long

-- query 25
-- @skip_result_check=true
shell: set -eu
python3 - "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_public_view_read_receipts.py" '${iceberg_rest_uri}' '${case_db}' <<'PYTHON'
import json
import runpy
import sys

oracle, uri, namespace = sys.argv[1:]
helpers = runpy.run_path(oracle)
capture, read_json = helpers["capture"], helpers["read_json"]
upstream, left, right, diamond = [
    capture(uri, namespace, f"route_{name}") for name in ("upstream", "left", "right", "diamond")
]

def table_edges(view):
    return [
        (item["catalog"], item["namespace"], item["name"], item["uuid"], item["snapshot-id"], item["ref"])
        for item in view["refresh_state"]["source-states"] if item["type"] == "table"
    ]

def edge(view, snapshot):
    pointer = view["storage_pointer"]
    return ("ice_rest", pointer["namespace"], pointer["name"], view["storage_uuid"], snapshot, "main")

[old_edge] = table_edges(left)
old_snapshot = old_edge[4]
new_snapshot = upstream["storage_snapshot"]
assert old_snapshot != new_snapshot, (old_snapshot, new_snapshot)
assert old_edge == edge(upstream, old_snapshot), old_edge
assert table_edges(right) == [edge(upstream, new_snapshot)], table_edges(right)
assert sorted(table_edges(diamond)) == sorted([
    edge(left, left["storage_snapshot"]), edge(right, right["storage_snapshot"]),
]), table_edges(diamond)
upstream_name = upstream["storage_pointer"]["name"]
storage = read_json(uri, "v1", "namespaces", namespace, "tables", upstream_name)["metadata"]
old_summary = helpers["member"](storage["snapshots"], "snapshot-id", old_snapshot)["summary"]
assert old_summary[helpers["PUBLICATION"]] != upstream["publication_record"], old_summary
assert json.loads(old_summary["refresh-state"])["view-version-id"] == upstream["version"], old_summary

base = read_json(uri, "v1", "namespaces", namespace, "tables", "route_source")["metadata"]
current_schema = helpers["member"](base["schemas"], "schema-id", base["current-schema-id"])
new_id = helpers["member"](current_schema["fields"], "name", "amount")["id"]
old_ids = {
    field["id"] for schema in base["schemas"] if schema != current_schema
    for field in schema["fields"] if field["name"] == "amount"
}
assert len(old_ids) == 1 and new_id not in old_ids, (old_ids, new_id)
assert table_edges(upstream) == [
    ("ice_rest", [namespace], "route_source", base["table-uuid"], base["current-snapshot-id"], "main"),
], table_edges(upstream)
PYTHON

-- query 26
-- Inside the one-day grace period the reader sees the last published diamond.
-- @skip_result_check=true
-- @result_rows_where=row_count=1
-- @result_rows_expect=left_total=30
-- @result_rows_expect=right_total=36
-- @result_rows_count=1
SELECT count(*) AS row_count, max(left_total) AS left_total, max(right_total) AS right_total
FROM ${case_db}.route_diamond;

-- query 27
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS ${case_db}.route_diamond;
DROP MATERIALIZED VIEW IF EXISTS ${case_db}.route_right;
DROP MATERIALIZED VIEW IF EXISTS ${case_db}.route_left;
DROP MATERIALIZED VIEW IF EXISTS ${case_db}.route_downstream;
DROP MATERIALIZED VIEW IF EXISTS ${case_db}.route_upstream;
DROP TABLE IF EXISTS ${case_db}.route_source;
DROP VIEW IF EXISTS ${case_db}.show_create_view;
DROP MATERIALIZED VIEW IF EXISTS ${case_db}.show_create_mv;
DROP TABLE IF EXISTS ${case_db}.show_create_base;
