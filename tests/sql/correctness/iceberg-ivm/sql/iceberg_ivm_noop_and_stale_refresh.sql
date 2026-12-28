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
-- 1. Read the definition before its first refresh and confirm S has no main snapshot.
-- 2. Confirm a no-op refresh with the same source snapshot leaves S unchanged.
-- 3. Confirm a forced full refresh republishes the unchanged source.
-- 4. Read new qualifying rows from the source while S still has the previous publication.
-- 5. Confirm the refreshed result contains only rows matching the MV predicate.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.orders (
  order_id INT,
  amount BIGINT,
  region VARCHAR
) WITH (format_version = 3);
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES
  ROW(1, 10, 'east'),
  ROW(2, 20, 'west'),
  ROW(3, 0, 'skip');

USE ice_rest.ns_${uuid0};

CREATE MATERIALIZED VIEW orders_mv GRACE PERIOD INTERVAL '0' SECOND AS SELECT order_id, amount, region
FROM orders
WHERE amount > 0;

-- query 2
SELECT order_id, amount, region FROM orders_mv ORDER BY order_id;

-- query 3
-- @result_contains=ORDERS_STORAGE_UNPUBLISHED
shell: set -eu
target="$(python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_uri}' 'ns_${uuid0}' orders_mv)"
curl --silent --show-error --fail "$target" | python3 -c '
import json, sys
storage = json.load(sys.stdin)["metadata"]
assert storage.get("current-snapshot-id") in (None, -1)
assert "main" not in storage.get("refs", {})
print("ORDERS_STORAGE_UNPUBLISHED")
'

-- query 4
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW orders_mv;

-- query 5
SELECT order_id, amount, region FROM orders_mv ORDER BY order_id;

-- query 6
-- @skip_result_check=true
-- @result_contains=MV refresh: NoChange
EXPLAIN REFRESH MATERIALIZED VIEW orders_mv;

-- query 7
-- @skip_result_check=true
-- @expect_update_count=0
-- @mv_rest_document_graph=ns_${uuid0}.orders_mv,publications=1,view=true,table-commits=3,full-refreshes=1,source=orders,logical-rows=2
REFRESH MATERIALIZED VIEW orders_mv;

-- query 8
-- @skip_result_check=true
SET SESSION ice_rest.incremental_refresh_enabled = false;

-- query 9
-- Without incremental refresh, even an unchanged source is recomputed.
-- @skip_result_check=true
-- @result_contains=MV refresh: FullReplace
-- @result_contains=Reason: IncrementalRefreshDisabled
EXPLAIN REFRESH MATERIALIZED VIEW orders_mv;

-- query 10
-- @skip_result_check=true
-- @expect_update_count=2
-- @mv_rest_document_graph=ns_${uuid0}.orders_mv,publications=2,view=true,table-commits=4,full-refreshes=2,source=orders,full-refresh-last=true,logical-rows=2
REFRESH MATERIALIZED VIEW orders_mv;

-- query 11
-- @result_contains=ORDERS_PUBLICATION_CAPTURED
shell: set -eu
target="$(python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_uri}' 'ns_${uuid0}' orders_mv)"
checkpoint="${TMPDIR:-/tmp}/novarocks-orders-publication-${uuid0}"
curl --silent --show-error --fail "$target" | python3 -c '
import json, sys
response = json.load(sys.stdin)
storage = response["metadata"]
current = storage["refs"]["main"]["snapshot-id"]
assert current == storage["current-snapshot-id"]
publication = next(s for s in storage["snapshots"] if s["snapshot-id"] == current)
assert publication["summary"]["novarocks.doc.v2.record.novarocks.mv~publication"]
print(response["metadata-location"])
' > "$checkpoint"
echo ORDERS_PUBLICATION_CAPTURED

-- query 12
SELECT order_id, amount, region FROM orders_mv ORDER BY order_id;

-- query 13
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES
  ROW(4, 40, 'north'),
  ROW(5, 0, 'skip');

-- query 14
SELECT order_id, amount, region FROM orders_mv ORDER BY order_id;

-- query 15
-- @result_contains=ORDERS_PUBLICATION_UNCHANGED
shell: set -eu
target="$(python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_uri}' 'ns_${uuid0}' orders_mv)"
checkpoint="${TMPDIR:-/tmp}/novarocks-orders-publication-${uuid0}"
current="$(curl --silent --show-error --fail "$target" | jq -er '."metadata-location"')"
test "$current" = "$(cat "$checkpoint")"
echo ORDERS_PUBLICATION_UNCHANGED

-- query 16
-- @mv_rest_document_graph=ns_${uuid0}.orders_mv,publications=2,view=true,table-commits=4,full-refreshes=2,logical-rows=2
-- @skip_result_check=true
-- @result_contains=MV refresh: FullReplace
EXPLAIN REFRESH MATERIALIZED VIEW orders_mv;

-- query 17
-- @skip_result_check=true
-- @expect_update_count=3
-- @mv_rest_document_graph=ns_${uuid0}.orders_mv,publications=3,view=true,table-commits=5,full-refreshes=3,source=orders,full-refresh-last=true,logical-rows=3,total-records=3
REFRESH MATERIALIZED VIEW orders_mv;

-- query 18
SELECT order_id, amount, region FROM orders_mv ORDER BY order_id;

-- query 19
-- @skip_result_check=true
RESET SESSION ice_rest.incremental_refresh_enabled;

-- query 20
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW orders_mv;
DROP TABLE ice_rest.ns_${uuid0}.orders ;
DROP SCHEMA ice_rest.ns_${uuid0};

-- query 21
-- @cleanup=true
-- @skip_result_check=true
shell: rm -f "${TMPDIR:-/tmp}/novarocks-orders-publication-${uuid0}"
