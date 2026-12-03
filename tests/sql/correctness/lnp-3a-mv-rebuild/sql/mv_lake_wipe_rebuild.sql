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
-- @tags=mv,iceberg,rest,minio,lnp-3a,native-rebuild
-- Verify physical publication recovery and stale reads across a normal FE restart.
-- Whole-Store recovery is exercised by the preconfigured native System fixture.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.orders (
  k1 INT NOT NULL,
  v1 BIGINT
) WITH (format_version = 3);
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES ROW(1, 10), ROW(2, 20);
USE ice_rest.ns_${uuid0};
CREATE MATERIALIZED VIEW orders_mv WITH (primary_key = ARRAY['k1']) AS SELECT k1, v1 FROM orders;
REFRESH MATERIALIZED VIEW orders_mv;

-- query 2
-- @retry_count=30
-- @retry_interval_ms=500
SELECT k1, v1 FROM orders_mv ORDER BY k1;

-- query 3
-- @skip_result_check=true
ALTER MATERIALIZED VIEW orders_mv SET PROPERTIES gc_enabled = false;

-- query 4
-- @restart_fe_after_step=true
-- @skip_result_check=true
SELECT 1;

-- query 5
-- The published result is still there, read from the lake by the new process.
-- @retry_count=40
-- @retry_interval_ms=250
SELECT k1, v1 FROM ice_rest.ns_${uuid0}.orders_mv ORDER BY k1;

-- query 6
-- Execute a scan of the recovered private storage while the source is unchanged.
-- @skip_result_check=true
-- @result_contains=SCAN ns_${uuid0}.__novarocks_mv_storage_
-- @result_not_contains=SCAN ns_${uuid0}.orders
USE ice_rest.ns_${uuid0};
EXPLAIN ANALYZE SELECT k1, v1 FROM orders_mv ORDER BY k1;

-- query 7
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES ROW(3, 30);

-- query 8
-- The source advanced. Execute the expanded definition before refreshing S.
-- @skip_result_check=true
-- @result_contains=SCAN ns_${uuid0}.orders
-- @result_not_contains=SCAN ns_${uuid0}.__novarocks_mv_storage_
EXPLAIN ANALYZE SELECT k1, v1 FROM orders_mv ORDER BY k1;

-- query 9
-- The named view now sees the inserted row through its expanded definition.
SELECT k1, v1 FROM orders_mv ORDER BY k1;

-- query 10
-- @result_contains=MV_OLD_PUBLICATION_PRESERVED
shell: set -eu
target="$(python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_uri}' 'ns_${uuid0}' orders_mv)"
curl --silent --show-error --max-time 15 --fail "$target" | python3 -c '
import json
import sys
meta = json.load(sys.stdin)["metadata"]
publication = "novarocks.doc.v2.record.novarocks.mv~publication"
publications = [snap for snap in meta["snapshots"] if publication in snap["summary"]]
assert len(publications) == 1
(current,) = [snap for snap in meta["snapshots"] if snap["snapshot-id"] == meta["current-snapshot-id"]]
assert current == publications[0] and int(current["summary"]["total-records"]) == 2
assert meta["properties"]["gc.enabled"] == "false"
print("MV_OLD_PUBLICATION_PRESERVED")
'

-- query 11
-- @skip_result_check=true
-- @result_not_contains=ExplicitRebuildRequired
EXPLAIN REFRESH MATERIALIZED VIEW ice_rest.ns_${uuid0}.orders_mv;

-- query 12
-- @skip_result_check=true
-- @result_contains=SCAN ns_${uuid0}.__novarocks_mv_storage_
-- @result_not_contains=SCAN ns_${uuid0}.orders
REFRESH MATERIALIZED VIEW orders_mv;
EXPLAIN ANALYZE SELECT k1, v1 FROM orders_mv ORDER BY k1;

-- query 13
SELECT k1, v1 FROM orders_mv ORDER BY k1;

-- query 14
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS ice_rest.ns_${uuid0}.orders_mv;
DROP TABLE IF EXISTS ice_rest.ns_${uuid0}.orders;
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0};
