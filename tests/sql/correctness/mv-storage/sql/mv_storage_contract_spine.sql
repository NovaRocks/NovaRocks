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
-- The aggregate storage contract against the product topology.
-- CREATE records the bound source, first refresh publishes a visible result,
-- and a cheap base query rewrites onto it. After restart, before the first
-- scan, the frontend reads and manages the same view from the lake. Three former private
-- management calls stay retired. An ordinary full refresh publishes again.
-- The external-refresh-and-cold-recovery and concurrent-external-refresh System
-- scenarios exercise dispatch faults, original request evidence, and T/S continuation.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};

-- query 2
-- @skip_result_check=true
CREATE TABLE ice_rest.ns_${uuid0}.orders (
  region VARCHAR,
  channel VARCHAR,
  amount BIGINT
) WITH (format_version = 3);

-- query 3
-- Four groups over a few thousand rows, so the aggregate view is a decisive
-- cost win and the rewrite proof below does not turn on file layout.
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.orders
SELECT
  CASE WHEN n % 2 = 0 THEN 'east' ELSE 'west' END,
  CASE WHEN n % 3 = 0 THEN 'online' ELSE 'store' END,
  CAST(n % 100 AS BIGINT)
FROM TABLE(sequence(1, 4000)) t(n);

-- query 4
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};
SET SESSION novarocks_enable_materialized_view_rewrite = true;

-- query 5
-- @skip_result_check=true
CREATE MATERIALIZED VIEW orders_rollup AS SELECT region, channel, SUM(amount) AS total, COUNT(*) AS rows_in
FROM orders
GROUP BY region, channel;

-- query 6
-- CREATE writes the lake documents and the inventory exposes the bound source.
-- @skip_result_check=true
-- @result_contains=orders_rollup
-- @result_rows_where=name=orders_rollup
-- @result_rows_count=1
-- @result_rows_expect=base_identity_matches=true
-- @result_rows_expect=manageability=MANAGEABLE
SELECT name, manageability, base_tables[1] = concat(catalog_name, '.', schema_name, '.orders') AS base_identity_matches FROM system.runtime.materialized_view_states WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' AND name = 'orders_rollup';

-- query 7
-- @result_contains=SUM(amount)
-- @skip_result_check=true
SELECT definition FROM system.metadata.materialized_views WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' AND name = 'orders_rollup';

-- query 8
-- A missing first publication must not evict the candidate created by local DDL.
-- @order_sensitive=false
-- @explain_not_contains=rewritten with mv:
SELECT region, channel, SUM(amount) AS total FROM orders GROUP BY region, channel;

-- query 9
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW orders_rollup;

-- query 10
SELECT region, channel, total, rows_in FROM orders_rollup ORDER BY region, channel;

-- query 11
-- @order_sensitive=false
-- @explain_contains=rewritten with mv: orders_rollup
SELECT region, channel, SUM(amount) AS total FROM orders GROUP BY region, channel;

-- query 12
-- @restart_fe_after_step=true
-- @skip_result_check=true
SELECT 1;

-- query 13
-- @tags=test-capability:mv-index-first-scan-hold
-- @retry_count=40
-- @retry_interval_ms=250
SELECT region, channel, total, rows_in
FROM ice_rest.ns_${uuid0}.orders_rollup
ORDER BY region, channel;

-- query 14
-- The restart replaced the session with a new connection, so the statements
-- below name their catalog again rather than relying on a session that no
-- longer exists.
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};
SET SESSION novarocks_enable_materialized_view_rewrite = true;

-- query 15
-- @skip_result_check=true
-- @result_contains=SCAN ns_${uuid0}.__novarocks_mv_storage_
-- @result_not_contains=SCAN ns_${uuid0}.orders
EXPLAIN ANALYZE SELECT region, channel, total, rows_in FROM orders_rollup ORDER BY region, channel;

-- query 16
-- @order_sensitive=false
-- @explain_not_contains=rewritten with mv:
SELECT region, channel, SUM(amount) AS total FROM orders GROUP BY region, channel;

-- query 17
-- @skip_result_check=true
-- @result_contains=SCAN ns_${uuid0}.orders
-- @result_not_contains=SCAN ns_${uuid0}.__novarocks_mv_storage_
EXPLAIN ANALYZE SELECT region, channel, SUM(amount) AS total FROM orders GROUP BY region, channel;

-- query 18
-- The restarted process reads the same binding from the lake.
-- @retry_count=40
-- @retry_interval_ms=250
-- @skip_result_check=true
-- @result_rows_where=name=orders_rollup
-- @result_rows_count=1
-- @result_rows_expect=manageability=MANAGEABLE
-- @result_rows_expect=base_identity_matches=true
SELECT name, manageability, base_tables[1] = concat(catalog_name, '.', schema_name, '.orders') AS base_identity_matches
FROM system.runtime.materialized_view_states
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' AND name = 'orders_rollup';

-- query 19
-- @skip_result_check=true
-- @result_contains=MV_PUBLICATION_CAPTURE
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_public_view_read_receipts.py" capture '${iceberg_rest_uri}' 'ns_${uuid0}' orders_rollup "${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-publication/${uuid0}/orders_rollup"

-- query 20
-- @skip_result_check=true
-- @expect_error=Procedure not registered: system.novarocks_mv_management_status
CALL novarocks_mv_management_status('ice_rest', 'ns_${uuid0}', 'orders_rollup');

-- query 21
-- @skip_result_check=true
-- @expect_error=Procedure not registered: system.novarocks_mv_resume_management
CALL novarocks_mv_resume_management('ice_rest', 'ns_${uuid0}', 'orders_rollup', 'retired', 'retired', 'retired');

-- query 22
-- @skip_result_check=true
-- @expect_error=Procedure not registered: system.novarocks_mv_set_owner
CALL novarocks_mv_set_owner('ice_rest', 'ns_${uuid0}', 'orders_rollup', 'retired');

-- query 23
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER MATERIALIZED VIEW orders_rollup EXECUTE rebuild;

-- query 24
-- @skip_result_check=true
-- @result_contains=MANAGEABLE
-- @mv_rest_document_graph=ns_${uuid0}.orders_rollup,publications=1,view=true,slot-changes=0,table-commits=2,full-refreshes=1
SELECT * FROM system.runtime.materialized_view_states WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}';

-- query 25
-- @skip_result_check=true
-- @result_contains=MV refresh: NoChange
EXPLAIN REFRESH MATERIALIZED VIEW orders_rollup;

-- query 26
-- @skip_result_check=true
-- @expect_update_count=0
-- @mv_rest_document_graph=ns_${uuid0}.orders_rollup,publications=1,view=true,table-commits=2,full-refreshes=1,source=orders,logical-rows=4
REFRESH MATERIALIZED VIEW orders_rollup;

-- query 27
-- @skip_result_check=true
SET SESSION ice_rest.incremental_refresh_enabled = false;

-- query 28
-- @skip_result_check=true
-- @result_contains=MV refresh: NoChange
-- @result_contains=Aggregate state write: None
-- @result_contains=Aggregate result publication: NoChange
EXPLAIN REFRESH MATERIALIZED VIEW orders_rollup;

-- query 29
-- @skip_result_check=true
-- @expect_update_count=0
-- @mv_rest_document_graph=ns_${uuid0}.orders_rollup,publications=1,view=true,table-commits=2,full-refreshes=1,source=orders,logical-rows=4
REFRESH MATERIALIZED VIEW orders_rollup;

-- query 30
-- @skip_result_check=true
-- @result_contains=MV_PUBLICATION_UNCHANGED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_public_view_read_receipts.py" unchanged '${iceberg_rest_uri}' 'ns_${uuid0}' orders_rollup "${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-publication/${uuid0}/orders_rollup"

-- query 31
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES ROW('east', 'online', 1000), ROW('west', 'store', 2000);

-- query 32
-- @skip_result_check=true
-- @result_contains=MV refresh: FullReplace
-- @result_contains=Aggregate state write: Complete
-- @result_contains=Aggregate result publication: Replace
EXPLAIN REFRESH MATERIALIZED VIEW orders_rollup;

-- query 33
-- @skip_result_check=true
-- @expect_update_count=4
-- @mv_rest_document_graph=ns_${uuid0}.orders_rollup,publications=2,view=true,table-commits=3,full-refreshes=2,source=orders,logical-rows=4,full-refresh-last=true
REFRESH MATERIALIZED VIEW orders_rollup;

-- query 34
-- @skip_result_check=true
-- @result_contains=MV_PUBLICATION_REPLACE
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_public_view_read_receipts.py" replace '${iceberg_rest_uri}' 'ns_${uuid0}' orders_rollup "${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-publication/${uuid0}/orders_rollup"

-- query 35
-- @skip_result_check=true
RESET SESSION ice_rest.incremental_refresh_enabled;

-- query 36
-- @skip_result_check=true
-- @result_contains=MV refresh: NoChange
EXPLAIN REFRESH MATERIALIZED VIEW orders_rollup;

-- query 37
-- @skip_result_check=true
-- @expect_update_count=0
-- @mv_rest_document_graph=ns_${uuid0}.orders_rollup,publications=2,view=true,table-commits=3,full-refreshes=2,source=orders,logical-rows=4,full-refresh-last=true
REFRESH MATERIALIZED VIEW orders_rollup;

-- query 38
-- @skip_result_check=true
SET SESSION novarocks_enable_materialized_view_rewrite = false;

-- query 39
SELECT region, channel, total, rows_in FROM orders_rollup ORDER BY region, channel;

-- query 40
SELECT region, channel, SUM(amount) AS total, COUNT(*) AS rows_in
FROM orders GROUP BY region, channel ORDER BY region, channel;

-- query 41
-- Compare the same source snapshot across replacement, rename and drop.
-- @order_sensitive=false
-- @explain_not_contains=rewritten with mv:
SELECT region, channel, SUM(amount) AS total FROM orders GROUP BY region, channel;

-- query 42
-- @skip_result_check=true
SET SESSION novarocks_enable_materialized_view_rewrite = true;
CREATE OR REPLACE MATERIALIZED VIEW orders_rollup AS SELECT region, channel, SUM(amount) AS replacement_total, COUNT(*) AS rows_in
FROM orders
GROUP BY region, channel;

-- query 43
-- @skip_result_check=true
-- @result_contains=replacement_total
SHOW CREATE MATERIALIZED VIEW orders_rollup;

-- query 44
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW orders_rollup;

-- query 45
-- @order_sensitive=false
-- @explain_contains=rewritten with mv: orders_rollup
SELECT region, channel, SUM(amount) AS total FROM orders GROUP BY region, channel;

-- query 46
-- @skip_result_check=true
ALTER MATERIALIZED VIEW orders_rollup RENAME TO orders_rollup_renamed;

-- query 47
-- @skip_result_check=true
-- @result_contains=rewritten with mv: orders_rollup_renamed
EXPLAIN SELECT region, channel, SUM(amount) AS total FROM orders GROUP BY region, channel;

-- query 48
-- @order_sensitive=false
SELECT region, channel, SUM(amount) AS total FROM orders GROUP BY region, channel;

-- query 49
-- @skip_result_check=true
DROP MATERIALIZED VIEW orders_rollup_renamed;

-- query 50
-- @skip_result_check=true
-- @result_contains=SCAN ns_${uuid0}.orders
-- @result_not_contains=SCAN ns_${uuid0}.__novarocks_mv_storage_
EXPLAIN ANALYZE SELECT region, channel, SUM(amount) AS total FROM orders GROUP BY region, channel;

-- query 51
-- @tags=test-capability:mv-index-first-scan-hold
-- @order_sensitive=false
-- @explain_not_contains=rewritten with mv:
SELECT region, channel, SUM(amount) AS total FROM orders GROUP BY region, channel;

-- query 52
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS ice_rest.ns_${uuid0}.orders_rollup_renamed;
DROP MATERIALIZED VIEW IF EXISTS ice_rest.ns_${uuid0}.orders_rollup;
DROP TABLE IF EXISTS ice_rest.ns_${uuid0}.orders;
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0};
