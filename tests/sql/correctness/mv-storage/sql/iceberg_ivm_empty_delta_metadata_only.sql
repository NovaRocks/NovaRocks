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
-- 1. Exercise a filtered Iceberg MV's native FE/BE first-refresh lifecycle.
-- 2. Advance the base with an inserted row the MV filter excludes, then
--    refresh without changing the materialized read face.
-- 3. Advance it again with a filtered-out DELETE and UPDATE, then verify the
--    incremental contents equal a full recompute.
-- 4. Rebuild from lake metadata after the net-zero refresh. This is the native
--    owner mapping for the former Core metadata-only-intent and data-free
--    watermark tests: only the FE/BE lifecycle can validate refresh staging,
--    lake provenance, and stateful reconstruction together.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.orders (
  id BIGINT NOT NULL,
  amount BIGINT,
  name VARCHAR
) WITH (format_version = 3);
-- Keep the complete scan more expensive than the append plan, including
-- its fixed cost. The unchanged files contribute no materialized rows.
INSERT INTO ice_rest.ns_${uuid0}.orders
SELECT -id, -id, to_hex(sha256(to_utf8(CAST(id AS VARCHAR))))
FROM TABLE(sequence(1, 196608)) AS cold(id);
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES
  ROW(200, 200, 'keep'),
  ROW(1, 1, 'delete-miss'),
  ROW(2, 2, 'update-miss');
USE ice_rest.ns_${uuid0};
CREATE MATERIALIZED VIEW orders_mv AS SELECT id, amount, name
FROM orders
WHERE amount > 100;

-- query 2
-- @mv_rest_document_graph=ns_${uuid0}.orders_mv,publications=1,view=true,table-commits=3,full-refreshes=1,source=orders,logical-rows=1
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW orders_mv;

-- query 3
SELECT id, amount, name FROM orders_mv ORDER BY id;

-- query 4
-- Insert a row the filter excludes. The refresh must advance its admitted
-- base window without changing the visible MV result.
-- @skip_result_check=true
-- @result_contains=MV refresh: AppendOnly
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES
  ROW(3, 3, 'insert-miss');
EXPLAIN REFRESH MATERIALIZED VIEW orders_mv;

-- query 5
-- @skip_result_check=true
-- @expect_update_count=0
-- @mv_rest_document_graph=ns_${uuid0}.orders_mv,publications=2,view=true,table-commits=4,full-refreshes=1,source=orders,logical-rows=1,metadata-only-last=true
REFRESH MATERIALIZED VIEW orders_mv;

-- query 6
-- @imv_equivalence_check=orders_mv
SELECT id, amount, name FROM orders_mv ORDER BY id;

-- query 7
-- Both changes stay below the filter threshold: DELETE removes one excluded
-- row and UPDATE rewrites another excluded row. Their combined delta has no
-- materialized output, but must still be committed as a refresh watermark.
-- @skip_result_check=true
-- @result_contains=MV refresh: ContentLocate
DELETE FROM ice_rest.ns_${uuid0}.orders WHERE id = 1;
UPDATE ice_rest.ns_${uuid0}.orders
SET name = 'update-miss-rewritten'
WHERE id = 2;
EXPLAIN REFRESH MATERIALIZED VIEW orders_mv;

-- query 8
-- @skip_result_check=true
-- @expect_update_count=0
-- @mv_rest_document_graph=ns_${uuid0}.orders_mv,publications=3,view=true,table-commits=5,full-refreshes=1,source=orders,logical-rows=1,metadata-only-last=true
REFRESH MATERIALIZED VIEW orders_mv;

-- query 9
-- @imv_equivalence_check=orders_mv
SELECT id, amount, name FROM orders_mv ORDER BY id;

-- query 10
-- @skip_result_check=true
-- @result_contains=MV refresh: NoChange
EXPLAIN REFRESH MATERIALIZED VIEW orders_mv;

-- query 11
-- @skip_result_check=true
-- @expect_update_count=0
-- @mv_rest_document_graph=ns_${uuid0}.orders_mv,publications=3,view=true,table-commits=5,full-refreshes=1,source=orders,logical-rows=1,metadata-only-last=true
REFRESH MATERIALIZED VIEW orders_mv;

-- query 12
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW orders_mv;
DROP TABLE ice_rest.ns_${uuid0}.orders ;
DROP SCHEMA ice_rest.ns_${uuid0};
