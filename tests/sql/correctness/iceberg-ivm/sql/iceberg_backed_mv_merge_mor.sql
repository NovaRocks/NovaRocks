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
-- @tags=write_path,mv,iceberg,ivm,storage_engine_iceberg,projection_filter,row_lineage,merge,mor
-- Test Point:
--   Validate projection/filter MV incremental refresh after a MERGE INTO
--   on a v3 row-lineage Iceberg base table whose update mode is
--   merge-on-read. The MERGE publishes one RowDelta snapshot containing
--   matched-row deletions, replacement after-images and unmatched inserts;
--   the MV planner must consume every admitted row effect.
-- Method:
--   Create a projection MV, refresh once, MERGE updates +
--   inserts, refresh, and verify the MV reflects the matched update plus
--   the new row exactly once.
-- Scope:
--   Iceberg-target projection/filter MV on an unpartitioned Iceberg v3
--   row-lineage base table updated via MERGE INTO with merge-on-read
--   update mode.
-- MV is Iceberg-target (PROPERTIES('storage_engine'='iceberg')).

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.orders (
  id BIGINT NOT NULL,
  status VARCHAR,
  amount BIGINT
) WITH (format_version = 3, extra_properties = MAP(ARRAY['novarocks.update.mode'], ARRAY['merge-on-read']));
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES
  ROW(1, 'open', 10),
  ROW(2, 'open', 20);
CREATE TABLE ice_rest.ns_${uuid0}.staging (
  id BIGINT NOT NULL,
  status VARCHAR,
  amount BIGINT
) WITH (format_version = 3);
INSERT INTO ice_rest.ns_${uuid0}.staging VALUES
  ROW(2, 'open', 25),
  ROW(3, 'open', 30);
USE ice_rest.ns_${uuid0};
CREATE MATERIALIZED VIEW orders_merge_mor_mv AS SELECT id, amount
FROM orders
WHERE status = 'open';

-- query 2
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW orders_merge_mor_mv;

-- query 3
SELECT id, amount
FROM orders_merge_mor_mv
ORDER BY id;

-- query 4
-- @skip_result_check=true
MERGE INTO ice_rest.ns_${uuid0}.orders AS t
USING ice_rest.ns_${uuid0}.staging AS s
ON t.id = s.id
WHEN MATCHED THEN UPDATE SET amount = s.amount
WHEN NOT MATCHED THEN INSERT (id, status, amount) VALUES (s.id, s.status, s.amount);

-- query 5
SELECT id, amount
FROM ice_rest.ns_${uuid0}.orders
ORDER BY id;

-- query 6
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW orders_merge_mor_mv;

-- query 7
SELECT id, amount
FROM orders_merge_mor_mv
ORDER BY id;

-- query 8
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW orders_merge_mor_mv;
DROP TABLE ice_rest.ns_${uuid0}.orders ;
DROP TABLE ice_rest.ns_${uuid0}.staging ;
DROP SCHEMA ice_rest.ns_${uuid0};
