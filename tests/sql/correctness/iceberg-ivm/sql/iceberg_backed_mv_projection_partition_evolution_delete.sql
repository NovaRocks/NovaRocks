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
-- @tags=write_path,mv,iceberg,ivm,storage_engine_iceberg,projection_filter,row_lineage,delete,partition_evolution
-- Test Point:
--   Validate projection MV incremental refresh over Iceberg v3 row-lineage
--   deletion-vector deletes after partition evolution.
-- Method:
--   Create a partitioned row-lineage table, evolve the partition spec, delete
--   one old-spec row and one new-spec row, refresh MV, and verify both rows
--   retract.
-- Scope:
--   Iceberg-target projection/filter MV on an Iceberg v3 row-lineage base
--   table with evolved partition specs.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.orders (
  id BIGINT NOT NULL,
  customer VARCHAR,
  amount BIGINT
) WITH (partitioning = ARRAY['customer'], format_version = 3);
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES
  ROW(1, 'A', 10),
  ROW(2, 'A', 20);

-- query 2
-- @skip_result_check=true
ALTER TABLE ice_rest.ns_${uuid0}.orders SET PROPERTIES partitioning = CAST(ARRAY[] AS ARRAY(VARCHAR));

-- query 3
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES
  ROW(3, 'B', 30),
  ROW(4, 'B', 40);

-- query 4
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};
CREATE MATERIALIZED VIEW mv_read_sem_part_v3_orders AS SELECT id, customer, amount
FROM orders
WHERE amount >= 10;

-- query 5
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW mv_read_sem_part_v3_orders;

-- query 6
SELECT id, customer, amount
FROM mv_read_sem_part_v3_orders
ORDER BY id;

-- query 7
-- @skip_result_check=true
DELETE FROM ice_rest.ns_${uuid0}.orders WHERE id IN (1, 3);

-- query 8
SELECT id, customer, amount
FROM ice_rest.ns_${uuid0}.orders
ORDER BY id;

-- query 9
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW mv_read_sem_part_v3_orders;

-- query 10
SELECT id, customer, amount
FROM mv_read_sem_part_v3_orders
ORDER BY id;

-- query 11
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW mv_read_sem_part_v3_orders;
DROP TABLE ice_rest.ns_${uuid0}.orders ;
DROP SCHEMA ice_rest.ns_${uuid0};
