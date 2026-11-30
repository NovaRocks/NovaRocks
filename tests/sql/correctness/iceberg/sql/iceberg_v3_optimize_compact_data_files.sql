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
-- @tags=write_path,starrocks_table,iceberg,optimize,row_lineage
-- Test Point:
--   Iceberg v3 ALTER TABLE OPTIMIZE compacts visible rows from data + DV files
--   into a fresh data file set and returns after publication.
-- Method:
--   Create a v3 row-lineage Iceberg table in a Hadoop catalog, INSERT rows in
--   two snapshots, DELETE rows to create deletion-vector state, run
--   ALTER TABLE OPTIMIZE, consume its synchronous metrics, and verify
--   visible rows are preserved before and after the rewrite.
-- Scope:
--   Standalone Iceberg v3 row-lineage OPTIMIZE end-to-end via SQL surface.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_hadoop.ns_${uuid0};
CREATE TABLE ice_hadoop.ns_${uuid0}.orders (
  id INT,
  user_id INT,
  amount INT
) WITH (format_version = 3);
INSERT INTO ice_hadoop.ns_${uuid0}.orders VALUES ROW(1, 10, 100), ROW(2, 20, 200);
INSERT INTO ice_hadoop.ns_${uuid0}.orders VALUES ROW(3, 30, 300), ROW(4, 40, 400);
DELETE FROM ice_hadoop.ns_${uuid0}.orders WHERE id = 2;
DELETE FROM ice_hadoop.ns_${uuid0}.orders WHERE id = 4;

-- query 2
-- @db=ice_hadoop.ns_${uuid0}
SELECT id, user_id, amount FROM orders ORDER BY id;

-- query 3
-- @db=ns_${uuid0}
ALTER TABLE orders EXECUTE optimize;

-- query 4
-- @db=ns_${uuid0}
SELECT id, user_id, amount FROM orders ORDER BY id;

-- query 5
-- @skip_result_check=true
DROP TABLE ice_hadoop.ns_${uuid0}.orders ;
DROP SCHEMA ice_hadoop.ns_${uuid0};
