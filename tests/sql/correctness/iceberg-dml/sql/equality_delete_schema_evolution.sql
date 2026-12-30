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
-- Validate equality-delete read semantics across Iceberg schema evolution.

-- query 1
CREATE SCHEMA ice_rest.eq_delete_schema_evolution_${uuid0};
USE ice_rest.eq_delete_schema_evolution_${uuid0};
DROP TABLE IF EXISTS orders_eq_evo;
CREATE TABLE orders_eq_evo (
  id INT,
  amount INT
) WITH (format_version = 2);
INSERT INTO orders_eq_evo VALUES
  ROW(1, 10),
  ROW(2, 20),
  ROW(3, 30);

-- query 2
-- @non_trino=Trino also writes an empty snapshot when it creates the table.
SELECT count(*) AS snapshot_count_before_equality_delete
  FROM ice_rest.eq_delete_schema_evolution_${uuid0}."orders_eq_evo$snapshots";

-- query 3
-- @skip_trino=add_equality_delete is a NovaRocks procedure.
ALTER TABLE orders_eq_evo EXECUTE add_equality_delete(columns => ARRAY['amount'], rows => ARRAY[ROW(20)]);

-- query 4
-- @only_trino=true
-- @skip_result_check=true
DELETE FROM orders_eq_evo WHERE amount = 20;

-- query 5
-- @non_trino=Trino also writes an empty snapshot when it creates the table.
SELECT count(*) AS snapshot_count_after_equality_delete
  FROM ice_rest.eq_delete_schema_evolution_${uuid0}."orders_eq_evo$snapshots";

-- query 6
ALTER TABLE orders_eq_evo RENAME COLUMN amount TO total_amount;
ALTER TABLE orders_eq_evo ALTER COLUMN total_amount SET DATA TYPE BIGINT;

-- query 7
SELECT id, total_amount FROM orders_eq_evo ORDER BY id;

-- query 8
CREATE TABLE orders_eq_float (id INT, amount REAL) WITH (format_version = 2);
INSERT INTO orders_eq_float VALUES ROW(1, 10.5), ROW(2, 20.25), ROW(3, 30.75);

-- query 9
SELECT id, amount FROM orders_eq_float ORDER BY id;

-- query 10
-- @skip_trino=Capture the original snapshot and file paths for the NovaRocks procedure checks.
CREATE TABLE original_files AS
SELECT s.snapshot_id, f.file_path, f.record_count
FROM ice_rest.eq_delete_schema_evolution_${uuid0}."orders_eq_float$snapshots" s
  CROSS JOIN ice_rest.eq_delete_schema_evolution_${uuid0}."orders_eq_float$files" f
WHERE f.content = 0;

-- query 11
-- @skip_trino=add_equality_delete is a NovaRocks procedure.
-- @expect_error_tier=drift
-- @expect_error=Iceberg equality-delete key `amount` has unsupported type float
ALTER TABLE orders_eq_float EXECUTE add_equality_delete(columns => ARRAY['amount'], rows => ARRAY[ROW(20.25)]);

-- query 12
-- @skip_trino=Verify the rejected NovaRocks procedure left the original snapshot and files intact.
WITH current_files AS (
  SELECT s.snapshot_id, f.file_path, f.record_count, f.content
  FROM ice_rest.eq_delete_schema_evolution_${uuid0}."orders_eq_float$snapshots" s
  CROSS JOIN ice_rest.eq_delete_schema_evolution_${uuid0}."orders_eq_float$files" f
)
SELECT count(DISTINCT c.snapshot_id) AS snapshots,
       count(*) = count(o.file_path) AND count(*) = count(c.file_path) AS unchanged,
       sum(CASE WHEN c.content <> 0 THEN 1 ELSE 0 END) AS delete_files
FROM original_files o FULL JOIN current_files c
  ON o.snapshot_id = c.snapshot_id AND o.file_path = c.file_path AND o.record_count = c.record_count;

-- query 13
-- @skip_trino=Verify every row survived the rejected NovaRocks procedure.
SELECT id, amount FROM orders_eq_float ORDER BY id;

-- query 14
ALTER TABLE orders_eq_float ALTER COLUMN amount SET DATA TYPE DOUBLE;

-- query 15
SELECT id, amount FROM orders_eq_float ORDER BY id;

-- query 16
-- @skip_trino=add_equality_delete is a NovaRocks procedure.
-- @expect_error_tier=drift
-- @expect_error=Iceberg equality-delete key `amount` has unsupported type double
ALTER TABLE orders_eq_float EXECUTE add_equality_delete(columns => ARRAY['amount'], rows => ARRAY[ROW(20.25)]);

-- query 17
-- @skip_trino=Verify the rejected NovaRocks procedure left the original snapshot and files intact.
WITH current_files AS (
  SELECT s.snapshot_id, f.file_path, f.record_count, f.content
  FROM ice_rest.eq_delete_schema_evolution_${uuid0}."orders_eq_float$snapshots" s
  CROSS JOIN ice_rest.eq_delete_schema_evolution_${uuid0}."orders_eq_float$files" f
)
SELECT count(DISTINCT c.snapshot_id) AS snapshots,
       count(*) = count(o.file_path) AND count(*) = count(c.file_path) AS unchanged,
       sum(CASE WHEN c.content <> 0 THEN 1 ELSE 0 END) AS delete_files
FROM original_files o FULL JOIN current_files c
  ON o.snapshot_id = c.snapshot_id AND o.file_path = c.file_path AND o.record_count = c.record_count;

-- query 18
-- @skip_trino=Verify every row survived the rejected NovaRocks procedure.
SELECT id, amount FROM orders_eq_float ORDER BY id;

-- query 19
DROP TABLE IF EXISTS original_files;
DROP TABLE orders_eq_float;
DROP TABLE orders_eq_evo;
DROP SCHEMA ice_rest.eq_delete_schema_evolution_${uuid0};
