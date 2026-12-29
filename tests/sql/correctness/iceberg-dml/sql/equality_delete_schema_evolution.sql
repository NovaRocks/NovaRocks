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
  amount REAL
) WITH (format_version = 2);
INSERT INTO orders_eq_evo VALUES
  ROW(1, 10.5),
  ROW(2, 20.25),
  ROW(3, 30.75);

-- query 2
-- @non_trino=Trino also writes an empty snapshot when it creates the table.
SELECT count(*) AS snapshot_count_before_equality_delete
  FROM ice_rest.eq_delete_schema_evolution_${uuid0}."orders_eq_evo$snapshots";

-- query 3
-- @skip_trino=add_equality_delete is a NovaRocks procedure.
ALTER TABLE orders_eq_evo EXECUTE add_equality_delete(columns => ARRAY['amount'], rows => ARRAY[ROW(20.25)]);

-- query 4
-- @only_trino=true
-- @skip_result_check=true
DELETE FROM orders_eq_evo WHERE amount = REAL '20.25';

-- query 5
-- @non_trino=Trino also writes an empty snapshot when it creates the table.
SELECT count(*) AS snapshot_count_after_equality_delete
  FROM ice_rest.eq_delete_schema_evolution_${uuid0}."orders_eq_evo$snapshots";

-- query 6
ALTER TABLE orders_eq_evo RENAME COLUMN amount TO total_amount;
ALTER TABLE orders_eq_evo ALTER COLUMN total_amount SET DATA TYPE DOUBLE;

-- query 7
SELECT id, total_amount FROM orders_eq_evo ORDER BY id;

-- query 8
DROP TABLE ice_rest.eq_delete_schema_evolution_${uuid0}.orders_eq_evo ;
DROP SCHEMA ice_rest.eq_delete_schema_evolution_${uuid0};
