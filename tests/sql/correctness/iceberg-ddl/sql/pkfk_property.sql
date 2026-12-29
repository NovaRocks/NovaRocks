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

-- Validate UK/FK-based table prune and aggregate elimination on Iceberg tables.

-- @skip_trino=The case checks NovaRocks plans that use the unique_constraints and foreign_key_constraints properties.

-- query 1
-- @result_contains=TABLE: iceberg_pkfk_db_${uuid0}.txn
-- @result_not_contains=TABLE: iceberg_pkfk_db_${uuid0}.payment
CREATE SCHEMA ice_rest.iceberg_pkfk_db_${uuid0};
USE ice_rest.iceberg_pkfk_db_${uuid0};
CREATE TABLE payment (
  id INT,
  created_at DATE,
  status VARCHAR
);
CREATE TABLE txn (
  id INT,
  created_at DATE,
  payment_id INT
);
INSERT INTO payment VALUES
  ROW(1, DATE '2025-01-01', 'COMPLETED'),
  ROW(2, DATE '2025-01-02', 'PENDING'),
  ROW(3, DATE '2025-01-03', 'FAILED'),
  ROW(4, DATE '2025-01-04', 'COMPLETED'),
  ROW(5, DATE '2025-01-05', 'REFUNDED');
INSERT INTO txn VALUES
  ROW(101, DATE '2025-01-01', 1),
  ROW(102, DATE '2025-01-02', 2),
  ROW(103, DATE '2025-01-03', 3),
  ROW(104, DATE '2025-01-04', 4),
  ROW(105, DATE '2025-01-05', 5),
  ROW(106, DATE '2025-01-06', 1);
ALTER TABLE payment SET PROPERTIES extra_properties = MAP(ARRAY['unique_constraints'], ARRAY['id']);
ALTER TABLE txn SET PROPERTIES extra_properties = MAP(ARRAY['foreign_key_constraints'], ARRAY['(payment_id) REFERENCES payment(id)']);
SET SESSION novarocks_enable_ukfk_opt = false;
SET SESSION novarocks_enable_query_rewrite_table_prune = true;
SET SESSION novarocks_enable_cbo_table_prune = true;
SET SESSION novarocks_enable_table_prune_on_update = true;
EXPLAIN
SELECT txn.id, txn.created_at, txn.payment_id
FROM txn
LEFT JOIN payment
  ON payment.id = txn.payment_id;

-- query 2
-- @result_contains=TABLE: iceberg_pkfk_db_${uuid0}.payment
-- @result_contains=TABLE: iceberg_pkfk_db_${uuid0}.txn
USE ice_rest.iceberg_pkfk_db_${uuid0};
EXPLAIN
SELECT txn.id, txn.created_at, txn.payment_id
FROM txn
INNER JOIN payment
  ON payment.id = txn.payment_id;

-- query 3
-- @result_contains=TABLE: iceberg_pkfk_db_${uuid0}.txn
-- @result_contains=payment_id IS NOT NULL
-- @result_not_contains=TABLE: iceberg_pkfk_db_${uuid0}.payment
USE ice_rest.iceberg_pkfk_db_${uuid0};
SET SESSION novarocks_enable_ukfk_opt = true;
SET SESSION novarocks_enable_query_rewrite_table_prune = false;
SET SESSION novarocks_enable_cbo_table_prune = false;
SET SESSION novarocks_enable_table_prune_on_update = false;
EXPLAIN
SELECT txn.id, txn.created_at, txn.payment_id
FROM txn
INNER JOIN payment
  ON payment.id = txn.payment_id;

-- query 4
-- @result_contains=AGGREGATE
USE ice_rest.iceberg_pkfk_db_${uuid0};
SET SESSION novarocks_enable_eliminate_agg = false;
EXPLAIN
SELECT COUNT(1) AS cnt, payment.id
FROM payment
GROUP BY payment.id;

-- query 5
-- @result_not_contains=AGGREGATE
USE ice_rest.iceberg_pkfk_db_${uuid0};
SET SESSION novarocks_enable_eliminate_agg = true;
EXPLAIN
SELECT COUNT(1) AS cnt, payment.id
FROM payment
GROUP BY payment.id;
DROP TABLE ice_rest.iceberg_pkfk_db_${uuid0}.txn ;
DROP TABLE ice_rest.iceberg_pkfk_db_${uuid0}.payment ;
DROP SCHEMA ice_rest.iceberg_pkfk_db_${uuid0};
