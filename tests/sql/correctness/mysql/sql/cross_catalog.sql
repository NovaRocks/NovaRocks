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

-- query 1
-- @mysql_native={"op":"read","db":"shop","role":"observer","columns":["order_id","customer_id"],"rows":[["1","7"],["2","7"]]}
SELECT order_id, customer_id FROM orders WHERE customer_id = 7 ORDER BY order_id;

-- query 2
-- @expect_update_count=1
CREATE TABLE ice_rest.${case_db}.customers AS SELECT 7 AS customer_id;

-- query 3
SELECT customer_id FROM ice_rest.${case_db}.customers;

-- query 4
SELECT o.order_id, c.customer_id
FROM mysql.shop.orders o
JOIN ice_rest.${case_db}.customers c ON o.customer_id = c.customer_id
ORDER BY o.order_id;

-- query 5
SELECT q.customer_id, CAST(q.order_ids AS VARCHAR) AS order_ids, s.segment
FROM TABLE(mysql.system.query(query => 'SELECT customer_id, GROUP_CONCAT(order_id ORDER BY order_id) AS order_ids FROM shop.orders WHERE status_id = 1 GROUP BY customer_id')) q
JOIN (SELECT customer_id, CAST('retail' AS VARCHAR) AS segment FROM ice_rest.${case_db}.customers) s
  ON q.customer_id = s.customer_id
ORDER BY q.customer_id;

-- query 6
-- @expect_update_count=2
CREATE TABLE mysql.${mysql_db}.customer_totals AS
SELECT customer_id, count(*) AS paid_count
FROM (VALUES (17,1),(17,1),(17,1),(23,1),(23,1),(41,1)) AS x(customer_id,status_id)
WHERE status_id=1 GROUP BY customer_id HAVING count(*)>=2;

-- query 7
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["customer_id","paid_count"],"rows":[["17","3"],["23","2"]]}
SELECT customer_id, paid_count FROM customer_totals ORDER BY customer_id;

-- query 8
-- @expect_update_count=2
CREATE TABLE ice_rest.${case_db}.published AS
SELECT customer_id, paid_count FROM mysql.${mysql_db}.customer_totals;

-- query 9
-- @expect_update_count=2
INSERT INTO mysql.${mysql_db}.customer_totals (paid_count, customer_id)
SELECT paid_count, customer_id + 100 FROM ice_rest.${case_db}.published;

-- query 10
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["customer_id","paid_count"],"rows":[["17","3"],["23","2"],["117","3"],["123","2"]]}
SELECT customer_id, paid_count FROM customer_totals ORDER BY customer_id;

-- query 11
-- @mysql_native={"op":"prepare","db":"case","role":"setup"}
CREATE TABLE top_customers (shop_id INT, customer_id INT, paid_count INT, PRIMARY KEY (shop_id,customer_id));
INSERT INTO top_customers VALUES (1,17,3), (2,17,5);

-- query 12
-- @expect_update_count=2
CREATE TABLE ice_rest.${case_db}.daily_counts AS
SELECT * FROM (VALUES (1,17,4), (1,23,2)) AS s(shop_id,customer_id,paid_count);

-- query 13
-- @expect_update_count=NULL
SET SESSION mysql.non_transactional_merge = true;

-- query 14
-- @expect_update_count=2
MERGE INTO mysql.${mysql_db}.top_customers t
USING ice_rest.${case_db}.daily_counts s
ON t.shop_id = s.shop_id AND t.customer_id = s.customer_id
WHEN MATCHED THEN UPDATE SET paid_count = s.paid_count
WHEN NOT MATCHED THEN INSERT (shop_id,customer_id,paid_count)
VALUES (s.shop_id,s.customer_id,s.paid_count);

-- query 15
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["shop_id","customer_id","paid_count"],"rows":[["1","17","4"],["1","23","2"],["2","17","5"]]}
SELECT shop_id, customer_id, paid_count FROM top_customers ORDER BY shop_id, customer_id;
