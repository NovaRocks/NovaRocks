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
-- @mysql_native={"op":"read","db":"shop","role":"observer","columns":["col","collation_name"],"rows":[["status","utf8mb4_general_ci"],["status_default","utf8mb4_0900_ai_ci"]]}
SELECT COLUMN_NAME AS col, COLLATION_NAME AS collation_name
FROM information_schema.columns
WHERE table_schema = DATABASE() AND table_name = 'orders'
  AND column_name IN ('status', 'status_default')
ORDER BY ordinal_position;

-- query 2
-- @mysql_native={"op":"read","db":"shop","role":"observer","columns":["order_id","customer_id","status_id","s","n","missing","d","dn","dmissing"],"rows":[["1","7","1","50414944","4","0","50414944","4","0"],["2","7","1","70616964","4","0","70616964","4","0"],["3","9","1","5041494420","5","0","5041494420","5","0"],["4","9","0","NULL","NULL","1","NULL","NULL","1"],["18446744073709551615","11","1","50414944","4","0","50414944","4","0"]]}
SELECT order_id, customer_id, status_id,
       HEX(status) AS s, OCTET_LENGTH(status) AS n, status IS NULL AS missing,
       HEX(status_default) AS d, OCTET_LENGTH(status_default) AS dn, status_default IS NULL AS dmissing
FROM orders ORDER BY order_id;

-- query 3
-- @mysql_native={"op":"read","db":"shop","role":"observer","columns":["customer_id"],"rows":[["7"],["9"]]}
SELECT customer_id FROM customers ORDER BY customer_id;

-- query 4
-- @mysql_native={"op":"read","db":"shop","role":"observer","columns":["order_id"],"rows":[["1"],["2"],["3"],["18446744073709551615"]]}
SELECT order_id FROM orders WHERE status = 'PAID' ORDER BY order_id;

-- query 5
-- @mysql_native={"op":"read","db":"shop","role":"observer","columns":["order_id"],"rows":[["1"],["2"],["18446744073709551615"]]}
SELECT order_id FROM orders WHERE status_default = 'PAID' ORDER BY order_id;

-- query 6
SELECT order_id FROM mysql.shop.orders WHERE status = 'PAID' ORDER BY order_id;

-- query 7
SELECT order_id FROM mysql.shop.orders WHERE status_default = 'PAID' ORDER BY order_id;

-- query 8
SELECT customer_id, count(*) AS paid_count
FROM mysql.shop.orders
WHERE status_id = 1
GROUP BY customer_id
HAVING count(*) >= 2
ORDER BY paid_count DESC, customer_id
LIMIT 10;

-- query 9
SELECT customer_id, status_id FROM mysql.shop.orders;

-- query 10
SELECT o.order_id, c.customer_id
FROM mysql.shop.orders o
INNER JOIN mysql.shop.customers c ON o.customer_id = c.customer_id
ORDER BY o.order_id;

-- query 11
SELECT o.order_id, c.customer_id
FROM mysql.shop.orders o
LEFT JOIN mysql.shop.customers c ON o.customer_id = c.customer_id
ORDER BY o.order_id;

-- query 12
SELECT count(*) AS orders_count FROM mysql.shop.orders;

-- query 13
-- @skip_result_check=true
-- @exact_explain_estimates=true
EXPLAIN SELECT count(*) AS orders_count FROM mysql.shop.orders;

-- query 14
WITH SESSION allow_pushdown_into_connectors = false
SELECT count(*) AS orders_count FROM mysql.shop.orders;

-- query 15
-- @skip_result_check=true
-- @exact_explain_estimates=true
EXPLAIN WITH SESSION allow_pushdown_into_connectors = false
SELECT count(*) AS orders_count FROM mysql.shop.orders;

-- query 16
SELECT count(*) AS orders_count FROM mysql.shop.orders;

-- query 17
-- @skip_result_check=true
-- @exact_explain_estimates=true
EXPLAIN SELECT count(*) AS orders_count FROM mysql.shop.orders;

-- query 18
SELECT customer_id, count(*) AS paid_count FROM mysql.shop.orders WHERE status_id = 1 GROUP BY customer_id HAVING count(*) >= 2 ORDER BY paid_count DESC, customer_id LIMIT 10;

-- query 19
WITH SESSION allow_pushdown_into_connectors = false
SELECT customer_id, count(*) AS paid_count FROM mysql.shop.orders WHERE status_id = 1 GROUP BY customer_id HAVING count(*) >= 2 ORDER BY paid_count DESC, customer_id LIMIT 10;

-- query 20
SELECT customer_id, count(*) AS paid_count FROM mysql.shop.orders WHERE status = 'PAID' GROUP BY customer_id HAVING count(*) >= 2 ORDER BY customer_id;

-- query 21
WITH SESSION allow_pushdown_into_connectors = false
SELECT customer_id, count(*) AS paid_count FROM mysql.shop.orders WHERE status = 'PAID' GROUP BY customer_id HAVING count(*) >= 2 ORDER BY customer_id;
