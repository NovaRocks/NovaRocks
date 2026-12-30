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
-- @mysql_native={"op":"prepare","db":"case","role":"setup"}
CREATE TABLE top_customers (shop_id INT, customer_id INT, paid_count INT, note INT NULL DEFAULT 7, PRIMARY KEY (shop_id,customer_id));
INSERT INTO top_customers (shop_id,customer_id,paid_count) VALUES (1,17,3), (2,17,5);

-- query 2
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
MERGE INTO mysql.${mysql_db}.top_customers t
USING (VALUES (1,17,4), (1,23,2)) AS s(shop_id,customer_id,paid_count)
ON t.shop_id = s.shop_id AND t.customer_id = s.customer_id
WHEN MATCHED THEN UPDATE SET paid_count = s.paid_count
WHEN NOT MATCHED THEN INSERT (shop_id,customer_id,paid_count)
VALUES (s.shop_id,s.customer_id,s.paid_count);

-- query 3
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["shop_id","customer_id","paid_count","note"],"rows":[["1","17","3","7"],["2","17","5","7"]]}
SELECT shop_id, customer_id, paid_count, note FROM top_customers ORDER BY shop_id, customer_id;

-- query 4
-- @expect_update_count=NULL
SET SESSION mysql.non_transactional_insert = true;

-- query 5
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
MERGE INTO mysql.${mysql_db}.top_customers t
USING (VALUES (1,17,4), (1,23,2)) AS s(shop_id,customer_id,paid_count)
ON t.shop_id = s.shop_id AND t.customer_id = s.customer_id
WHEN MATCHED THEN UPDATE SET paid_count = s.paid_count
WHEN NOT MATCHED THEN INSERT (shop_id,customer_id,paid_count)
VALUES (s.shop_id,s.customer_id,s.paid_count);

-- query 6
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["shop_id","customer_id","paid_count","note"],"rows":[["1","17","3","7"],["2","17","5","7"]]}
SELECT shop_id, customer_id, paid_count, note FROM top_customers ORDER BY shop_id, customer_id;

-- query 7
-- @expect_update_count=2
INSERT INTO mysql.${mysql_db}.top_customers (shop_id, customer_id, paid_count) VALUES (3,17,3), (3,23,5);

-- query 8
-- @expect_update_count=1
INSERT INTO mysql.${mysql_db}.top_customers VALUES (3,41,1,NULL);

-- query 9
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["shop_id","customer_id","paid_count","note"],"rows":[["1","17","3","7"],["2","17","5","7"],["3","17","3","7"],["3","23","5","7"],["3","41","1","NULL"]]}
SELECT shop_id, customer_id, paid_count, note FROM top_customers ORDER BY shop_id, customer_id;

-- query 10
-- @expect_update_count=3
DELETE FROM mysql.${mysql_db}.top_customers WHERE shop_id = 3;

-- query 11
-- @expect_update_count=NULL
SET SESSION mysql.non_transactional_insert = false;

-- query 12
-- @expect_update_count=NULL
SET SESSION mysql.non_transactional_merge = true;

-- query 13
-- @expect_update_count=2
MERGE INTO mysql.${mysql_db}.top_customers t
USING (VALUES (1,17,4), (1,23,2)) AS s(shop_id,customer_id,paid_count)
ON t.shop_id = s.shop_id AND t.customer_id = s.customer_id
WHEN MATCHED THEN UPDATE SET paid_count = s.paid_count
WHEN NOT MATCHED THEN INSERT (shop_id,customer_id,paid_count)
VALUES (s.shop_id,s.customer_id,s.paid_count);

-- query 14
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["shop_id","customer_id","paid_count","note"],"rows":[["1","17","4","7"],["1","23","2","NULL"],["2","17","5","7"]]}
SELECT shop_id, customer_id, paid_count, note FROM top_customers ORDER BY shop_id, customer_id;

-- query 15
-- @expect_trino_error=MERGE_TARGET_ROW_MULTIPLE_MATCHES,USER_ERROR
MERGE INTO mysql.${mysql_db}.top_customers t
USING (VALUES (1,17,3), (1,17,4)) AS s(shop_id,customer_id,paid_count)
ON t.shop_id = s.shop_id AND t.customer_id = s.customer_id
WHEN MATCHED AND s.paid_count < 0 THEN UPDATE SET paid_count = s.paid_count;

-- query 16
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["shop_id","customer_id","paid_count","note"],"rows":[["1","17","4","7"],["1","23","2","NULL"],["2","17","5","7"]]}
SELECT shop_id, customer_id, paid_count, note FROM top_customers ORDER BY shop_id, customer_id;

-- query 17
-- @expect_trino_error=MERGE_TARGET_ROW_MULTIPLE_MATCHES,USER_ERROR
MERGE INTO mysql.${mysql_db}.top_customers t
USING (VALUES (1,17,3), (1,17,4)) AS s(shop_id,customer_id,paid_count)
ON t.shop_id = s.shop_id AND t.customer_id = s.customer_id
WHEN MATCHED AND s.paid_count > 0 THEN UPDATE SET paid_count = 4;

-- query 18
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["shop_id","customer_id","paid_count","note"],"rows":[["1","17","4","7"],["1","23","2","NULL"],["2","17","5","7"]]}
SELECT shop_id, customer_id, paid_count, note FROM top_customers ORDER BY shop_id, customer_id;

-- query 19
-- @mysql_native={"op":"prepare","db":"case","role":"setup"}
DELETE FROM top_customers;
INSERT INTO top_customers (shop_id,customer_id,paid_count) VALUES (1,17,3),(2,17,5);

-- query 20
-- @expect_update_count=NULL
SET SESSION mysql.non_transactional_insert = true;

-- query 21
-- @expect_update_count=4
MERGE INTO mysql.${mysql_db}.top_customers t
USING (VALUES (1,17,1), (1,17,2), (2,17,3), (3,23,4)) AS s(shop_id,customer_id,op)
ON t.shop_id = s.shop_id AND t.customer_id = s.customer_id
WHEN MATCHED AND s.op = 1 THEN UPDATE SET paid_count = 4
WHEN MATCHED AND s.op = 2 THEN UPDATE SET note = 8
WHEN MATCHED THEN DELETE
WHEN NOT MATCHED THEN INSERT (shop_id,customer_id,paid_count,note)
VALUES (s.shop_id,s.customer_id,2,NULL);

-- query 22
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["shop_id","customer_id","paid_count","note"],"rows":[["1","17","4","8"],["3","23","2","NULL"]]}
SELECT shop_id, customer_id, paid_count, note FROM top_customers ORDER BY shop_id, customer_id;

-- query 23
-- @expect_update_count=2
CREATE TABLE mysql.${mysql_db}.copied AS SELECT * FROM mysql.${mysql_db}.top_customers;

-- query 24
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["shop_id","customer_id","paid_count","note"],"rows":[["1","17","4","8"],["3","23","2","NULL"]]}
SELECT shop_id, customer_id, paid_count, note FROM copied ORDER BY shop_id, customer_id;

-- query 25
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["table_name"],"rows":[["copied"],["top_customers"]]}
SELECT TABLE_NAME AS table_name FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() ORDER BY TABLE_NAME;
