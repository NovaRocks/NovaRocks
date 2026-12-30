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
CREATE TABLE entries (shop_id INT, customer_id INT, code VARCHAR(5) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci, paid_count INT, PRIMARY KEY (customer_id, shop_id));
INSERT INTO entries VALUES (1,17,'A',3),(2,17,'A ',5),(1,23,'a',2);

-- query 2
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["shop_id","customer_id","bytes_value"],"rows":[["1","17","41"],["1","23","61"],["2","17","4120"]]}
SELECT shop_id, customer_id, HEX(code) AS bytes_value FROM entries WHERE code = 'A' ORDER BY shop_id,customer_id;

-- query 3
-- @expect_update_count=NULL
SET SESSION mysql.non_transactional_merge = true;

-- query 4
-- @expect_update_count=1
UPDATE mysql.${mysql_db}.entries SET paid_count = paid_count + 1 WHERE code = 'A';

-- query 5
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["shop_id","customer_id","paid_count"],"rows":[["1","17","4"],["1","23","2"],["2","17","5"]]}
SELECT shop_id, customer_id, paid_count FROM entries ORDER BY shop_id,customer_id;

-- query 6
-- @expect_update_count=1
UPDATE mysql.${mysql_db}.entries SET customer_id = customer_id + 1, paid_count = 11 WHERE code = 'A ';

-- query 7
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["shop_id","customer_id","paid_count"],"rows":[["1","17","4"],["1","23","2"],["2","18","11"]]}
SELECT shop_id, customer_id, paid_count FROM entries ORDER BY shop_id,customer_id;

-- query 8
-- @expect_update_count=1
DELETE FROM mysql.${mysql_db}.entries WHERE shop_id = 1 AND code = 'A';

-- query 9
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["shop_id","customer_id","paid_count"],"rows":[["1","23","2"],["2","18","11"]]}
SELECT shop_id, customer_id, paid_count FROM entries ORDER BY shop_id,customer_id;

-- query 10
-- @mysql_native={"op":"prepare","db":"case","role":"setup"}
CREATE TABLE no_key (id INT, qty INT);
INSERT INTO no_key VALUES (17,3);

-- query 11
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
UPDATE mysql.${mysql_db}.no_key SET qty = qty + 1 WHERE id = 17;

-- query 12
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["id","qty"],"rows":[["17","3"]]}
SELECT id, qty FROM no_key;
