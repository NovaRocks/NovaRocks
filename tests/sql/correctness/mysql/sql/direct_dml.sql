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
CREATE TABLE corrections (shop_id INT NOT NULL, customer_id INT NOT NULL, paid_count INT);
INSERT INTO corrections VALUES (1,17,3), (2,17,5), (1,23,NULL);

-- query 2
-- @expect_update_count=1
UPDATE mysql.${mysql_db}.corrections SET paid_count = 3 WHERE shop_id = 1 AND customer_id = 17;

-- query 3
-- @expect_update_count=1
UPDATE mysql.${mysql_db}.corrections SET paid_count = 4 WHERE shop_id = 1 AND customer_id = 17;

-- query 4
-- @expect_update_count=0
UPDATE mysql.${mysql_db}.corrections SET paid_count = 99 WHERE shop_id = 7 AND customer_id = 17;

-- query 5
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["shop_id","customer_id","paid_count"],"rows":[["1","17","4"],["1","23","NULL"],["2","17","5"]]}
SELECT shop_id, customer_id, paid_count FROM corrections ORDER BY shop_id, customer_id;

-- query 6
-- @expect_update_count=1
UPDATE mysql.${mysql_db}.corrections SET paid_count = NULL WHERE customer_id = 17 AND shop_id = 2;

-- query 7
-- @expect_update_count=2
DELETE FROM mysql.${mysql_db}.corrections WHERE paid_count IS NULL;

-- query 8
-- @expect_update_count=0
DELETE FROM mysql.${mysql_db}.corrections WHERE customer_id = 23;

-- query 9
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["shop_id","customer_id","paid_count"],"rows":[["1","17","4"]]}
SELECT shop_id, customer_id, paid_count FROM corrections;

-- query 10
-- @expect_update_count=1
UPDATE mysql.${mysql_db}.corrections SET paid_count = 8;

-- query 11
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["paid_count"],"rows":[["8"]]}
SELECT paid_count FROM corrections;

-- query 12
-- @expect_update_count=1
DELETE FROM mysql.${mysql_db}.corrections;

-- query 13
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["remaining"],"rows":[["0"]]}
SELECT COUNT(*) AS remaining FROM corrections;

-- query 14
-- @expect_update_count=2
INSERT INTO mysql.${mysql_db}.corrections VALUES (1,17,3), (2,17,5);

-- query 15
-- @expect_update_count=NULL
TRUNCATE TABLE mysql.${mysql_db}.corrections;

-- query 16
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["remaining"],"rows":[["0"]]}
SELECT COUNT(*) AS remaining FROM corrections;
