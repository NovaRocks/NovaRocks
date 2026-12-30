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
CREATE TABLE invoices (id INT PRIMARY KEY, note INT NULL DEFAULT 7, nr_sink_id BIGINT, amount DECIMAL(10,2));

-- query 2
-- @expect_update_count=NULL
SET SESSION mysql.write_batch_size = 2;

-- query 3
-- @expect_update_count=NULL
SET SESSION mysql.write_parallelism = 2;

-- query 4
-- @expect_update_count=3
INSERT INTO mysql.${mysql_db}.invoices (amount, nr_sink_id, id)
VALUES (0.25,100,1), (1.50,200,2), (1.50,200,3);

-- query 5
-- @expect_update_count=1
INSERT INTO mysql.${mysql_db}.invoices (id, note, amount) VALUES (4, NULL, 9.00);

-- query 6
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["id","note","nr_sink_id","amount"],"rows":[["1","7","100","0.25"],["2","7","200","1.50"],["3","7","200","1.50"],["4","NULL","NULL","9.00"]]}
SELECT id, note, nr_sink_id, amount FROM invoices ORDER BY id;

-- query 7
-- @expect_update_count=0
CREATE TABLE mysql.${mysql_db}.archive_rows AS
SELECT amount, note FROM mysql.${mysql_db}.invoices WHERE id < 0;

-- query 8
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["amount","note"],"rows":[]}
SELECT amount, note FROM archive_rows;

-- query 9
-- @expect_update_count=4
INSERT INTO mysql.${mysql_db}.archive_rows
SELECT amount, note FROM mysql.${mysql_db}.invoices;

-- query 10
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["amount","note","copies"],"rows":[["0.25","7","1"],["1.50","7","2"],["9.00","NULL","1"]]}
SELECT amount, note, count(*) AS copies FROM archive_rows GROUP BY amount, note ORDER BY amount;

-- query 11
-- @expect_update_count=0
INSERT INTO mysql.${mysql_db}.archive_rows
SELECT amount, note FROM mysql.${mysql_db}.invoices WHERE id < 0;

-- query 12
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["table_name"],"rows":[["archive_rows"],["invoices"]]}
SELECT TABLE_NAME AS table_name FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() ORDER BY TABLE_NAME;
