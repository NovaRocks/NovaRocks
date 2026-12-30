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
CREATE TABLE inbox (id INT PRIMARY KEY, body VARCHAR(20), marker INT);

-- query 2
-- @expect_update_count=NULL
CALL mysql.system.execute(query => 'SET @marker = 1');

-- query 3
-- @expect_update_count=NULL
CALL mysql.system.execute('INSERT /* semi;colon */ INTO ${mysql_db}.inbox VALUES (7,''a;b'',@marker)');

-- query 4
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["id","body","marker"],"rows":[["7","a;b","NULL"]]}
SELECT id, body, marker FROM inbox ORDER BY id;

-- query 5
-- @expect_update_count=NULL
CALL mysql.system.flush_metadata_cache();

-- query 6
SELECT q.id, CAST(q.body AS VARCHAR) AS body, q.marker
FROM TABLE(mysql.system.query(query => 'SELECT id, body, marker FROM ${mysql_db}.inbox')) q ORDER BY q.id;

-- query 7
SELECT count(*) AS n FROM TABLE(mysql.system.query('SELECT id FROM ${mysql_db}.inbox WHERE id > 7'));

-- query 8
SELECT order_id FROM TABLE(mysql.system.query('SELECT order_id FROM shop.orders WHERE customer_id=7')) ORDER BY order_id;
