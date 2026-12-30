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
CREATE TABLE items (id INT PRIMARY KEY, qty INT);
CREATE VIEW item_view AS SELECT id, qty FROM items;

-- query 2
SELECT count(*) AS n FROM mysql.${mysql_db}.item_view;

-- query 3
-- @mysql_native={"op":"prepare","db":"case","role":"setup"}
INSERT INTO items VALUES (7,NULL), (9,3);

-- query 4
SELECT count(*) AS n, count(qty) AS nonnull FROM mysql.${mysql_db}.items;

-- query 5
SELECT a.id AS first_id, b.id AS other_id, a.id AS repeated_id
FROM mysql.${mysql_db}.items a JOIN mysql.${mysql_db}.items b ON a.id < b.id;

-- query 6
-- @mysql_native={"op":"prepare","db":"case","role":"setup"}
INSERT INTO items VALUES (11,4);

-- query 7
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["id","qty"],"rows":[["7","NULL"],["9","3"],["11","4"]]}
SELECT id, qty FROM item_view ORDER BY id;

-- query 8
SELECT count(*) AS n, count(qty) AS nonnull FROM mysql.${mysql_db}.items;

-- query 9
SELECT count(*) AS n FROM mysql.${mysql_db}.item_view WHERE qty >= 3;
