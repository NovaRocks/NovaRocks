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
CREATE TABLE ranked (id INT PRIMARY KEY, buyer INT, amount INT, label VARCHAR(8) COLLATE utf8mb4_general_ci);
INSERT INTO ranked VALUES
  (1,7,1,'a'), (2,7,1,'Z'), (3,7,1,NULL),
  (4,8,NULL,NULL), (5,9,1,NULL), (6,9,1,NULL), (7,9,1,NULL);

-- query 2
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["lo","hi","total","present"],"rows":[["a","Z","7","6"]]}
SELECT MIN(label) AS lo, MAX(label) AS hi, COUNT(*) AS total, COUNT(amount) AS present FROM ranked;

-- query 3
SELECT buyer, count(amount) AS paid FROM mysql.${mysql_db}.ranked GROUP BY buyer HAVING count(amount) >= 2 ORDER BY paid DESC, buyer LIMIT 2;

-- query 4
WITH SESSION allow_pushdown_into_connectors = false
SELECT buyer, count(amount) AS paid FROM mysql.${mysql_db}.ranked GROUP BY buyer HAVING count(amount) >= 2 ORDER BY paid DESC, buyer LIMIT 2;

-- query 5
SELECT id FROM mysql.${mysql_db}.ranked ORDER BY amount DESC NULLS FIRST, id LIMIT 3;

-- query 6
WITH SESSION allow_pushdown_into_connectors = false
SELECT id FROM mysql.${mysql_db}.ranked ORDER BY amount DESC NULLS FIRST, id LIMIT 3;

-- query 7
SELECT count(*) AS n, sum(amount) AS total FROM (SELECT amount FROM mysql.${mysql_db}.ranked ORDER BY id LIMIT 4) AS t;

-- query 8
WITH SESSION allow_pushdown_into_connectors = false
SELECT count(*) AS n, sum(amount) AS total FROM (SELECT amount FROM mysql.${mysql_db}.ranked ORDER BY id LIMIT 4) AS t;

-- query 9
SELECT min(label) AS lo, max(label) AS hi FROM mysql.${mysql_db}.ranked;

-- query 10
WITH SESSION allow_pushdown_into_connectors = false
SELECT min(label) AS lo, max(label) AS hi FROM mysql.${mysql_db}.ranked;

-- query 11
SELECT count(*) AS n, count(amount) AS present, sum(amount) AS total, avg(amount) AS mean_value, min(amount) AS lo, max(amount) AS hi FROM mysql.${mysql_db}.ranked WHERE id < 0;

-- query 12
WITH SESSION allow_pushdown_into_connectors = false
SELECT count(*) AS n, count(amount) AS present, sum(amount) AS total, avg(amount) AS mean_value, min(amount) AS lo, max(amount) AS hi FROM mysql.${mysql_db}.ranked WHERE id < 0;

-- query 13
SELECT count(*) AS n, count(amount) AS present, sum(amount) AS total, avg(amount) AS mean_value, min(amount) AS lo, max(amount) AS hi FROM mysql.${mysql_db}.ranked WHERE id = 4;

-- query 14
WITH SESSION allow_pushdown_into_connectors = false
SELECT count(*) AS n, count(amount) AS present, sum(amount) AS total, avg(amount) AS mean_value, min(amount) AS lo, max(amount) AS hi FROM mysql.${mysql_db}.ranked WHERE id = 4;

-- query 15
SELECT count(*) AS n, count(amount) AS present, sum(amount) AS total, avg(amount) AS mean_value, min(amount) AS lo, max(amount) AS hi FROM mysql.${mysql_db}.ranked WHERE id = 1;

-- query 16
WITH SESSION allow_pushdown_into_connectors = false
SELECT count(*) AS n, count(amount) AS present, sum(amount) AS total, avg(amount) AS mean_value, min(amount) AS lo, max(amount) AS hi FROM mysql.${mysql_db}.ranked WHERE id = 1;

-- query 17
SELECT stddev_samp(amount) AS sd, stddev_pop(amount) AS pd, var_samp(amount) AS sv, var_pop(amount) AS pv FROM mysql.${mysql_db}.ranked WHERE id = 1;

-- query 18
WITH SESSION allow_pushdown_into_connectors = false
SELECT stddev_samp(amount) AS sd, stddev_pop(amount) AS pd, var_samp(amount) AS sv, var_pop(amount) AS pv FROM mysql.${mysql_db}.ranked WHERE id = 1;

-- query 19
SELECT buyer, count(*) AS n FROM mysql.${mysql_db}.ranked WHERE id < 0 GROUP BY buyer;

-- query 20
WITH SESSION allow_pushdown_into_connectors = false
SELECT buyer, count(*) AS n FROM mysql.${mysql_db}.ranked WHERE id < 0 GROUP BY buyer;

-- query 21
SELECT id FROM mysql.${mysql_db}.ranked WHERE label LIKE 'a%' ORDER BY id;

-- query 22
WITH SESSION allow_pushdown_into_connectors = false
SELECT id FROM mysql.${mysql_db}.ranked WHERE label LIKE 'a%' ORDER BY id;
