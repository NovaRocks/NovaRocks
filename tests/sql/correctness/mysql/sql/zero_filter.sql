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
SET SESSION sql_mode = '';
CREATE TABLE dates (id INT PRIMARY KEY, dt DATETIME);
INSERT INTO dates VALUES
    (1, '0000-00-00 00:00:00'),
    (2, NULL),
    (3, '2024-02-29 23:59:59');

-- query 2
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["id","dt","missing"],"rows":[["1","0000-00-00 00:00:00","0"],["2","NULL","1"],["3","2024-02-29 23:59:59","0"]]}
SELECT id, dt, dt IS NULL AS missing FROM dates ORDER BY id;

-- query 3
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["missing","present_count"],"rows":[["1","2"]]}
SELECT SUM(dt IS NULL) AS missing, COUNT(dt) AS present_count FROM dates;

-- query 4
SELECT id, dt FROM mysql_zero.${mysql_db}.dates ORDER BY id;

-- query 5
-- @only_trino=true
SELECT id FROM mysql_zero.${mysql_db}.dates WHERE dt IS NULL ORDER BY id;

-- query 6
-- @only_trino=true
-- @skip_result_check=true
-- @exact_explain_estimates=true
EXPLAIN SELECT id FROM mysql_zero.${mysql_db}.dates WHERE dt IS NULL ORDER BY id;

-- query 7
-- @only_trino=true
WITH SESSION allow_pushdown_into_connectors = false
SELECT id FROM mysql_zero.${mysql_db}.dates WHERE dt IS NULL ORDER BY id;

-- query 8
-- @only_trino=true
-- @skip_result_check=true
-- @exact_explain_estimates=true
EXPLAIN WITH SESSION allow_pushdown_into_connectors = false
SELECT id FROM mysql_zero.${mysql_db}.dates WHERE dt IS NULL ORDER BY id;

-- query 9
-- @only_trino=true
SELECT count(dt) AS present_count FROM mysql_zero.${mysql_db}.dates;

-- query 10
-- @only_trino=true
-- @skip_result_check=true
-- @exact_explain_estimates=true
EXPLAIN SELECT count(dt) AS present_count FROM mysql_zero.${mysql_db}.dates;

-- query 11
-- @only_trino=true
WITH SESSION allow_pushdown_into_connectors = false
SELECT count(dt) AS present_count FROM mysql_zero.${mysql_db}.dates;

-- query 12
-- @only_trino=true
-- @skip_result_check=true
-- @exact_explain_estimates=true
EXPLAIN WITH SESSION allow_pushdown_into_connectors = false
SELECT count(dt) AS present_count FROM mysql_zero.${mysql_db}.dates;

-- query 13
-- @skip_trino=Local null filtering follows zero-date conversion.
SELECT id FROM mysql_zero.${mysql_db}.dates WHERE dt IS NULL ORDER BY id;

-- query 14
-- @skip_trino=Local counting follows zero-date conversion.
SELECT count(dt) AS present_count FROM mysql_zero.${mysql_db}.dates;
