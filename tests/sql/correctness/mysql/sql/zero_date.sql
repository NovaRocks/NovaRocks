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
-- @only_trino=true
-- @expect_trino_error=JDBC_ERROR,EXTERNAL
SELECT id, dt FROM mysql.${mysql_db}.dates ORDER BY id;

-- query 5
SELECT id, dt FROM mysql_zero.${mysql_db}.dates ORDER BY id;

-- query 6
-- @skip_trino=The driver reports conversion failures as JDBC_ERROR.
-- @expect_error_tier=drift
-- @expect_error=MySQL zero date cannot be converted
SELECT id, dt FROM mysql.${mysql_db}.dates ORDER BY id;

-- query 7
-- @mysql_native={"op":"prepare","db":"case","role":"setup"}
SET SESSION sql_mode = '';
CREATE TABLE required_dates (id INT PRIMARY KEY, d DATE NOT NULL, dt DATETIME NOT NULL);
INSERT INTO required_dates VALUES (1, '0000-00-00', '0000-00-00 00:00:00'), (2,'2024-02-29','2024-02-29 23:59:59');

-- query 8
-- @skip_trino=The nullable conversion also applies to NOT NULL columns.
SELECT count(d) AS days_present, count(dt) AS times_present,
       count_if(d IS NULL) AS days_missing, count_if(dt IS NULL) AS times_missing
FROM mysql_zero.${mysql_db}.required_dates;

-- query 9
-- @skip_trino=The local date decoder must report an invalid date before comparison.
-- @expect_error_tier=drift
-- @expect_error=MySQL zero date cannot be converted
SELECT id FROM mysql.${mysql_db}.required_dates WHERE d = DATE '2024-02-29';

-- query 10
-- @skip_trino=The local date decoder must report an invalid date before comparison.
-- @expect_error_tier=drift
-- @expect_error=MySQL zero date cannot be converted
WITH SESSION allow_pushdown_into_connectors = false
SELECT id FROM mysql.${mysql_db}.required_dates WHERE d = DATE '2024-02-29';
