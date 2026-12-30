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
CREATE TABLE durations (elapsed TIME NOT NULL, id INT PRIMARY KEY);
INSERT INTO durations VALUES ('26:00:00', 7);

-- query 2
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["elapsed","id"],"rows":[["26:00:00","7"]]}
SELECT elapsed, id FROM durations ORDER BY id;

-- query 3
-- @only_trino=true
-- @expect_trino_error=JDBC_ERROR,EXTERNAL
SELECT elapsed FROM mysql.${mysql_db}.durations;

-- query 4
SELECT id FROM mysql.${mysql_db}.durations;

-- query 5
-- @only_trino=true
-- @skip_result_check=true
-- @exact_explain_estimates=true
EXPLAIN SELECT id FROM mysql.${mysql_db}.durations;

-- query 6
-- @only_trino=true
WITH SESSION allow_pushdown_into_connectors = false
SELECT id FROM mysql.${mysql_db}.durations;

-- query 7
-- @only_trino=true
-- @skip_result_check=true
-- @exact_explain_estimates=true
EXPLAIN WITH SESSION allow_pushdown_into_connectors = false
SELECT id FROM mysql.${mysql_db}.durations;

-- query 8
SELECT 1 AS one FROM mysql.${mysql_db}.durations;

-- query 9
-- @only_trino=true
-- @skip_result_check=true
-- @exact_explain_estimates=true
EXPLAIN SELECT 1 AS one FROM mysql.${mysql_db}.durations;

-- query 10
-- @only_trino=true
WITH SESSION allow_pushdown_into_connectors = false
SELECT 1 AS one FROM mysql.${mysql_db}.durations;

-- query 11
-- @only_trino=true
-- @skip_result_check=true
-- @exact_explain_estimates=true
EXPLAIN WITH SESSION allow_pushdown_into_connectors = false
SELECT 1 AS one FROM mysql.${mysql_db}.durations;

-- query 12
SELECT count(*) AS total FROM mysql.${mysql_db}.durations;

-- query 13
-- @only_trino=true
-- @skip_result_check=true
-- @exact_explain_estimates=true
EXPLAIN SELECT count(*) AS total FROM mysql.${mysql_db}.durations;

-- query 14
-- @only_trino=true
WITH SESSION allow_pushdown_into_connectors = false
SELECT count(*) AS total FROM mysql.${mysql_db}.durations;

-- query 15
-- @only_trino=true
-- @skip_result_check=true
-- @exact_explain_estimates=true
EXPLAIN WITH SESSION allow_pushdown_into_connectors = false
SELECT count(*) AS total FROM mysql.${mysql_db}.durations;

-- query 16
-- @skip_trino=The driver reports conversion failures as JDBC_ERROR.
-- @expect_error_tier=drift
-- @expect_error=MySQL TIME outside time of day
SELECT elapsed FROM mysql.${mysql_db}.durations;
