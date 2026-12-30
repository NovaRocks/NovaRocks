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
CREATE TABLE amounts (amount DECIMAL(40,8) PRIMARY KEY, customer_code INT NOT NULL);
INSERT INTO amounts VALUES (12.00, 7), (12.01, 9);

-- query 2
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["customer_code","amount","matches_twelve"],"rows":[["7","12.00000000","1"],["9","12.01000000","0"]]}
SELECT customer_code, amount, amount = 12 AS matches_twelve
FROM amounts ORDER BY customer_code;

-- query 3
SET SESSION mysql.decimal_mapping = 'ALLOW_OVERFLOW';

-- query 4
SET SESSION mysql.decimal_default_scale = 0;

-- query 5
SET SESSION mysql.decimal_rounding_mode = 'HALF_UP';

-- query 6
SELECT customer_code, typeof(amount) AS logical_type, amount
FROM mysql.${mysql_db}.amounts ORDER BY customer_code;

-- query 7
-- @only_trino=true
SELECT customer_code FROM mysql.${mysql_db}.amounts WHERE amount = 12 ORDER BY customer_code;

-- query 8
-- @skip_result_check=true
-- @exact_explain_estimates=true
EXPLAIN SELECT customer_code FROM mysql.${mysql_db}.amounts WHERE amount = 12 ORDER BY customer_code;

-- query 9
WITH SESSION allow_pushdown_into_connectors = false
SELECT customer_code FROM mysql.${mysql_db}.amounts WHERE amount = 12 ORDER BY customer_code;

-- query 10
-- @skip_result_check=true
-- @exact_explain_estimates=true
EXPLAIN WITH SESSION allow_pushdown_into_connectors = false
SELECT customer_code FROM mysql.${mysql_db}.amounts WHERE amount = 12 ORDER BY customer_code;

-- query 11
-- @skip_trino=Trino pushes the original decimal comparison. Local comparison uses both rounded values.
SELECT customer_code FROM mysql.${mysql_db}.amounts WHERE amount = 12 ORDER BY customer_code;

-- query 12
-- @skip_trino=Grouping or joining the original MySQL values can precede conversion.
SELECT amount, count(*) AS n FROM mysql.${mysql_db}.amounts GROUP BY amount ORDER BY amount;

-- query 13
WITH SESSION allow_pushdown_into_connectors = false
SELECT amount, count(*) AS n FROM mysql.${mysql_db}.amounts GROUP BY amount ORDER BY amount;

-- query 14
-- @skip_trino=Grouping or joining the original MySQL values can precede conversion.
SELECT count(*) AS n FROM mysql.${mysql_db}.amounts a JOIN mysql.${mysql_db}.amounts b ON a.amount = b.amount;

-- query 15
WITH SESSION allow_pushdown_into_connectors = false
SELECT count(*) AS n FROM mysql.${mysql_db}.amounts a JOIN mysql.${mysql_db}.amounts b ON a.amount = b.amount;

-- query 16
SET SESSION mysql.decimal_default_scale = 2;

-- query 17
SELECT amount, count(*) AS n FROM mysql.${mysql_db}.amounts GROUP BY amount ORDER BY amount;

-- query 18
WITH SESSION allow_pushdown_into_connectors = false
SELECT amount, count(*) AS n FROM mysql.${mysql_db}.amounts GROUP BY amount ORDER BY amount;

-- query 19
SELECT count(*) AS n FROM mysql.${mysql_db}.amounts a JOIN mysql.${mysql_db}.amounts b ON a.amount = b.amount;

-- query 20
WITH SESSION allow_pushdown_into_connectors = false
SELECT count(*) AS n FROM mysql.${mysql_db}.amounts a JOIN mysql.${mysql_db}.amounts b ON a.amount = b.amount;
