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
SET SESSION mysql.decimal_rounding_mode = 'UNNECESSARY';

-- query 6
-- @only_trino=true
-- @expect_trino_error=JDBC_ERROR,EXTERNAL
SELECT amount FROM mysql.${mysql_db}.amounts WHERE customer_code = 9;

-- query 7
-- @skip_trino=The driver reports conversion failures as JDBC_ERROR.
-- @expect_error_tier=drift
-- @expect_error=MySQL decimal rounding necessary
SELECT amount FROM mysql.${mysql_db}.amounts WHERE customer_code = 9;
