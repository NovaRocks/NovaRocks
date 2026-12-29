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
CREATE TABLE prices (id INT, amount DECIMAL(40,8));
CREATE TABLE oversize (amount DECIMAL(40,8));

-- query 2
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["column_name","column_type"],"rows":[["id","int"],["amount","decimal(40,8)"]]}
SELECT COLUMN_NAME AS column_name, COLUMN_TYPE AS column_type FROM information_schema.COLUMNS
WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'prices' ORDER BY ORDINAL_POSITION;

-- query 3
DESCRIBE mysql_cached.${mysql_db}.prices;

-- query 4
SELECT column_name, data_type FROM mysql_cached.information_schema.columns
WHERE table_schema = '${mysql_db}' AND table_name = 'prices' ORDER BY ordinal_position;

-- query 5
DESCRIBE mysql_cached.${mysql_db}.oversize;

-- query 6
SET SESSION mysql_cached.decimal_mapping = 'STRICT';

-- query 7
DESCRIBE mysql_cached.${mysql_db}.prices;

-- query 8
SELECT column_name, data_type FROM mysql_cached.information_schema.columns
WHERE table_schema = '${mysql_db}' AND table_name = 'prices' ORDER BY ordinal_position;

-- query 9
SHOW TABLES FROM mysql_cached.${mysql_db};

-- query 10
SELECT table_name, column_name FROM mysql_cached.information_schema.columns
WHERE table_schema = '${mysql_db}' ORDER BY table_name, ordinal_position;

-- query 11
-- @skip_trino=NovaRocks keeps an existing all-ignored table distinct from absence.
-- @expect_error_tier=drift
-- @expect_error=no supported columns
DESCRIBE mysql_cached.${mysql_db}.oversize;

-- query 12
-- @only_trino=true
-- @expect_trino_error=TABLE_NOT_FOUND,USER_ERROR
DESCRIBE mysql_cached.${mysql_db}.oversize;

-- query 13
SET SESSION mysql_cached.unsupported_type_handling = 'CONVERT_TO_VARCHAR';

-- query 14
DESCRIBE mysql_cached.${mysql_db}.prices;

-- query 15
SELECT column_name, data_type FROM mysql_cached.information_schema.columns
WHERE table_schema = '${mysql_db}' AND table_name = 'prices' ORDER BY ordinal_position;

-- query 16
SET SESSION mysql_cached.decimal_mapping = 'ALLOW_OVERFLOW';

-- query 17
SET SESSION mysql_cached.decimal_default_scale = 0;

-- query 18
SET SESSION mysql_cached.decimal_rounding_mode = 'HALF_UP';

-- query 19
DESCRIBE mysql_cached.${mysql_db}.prices;

-- query 20
SELECT column_name, data_type FROM mysql_cached.information_schema.columns
WHERE table_schema = '${mysql_db}' AND table_name = 'prices' ORDER BY ordinal_position;

-- query 21
-- @expect_update_count=NULL
RESET SESSION mysql_cached.decimal_mapping;

-- query 22
-- @expect_update_count=NULL
RESET SESSION mysql_cached.decimal_default_scale;

-- query 23
-- @expect_update_count=NULL
RESET SESSION mysql_cached.decimal_rounding_mode;

-- query 24
-- @expect_update_count=NULL
RESET SESSION mysql_cached.unsupported_type_handling;

-- query 25
DESCRIBE mysql_cached.${mysql_db}.prices;

-- query 26
SELECT column_name, data_type FROM mysql_cached.information_schema.columns
WHERE table_schema = '${mysql_db}' AND table_name = 'prices' ORDER BY ordinal_position;

-- query 27
DESCRIBE mysql_cached.${mysql_db}.oversize;
