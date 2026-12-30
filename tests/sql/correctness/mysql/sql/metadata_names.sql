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
CREATE TABLE `price_%` (`Item` BIGINT UNSIGNED NOT NULL COMMENT 'public id');
CREATE TABLE price_1 (decoy INT);
CREATE VIEW shown AS SELECT `Item` FROM `price_%`;
CREATE TABLE Mixed (value_a INT);
CREATE TABLE mixed (value_b BIGINT);

-- query 2
DESCRIBE mysql.${mysql_db}."price_%";

-- query 3
DESCRIBE mysql_limited.shop.orders;

-- query 4
SELECT table_name, column_name FROM mysql_limited.information_schema.columns
WHERE table_schema = 'shop' ORDER BY table_name, ordinal_position;

-- query 5
SELECT column_name, data_type FROM mysql.information_schema.columns
WHERE table_schema = '${mysql_db}' AND table_name = 'shown';

-- query 6
-- @skip_trino=NovaRocks reports the conflicting public name.
-- @expect_error_tier=drift
-- @expect_error=Ambiguous MySQL identifier
DESCRIBE mysql_names.${mysql_db}.mixed;

-- query 7
-- @only_trino=true
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
DESCRIBE mysql_names.${mysql_db}.mixed;
