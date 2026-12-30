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
CREATE VIEW current_customers AS SELECT 17 AS customer_id;

-- query 2
-- @expect_trino_error=SCHEMA_NOT_EMPTY,USER_ERROR
-- @expect_error=Cannot drop non-empty schema
DROP SCHEMA mysql.${mysql_db} RESTRICT;

-- query 3
-- @expect_trino_error=SCHEMA_NOT_EMPTY,USER_ERROR
-- @expect_error=Cannot drop non-empty schema
DROP SCHEMA IF EXISTS mysql.${mysql_db};

-- query 4
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["customer_id"],"rows":[["17"]]}
SELECT customer_id FROM current_customers;

-- query 5
-- @expect_update_count=NULL
DROP SCHEMA mysql.${mysql_db} CASCADE;

-- query 6
-- @expect_update_count=NULL
CREATE SCHEMA mysql.${mysql_db};

-- query 7
-- @expect_update_count=NULL
CREATE TABLE mysql.${mysql_db}.summary (
    region_id INTEGER NOT NULL,
    item_id BIGINT NOT NULL,
    amount DECIMAL(15,3)
) COMMENT 'initial' WITH (primary_key = ARRAY['item_id', 'region_id']);

-- query 8
-- @expect_trino_error=TABLE_ALREADY_EXISTS,USER_ERROR
CREATE TABLE mysql.${mysql_db}.summary (bad INTEGER);

-- query 9
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["column_name","nullable","column_type"],"rows":[["region_id","NO","int"],["item_id","NO","bigint"],["amount","YES","decimal(15,3)"]]}
SELECT COLUMN_NAME AS column_name, IS_NULLABLE AS nullable, COLUMN_TYPE AS column_type
FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='summary' ORDER BY ORDINAL_POSITION;

-- query 10
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["column_name"],"rows":[["item_id"],["region_id"]]}
SELECT COLUMN_NAME AS column_name FROM information_schema.STATISTICS
WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='summary' AND INDEX_NAME='PRIMARY' ORDER BY SEQ_IN_INDEX;

-- query 11
-- @expect_update_count=NULL
ALTER TABLE mysql.${mysql_db}.summary ADD COLUMN seq INTEGER FIRST;

-- query 12
-- @expect_update_count=NULL
ALTER TABLE mysql.${mysql_db}.summary ADD COLUMN metric REAL AFTER item_id;

-- query 13
-- @expect_update_count=NULL
ALTER TABLE mysql.${mysql_db}.summary ADD COLUMN extras VARBINARY;

-- query 14
-- @expect_update_count=NULL
ALTER TABLE mysql.${mysql_db}.summary RENAME COLUMN seq TO rank_id;

-- query 15
-- @expect_update_count=NULL
ALTER TABLE mysql.${mysql_db}.summary DROP COLUMN amount;

-- query 16
-- @expect_update_count=NULL
ALTER TABLE mysql.${mysql_db}.summary RENAME TO mysql.${mysql_db}.totals;

-- query 17
-- @expect_update_count=NULL
COMMENT ON TABLE mysql.${mysql_db}.totals IS 'last week''s orders';

-- query 18
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["table_name","table_comment"],"rows":[["totals","last week's orders"]]}
SELECT TABLE_NAME AS table_name, TABLE_COMMENT AS table_comment FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE();

-- query 19
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["column_name","column_type"],"rows":[["rank_id","int"],["region_id","int"],["item_id","bigint"],["metric","float"],["extras","mediumblob"]]}
SELECT COLUMN_NAME AS column_name, COLUMN_TYPE AS column_type
FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='totals' ORDER BY ORDINAL_POSITION;

-- query 20
-- @expect_update_count=NULL
COMMENT ON TABLE mysql.${mysql_db}.totals IS NULL;

-- query 21
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["comment_length"],"rows":[["0"]]}
SELECT LENGTH(TABLE_COMMENT) AS comment_length FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='totals';

-- query 22
-- @expect_update_count=NULL
DROP TABLE mysql.${mysql_db}.totals;

-- query 23
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["remaining"],"rows":[["0"]]}
SELECT count(*) AS remaining FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE();

-- query 24
-- @expect_update_count=NULL
CREATE TABLE mysql.${mysql_db}.types_written (
    a VARCHAR(255), b VARCHAR(256), c VARCHAR(65536), d VARCHAR, j JSON,
    clock_value TIME(6), local_value TIMESTAMP(6), zoned_value TIMESTAMP(6) WITH TIME ZONE
);

-- query 25
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["column_name","column_type"],"rows":[["a","tinytext"],["b","text"],["c","mediumtext"],["d","longtext"],["j","json"],["clock_value","time(6)"],["local_value","datetime(6)"],["zoned_value","timestamp(6)"]]}
SELECT COLUMN_NAME AS column_name, COLUMN_TYPE AS column_type
FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='types_written' ORDER BY ORDINAL_POSITION;
