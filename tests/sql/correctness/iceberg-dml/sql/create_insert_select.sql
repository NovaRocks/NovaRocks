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

-- @order_sensitive=true
-- Test Objective:
-- 1. Validate CREATE TABLE and multi-row INSERT for primitive + nullable values on Iceberg.
-- 2. Validate deterministic read-back for inserted rows.
-- query 1
DROP TABLE IF EXISTS ${case_db}.t_basic;
-- query 2
CREATE TABLE ${case_db}.t_basic (
  id BIGINT,
  name VARCHAR,
  qty BIGINT
);
-- query 3
INSERT INTO ${case_db}.t_basic VALUES
  ROW(1, 'apple', 10),
  ROW(2, 'banana', 20),
  ROW(3, 'banana', NULL);
-- query 4
SELECT id, name, qty
FROM ${case_db}.t_basic
ORDER BY id;

-- query 5
-- @skip_result_check=true
CREATE TABLE ice_rest.${case_db_2}.orders (id BIGINT);
CREATE TABLE ice_rest.${case_db}.orders (id BIGINT);
CREATE TABLE ice_rest.${case_db_2}.report (id BIGINT);
INSERT INTO ice_rest.${case_db}.orders VALUES 101;
INSERT INTO ice_rest.${case_db_2}.orders VALUES 202;

-- query 6
-- @skip_result_check=true
-- @db=ice_rest.${case_db}
INSERT INTO ice_rest.${case_db_2}.report SELECT id FROM orders;

-- query 7
-- @skip_result_check=true
INSERT INTO ice_rest.${case_db_2}.report SELECT id + 1000 FROM ice_rest.${case_db}.orders;

-- query 8
-- @skip_result_check=true
INSERT INTO ice_rest.${case_db_2}.report SELECT id + 2000 FROM ice_rest.${case_db_2}.orders;

-- query 9
SELECT id FROM ice_rest.${case_db_2}.report ORDER BY id;

-- query 10
-- @skip_result_check=true
-- @db=ice_rest.${case_db}
EXECUTE IMMEDIATE 'INSERT INTO ice_rest.${case_db_2}.report SELECT id FROM t_basic ORDER BY id LIMIT ?' USING 1 + 1;

-- query 11
SELECT count(*) AS n FROM ice_rest.${case_db_2}.report;

-- query 12
-- @skip_result_check=true
-- @db=ice_rest.${case_db}
PREPARE copy_orders FROM INSERT INTO ice_rest.${case_db_2}.report SELECT id FROM t_basic ORDER BY id LIMIT ?;

-- query 13
-- @db=ice_rest.${case_db}
EXPLAIN (TYPE VALIDATE) EXECUTE copy_orders USING 1 + 1;

-- query 14
-- @db=ice_rest.${case_db}
EXPLAIN (TYPE VALIDATE) EXECUTE IMMEDIATE 'INSERT INTO ice_rest.${case_db_2}.report SELECT id FROM t_basic ORDER BY id LIMIT ?' USING 1 + 1;

-- query 15
-- @skip_result_check=true
DEALLOCATE PREPARE copy_orders;

-- query 16
EXPLAIN (TYPE VALIDATE) INSERT INTO ice_rest.${case_db_2}.report VALUES 1000;

-- query 17
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
EXPLAIN (TYPE VALIDATE) INSERT INTO ice_rest.${case_db_2}.report (missing) VALUES 1;

-- query 18
-- @expect_trino_error=DUPLICATE_COLUMN_NAME,USER_ERROR
EXPLAIN (TYPE VALIDATE) INSERT INTO ice_rest.${case_db_2}.report (id, id) VALUES (1,2);

-- query 19
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
EXPLAIN (TYPE VALIDATE) INSERT INTO ice_rest.${case_db_2}.report (id) VALUES (1,2);

-- query 20
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
EXPLAIN (TYPE VALIDATE) INSERT INTO ice_rest.${case_db_2}.report (id) SELECT * FROM ice_rest.${case_db}.t_basic;

-- query 21
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
EXPLAIN (TYPE VALIDATE) INSERT INTO ice_rest.${case_db_2}.report SELECT * FROM ice_rest.${case_db}.t_basic;

-- query 22
-- @skip_result_check=true
DROP TABLE ice_rest.${case_db_2}.orders;
CREATE TABLE ice_rest.${case_db_2}.orders (id VARCHAR);
INSERT INTO ice_rest.${case_db_2}.orders VALUES 'not a number';

-- query 23
-- @db=ice_rest.${case_db}
EXPLAIN (TYPE VALIDATE) INSERT INTO ice_rest.${case_db_2}.report SELECT id FROM orders;

-- query 24
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
EXPLAIN (TYPE VALIDATE) INSERT INTO ice_rest.${case_db_2}.report SELECT id FROM ice_rest.${case_db_2}.orders;

-- query 25
SELECT id FROM ice_rest.${case_db_2}.report ORDER BY id;

-- query 26
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
EXPLAIN (TYPE VALIDATE) INSERT INTO ice_rest.${case_db_2}.report ("id ") VALUES 42;

-- query 27
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
INSERT INTO ice_rest.${case_db_2}.report ("bad-name") VALUES 42;

-- query 28
-- @skip_result_check=true
-- @db=ice_rest.${case_db}
EXECUTE IMMEDIATE 'INSERT INTO ice_rest.${case_db_2}.report SELECT id FROM orders OFFSET ? ROWS FETCH FIRST ? ROWS ONLY' USING 0, 1;

-- query 29
SELECT id FROM ice_rest.${case_db_2}.report ORDER BY id;

-- query 30
-- @skip_result_check=true
CREATE TABLE ice_rest.${case_db_2}.ordered_source (id BIGINT);

-- query 31
-- A table keeps no order. The source order only decides which rows a count keeps.
-- @expect_update_count=4
INSERT INTO ice_rest.${case_db_2}.ordered_source SELECT x FROM (VALUES 3, 1, 2, 1) t(x) ORDER BY x;

-- query 32
SELECT id, count(*) AS n FROM ice_rest.${case_db_2}.ordered_source GROUP BY id ORDER BY id;

-- query 33
-- @expect_update_count=2
INSERT INTO ice_rest.${case_db_2}.ordered_source SELECT x + 10 FROM (VALUES 3, 1, 2) t(x) ORDER BY x LIMIT 2;

-- query 34
SELECT id FROM ice_rest.${case_db_2}.ordered_source WHERE id > 10 ORDER BY id;

-- query 35
-- @skip_result_check=true
DROP TABLE ice_rest.${case_db_2}.ordered_source;
DROP TABLE ice_rest.${case_db_2}.report;
DROP TABLE ice_rest.${case_db_2}.orders;
DROP TABLE ice_rest.${case_db}.orders;
