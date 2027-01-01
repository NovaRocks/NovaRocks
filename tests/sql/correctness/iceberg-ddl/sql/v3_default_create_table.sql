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
-- Test Point: Iceberg v3 CREATE TABLE with non-NULL DEFAULT persists initial/write-default and INSERT (col list) materializes write-default.
-- Method: CREATE v3 table with `b INT DEFAULT 5`, INSERT with explicit column list omitting b, INSERT including b, then SELECT both rows.
-- Scope: CREATE TABLE DEFAULT capture, write-default materialization on VALUES INSERT, read-back of physically materialized values.

-- query 1
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.t_v3_default_ct ;
CREATE TABLE ${case_db}.t_v3_default_ct (
  a INT,
  b INT DEFAULT 5
) WITH (format_version = 3);
INSERT INTO ${case_db}.t_v3_default_ct (a) VALUES ROW(1);
INSERT INTO ${case_db}.t_v3_default_ct (a, b) VALUES ROW(2, 7);

-- query 2
SELECT a, b FROM ${case_db}.t_v3_default_ct ORDER BY a;

-- query 3
-- @skip_result_check=true
DROP TABLE ${case_db}.t_v3_default_ct ;

-- query 4
-- The statement SHOW CREATE TABLE prints declares the same defaults again.
-- @skip_result_check=true
CREATE TABLE ${case_db}.t_v3_default_shown (
  id INT,
  c_bool boolean DEFAULT true,
  c_int integer DEFAULT -3,
  c_bigint bigint DEFAULT 4,
  c_real real DEFAULT REAL '1.5',
  c_double double DEFAULT DOUBLE '2.25',
  c_decimal decimal(10, 2) DEFAULT DECIMAL '3.10',
  c_varchar varchar DEFAULT 'it''s',
  c_date date DEFAULT DATE '2024-01-01',
  c_time time(6) DEFAULT TIME '01:02:03.123456',
  c_timestamp timestamp(6) DEFAULT TIMESTAMP '2024-01-01 00:00:00.123456',
  c_zoned timestamp(6) with time zone DEFAULT TIMESTAMP '2024-01-01 00:00:00.123456 UTC',
  c_uuid uuid DEFAULT UUID '406caec7-68b9-4778-81b2-a12ece70c8b1',
  c_binary varbinary DEFAULT X'00FF'
) WITH (format_version = 3);
INSERT INTO ${case_db}.t_v3_default_shown (id) VALUES ROW(1);

-- query 5
-- @result_contains=c_bool boolean DEFAULT
-- @result_contains=c_int integer DEFAULT -3
-- @result_contains=c_bigint bigint DEFAULT 4
-- @result_contains=c_real real DEFAULT REAL '1.5'
-- @result_contains=c_double double DEFAULT DOUBLE '2.25'
-- @result_contains=c_decimal decimal(10, 2) DEFAULT DECIMAL '3.10'
-- @result_contains=c_varchar varchar DEFAULT 'it''s'
-- @result_contains=c_date date DEFAULT DATE '2024-01-01'
-- @result_contains=DEFAULT TIME '01:02:03.123456'
-- @result_contains=DEFAULT TIMESTAMP '2024-01-01 00:00:00.123456'
-- @result_contains=DEFAULT TIMESTAMP '2024-01-01 00:00:00.123456 UTC'
-- @result_contains=c_uuid uuid DEFAULT UUID '406caec7-68b9-4778-81b2-a12ece70c8b1'
-- @result_contains=c_binary varbinary DEFAULT X'00FF'
SHOW CREATE TABLE ${case_db}.t_v3_default_shown;

-- query 6
SELECT c_bool, c_int, c_bigint, c_real, c_double, c_decimal, c_varchar, c_date, c_time, c_timestamp, c_zoned, c_uuid, c_binary
FROM ${case_db}.t_v3_default_shown;

-- query 7
-- LIKE copies the defaults, including one whose column has no explicit value.
CREATE TABLE ${case_db}.t_v3_default_like (LIKE ${case_db}.t_v3_default_shown) WITH (format_version = 3);
INSERT INTO ${case_db}.t_v3_default_like (id) VALUES ROW(2);
SELECT id, c_bool, c_int, c_bigint, c_real, c_double, c_decimal, c_varchar, c_date, c_time, c_timestamp, c_zoned, c_uuid, c_binary
FROM ${case_db}.t_v3_default_like;

-- query 8
-- A format 2 table cannot hold the copied defaults.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_like_v2 (LIKE ${case_db}.t_v3_default_shown) WITH (format_version = 2);

-- query 9
-- A field added to a ROW column does not keep its default, so old rows read NULL.
CREATE TABLE ${case_db}.t_v3_default_row (id INT, r ROW(a INT)) WITH (format_version = 3);
INSERT INTO ${case_db}.t_v3_default_row VALUES (1, ROW(10)), (2, NULL);
ALTER TABLE ${case_db}.t_v3_default_row ADD COLUMN r.b DATE DEFAULT DATE '2024-01-01';
INSERT INTO ${case_db}.t_v3_default_row VALUES (3, ROW(30, NULL));
SELECT id, r FROM ${case_db}.t_v3_default_row ORDER BY id;

-- query 10
-- CREATE OR REPLACE follows the same rules.
CREATE OR REPLACE TABLE ${case_db}.t_v3_default_row (id INT, d DATE DEFAULT DATE '2024-02-29') WITH (format_version = 3);
INSERT INTO ${case_db}.t_v3_default_row (id) VALUES ROW(4);
SELECT id, d FROM ${case_db}.t_v3_default_row;

-- query 11
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
CREATE OR REPLACE TABLE ${case_db}.t_v3_default_row (id INT, d DATE DEFAULT '2024-02-29') WITH (format_version = 3);

-- query 12
-- @skip_result_check=true
DROP TABLE ${case_db}.t_v3_default_shown;
DROP TABLE ${case_db}.t_v3_default_like;
DROP TABLE ${case_db}.t_v3_default_row;
