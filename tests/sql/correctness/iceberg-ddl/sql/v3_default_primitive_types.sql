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
-- Test Point: the literal forms each primitive column type accepts and refuses as a DEFAULT.
-- Method: declare defaults through CREATE TABLE and ALTER TABLE ADD COLUMN, then read rows written before and after the column. A refused default leaves the table unchanged.
-- Scope: INVALID_DEFAULT_COLUMN_VALUE means the value cannot be stored. INVALID_ARGUMENTS means it converts but must be written in the form of the column type.

-- query 1
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.t_v3_default_types ;
CREATE TABLE ${case_db}.t_v3_default_types (
  id INT
) WITH (format_version = 3);
INSERT INTO ${case_db}.t_v3_default_types VALUES ROW(1);
ALTER TABLE ${case_db}.t_v3_default_types ADD COLUMN c_bool BOOLEAN DEFAULT TRUE;
ALTER TABLE ${case_db}.t_v3_default_types ADD COLUMN c_tinyint TINYINT DEFAULT 1;
ALTER TABLE ${case_db}.t_v3_default_types ADD COLUMN c_smallint SMALLINT DEFAULT 2;
ALTER TABLE ${case_db}.t_v3_default_types ADD COLUMN c_int INT DEFAULT -3;
ALTER TABLE ${case_db}.t_v3_default_types ADD COLUMN c_bigint BIGINT DEFAULT 4;
ALTER TABLE ${case_db}.t_v3_default_types ADD COLUMN c_float REAL DEFAULT 1.5;
ALTER TABLE ${case_db}.t_v3_default_types ADD COLUMN c_double DOUBLE DEFAULT 2.25;
ALTER TABLE ${case_db}.t_v3_default_types ADD COLUMN c_decimal DECIMAL(10,2) DEFAULT 3.14;
ALTER TABLE ${case_db}.t_v3_default_types ADD COLUMN c_string VARCHAR DEFAULT 'it''s';
ALTER TABLE ${case_db}.t_v3_default_types ADD COLUMN c_date DATE DEFAULT DATE '1970-01-02';
ALTER TABLE ${case_db}.t_v3_default_types ADD COLUMN c_time TIME(6) DEFAULT TIME '01:02:03.5';
ALTER TABLE ${case_db}.t_v3_default_types ADD COLUMN c_timestamp TIMESTAMP(6) DEFAULT TIMESTAMP '1970-01-01 00:00:01';
ALTER TABLE ${case_db}.t_v3_default_types ADD COLUMN c_zoned TIMESTAMP(6) WITH TIME ZONE DEFAULT TIMESTAMP '2024-01-01 08:00:00.123 Asia/Shanghai';
ALTER TABLE ${case_db}.t_v3_default_types ADD COLUMN c_uuid UUID DEFAULT UUID '406CAEC7-68b9-4778-81b2-a12ece70c8b1';
ALTER TABLE ${case_db}.t_v3_default_types ADD COLUMN c_binary VARBINARY DEFAULT X'00 ff';
INSERT INTO ${case_db}.t_v3_default_types (id) VALUES ROW(2);

-- query 2
-- @non_trino=Trino stores TINYINT and SMALLINT columns as INTEGER.
SELECT id, c_bool, c_tinyint, c_smallint, c_int, c_bigint, c_float, c_double, c_decimal, c_string, c_date, c_time, c_timestamp, c_zoned, c_uuid, c_binary
FROM ${case_db}.t_v3_default_types
ORDER BY id;

-- query 3
CREATE TABLE ${case_db}.t_v3_default_types_created (
  id INT,
  c_bool BOOLEAN DEFAULT TRUE,
  c_tinyint TINYINT DEFAULT 1,
  c_smallint SMALLINT DEFAULT 2,
  c_int INT DEFAULT -3,
  c_bigint BIGINT DEFAULT 4,
  c_float REAL DEFAULT 1.5,
  c_double DOUBLE DEFAULT 2.25,
  c_decimal DECIMAL(10,2) DEFAULT 3.14,
  c_string VARCHAR DEFAULT 'it''s',
  c_date DATE DEFAULT DATE '1970-01-02',
  c_time TIME(6) DEFAULT TIME '01:02:03.5',
  c_timestamp TIMESTAMP(6) DEFAULT TIMESTAMP '1970-01-01 00:00:01',
  c_zoned TIMESTAMP(6) WITH TIME ZONE DEFAULT TIMESTAMP '2024-01-01 08:00:00.123 Asia/Shanghai',
  c_uuid UUID DEFAULT UUID '406CAEC7-68b9-4778-81b2-a12ece70c8b1',
  c_binary VARBINARY DEFAULT X'00 ff'
) WITH (format_version = 3);
INSERT INTO ${case_db}.t_v3_default_types_created (id) VALUES ROW(1);
SELECT c_bool, c_tinyint + 0 AS c_tinyint, c_smallint + 0 AS c_smallint, c_int, c_bigint, c_float, c_double, c_decimal, c_string, c_date, c_time, c_timestamp, c_zoned, c_uuid, c_binary FROM ${case_db}.t_v3_default_types_created;

-- query 4
CREATE TABLE ${case_db}.t_v3_default_forms (
  id INT,
  r_int REAL DEFAULT 1,
  r_exp REAL DEFAULT 1E0,
  r_real REAL DEFAULT REAL '1.5',
  r_double REAL DEFAULT DOUBLE '1.5',
  r_decimal REAL DEFAULT DECIMAL '1.5',
  r_text REAL DEFAULT '1.5',
  r_big REAL DEFAULT 3E38,
  d_int DOUBLE DEFAULT 1,
  d_decimal DOUBLE DEFAULT 1.5,
  d_exp DOUBLE DEFAULT 1E-300,
  d_double DOUBLE DEFAULT DOUBLE '1.5',
  d_real DOUBLE DEFAULT REAL '1.5',
  d_text DOUBLE DEFAULT '1.5',
  n_text DECIMAL(3,1) DEFAULT '-1.5',
  n_typed DECIMAL(3,1) DEFAULT DECIMAL '1.5',
  n_int DECIMAL(3,0) DEFAULT 7,
  i_min INTEGER DEFAULT -2147483648,
  b_max BIGINT DEFAULT 9223372036854775807
) WITH (format_version = 3);
INSERT INTO ${case_db}.t_v3_default_forms (id) VALUES ROW(1);
SELECT r_int, r_exp, r_real, r_double, r_decimal, r_text, r_big, d_int, d_decimal, d_exp, d_double, d_real, d_text, n_text, n_typed, n_int, i_min, b_max FROM ${case_db}.t_v3_default_forms;

-- query 5
CREATE TABLE ${case_db}.t_v3_default_forms_added (id INT) WITH (format_version = 3);
INSERT INTO ${case_db}.t_v3_default_forms_added VALUES ROW(1);
ALTER TABLE ${case_db}.t_v3_default_forms_added ADD COLUMN r_int REAL DEFAULT 1;
ALTER TABLE ${case_db}.t_v3_default_forms_added ADD COLUMN r_exp REAL DEFAULT 1E0;
ALTER TABLE ${case_db}.t_v3_default_forms_added ADD COLUMN r_real REAL DEFAULT REAL '1.5';
ALTER TABLE ${case_db}.t_v3_default_forms_added ADD COLUMN r_double REAL DEFAULT DOUBLE '1.5';
ALTER TABLE ${case_db}.t_v3_default_forms_added ADD COLUMN r_decimal REAL DEFAULT DECIMAL '1.5';
ALTER TABLE ${case_db}.t_v3_default_forms_added ADD COLUMN r_text REAL DEFAULT '1.5';
ALTER TABLE ${case_db}.t_v3_default_forms_added ADD COLUMN r_big REAL DEFAULT 3E38;
ALTER TABLE ${case_db}.t_v3_default_forms_added ADD COLUMN d_int DOUBLE DEFAULT 1;
ALTER TABLE ${case_db}.t_v3_default_forms_added ADD COLUMN d_decimal DOUBLE DEFAULT 1.5;
ALTER TABLE ${case_db}.t_v3_default_forms_added ADD COLUMN d_exp DOUBLE DEFAULT 1E-300;
ALTER TABLE ${case_db}.t_v3_default_forms_added ADD COLUMN d_double DOUBLE DEFAULT DOUBLE '1.5';
ALTER TABLE ${case_db}.t_v3_default_forms_added ADD COLUMN d_real DOUBLE DEFAULT REAL '1.5';
ALTER TABLE ${case_db}.t_v3_default_forms_added ADD COLUMN d_text DOUBLE DEFAULT '1.5';
ALTER TABLE ${case_db}.t_v3_default_forms_added ADD COLUMN n_text DECIMAL(3,1) DEFAULT '-1.5';
ALTER TABLE ${case_db}.t_v3_default_forms_added ADD COLUMN n_typed DECIMAL(3,1) DEFAULT DECIMAL '1.5';
ALTER TABLE ${case_db}.t_v3_default_forms_added ADD COLUMN n_int DECIMAL(3,0) DEFAULT 7;
ALTER TABLE ${case_db}.t_v3_default_forms_added ADD COLUMN i_min INTEGER DEFAULT -2147483648;
ALTER TABLE ${case_db}.t_v3_default_forms_added ADD COLUMN b_max BIGINT DEFAULT 9223372036854775807;
SELECT r_int, r_exp, r_real, r_double, r_decimal, r_text, r_big, d_int, d_decimal, d_exp, d_double, d_real, d_text, n_text, n_typed, n_int, i_min, b_max FROM ${case_db}.t_v3_default_forms_added;

-- query 6
-- @skip_result_check=true
CREATE TABLE ${case_db}.t_v3_default_refusals (id INT) WITH (format_version = 3);
INSERT INTO ${case_db}.t_v3_default_refusals VALUES ROW(1);

-- query 7
CREATE TABLE ${case_db}.t_v3_default_precision (
  id INT,
  ts_short TIMESTAMP(6) DEFAULT TIMESTAMP '2024-01-01 00:00:00.123',
  ts_zeros TIMESTAMP(6) DEFAULT TIMESTAMP '2024-01-01 00:00:00.1234560',
  ts_stored TIMESTAMP(3) DEFAULT TIMESTAMP '2024-01-01 00:00:00.123456',
  tz_zeros TIMESTAMP(6) WITH TIME ZONE DEFAULT TIMESTAMP '2024-01-01 00:00:00.1234560 UTC',
  time_cut TIME(6) DEFAULT TIME '01:02:03.1234567',
  time_last TIME(6) DEFAULT TIME '23:59:59.9999999'
) WITH (format_version = 3);
INSERT INTO ${case_db}.t_v3_default_precision (id) VALUES ROW(1);
SELECT ts_short, ts_zeros, ts_stored, tz_zeros, time_cut, time_last FROM ${case_db}.t_v3_default_precision;

-- query 8
CREATE TABLE ${case_db}.t_v3_default_precision_added (id INT) WITH (format_version = 3);
INSERT INTO ${case_db}.t_v3_default_precision_added VALUES ROW(1);
ALTER TABLE ${case_db}.t_v3_default_precision_added ADD COLUMN ts_short TIMESTAMP(6) DEFAULT TIMESTAMP '2024-01-01 00:00:00.123';
ALTER TABLE ${case_db}.t_v3_default_precision_added ADD COLUMN ts_zeros TIMESTAMP(6) DEFAULT TIMESTAMP '2024-01-01 00:00:00.1234560';
ALTER TABLE ${case_db}.t_v3_default_precision_added ADD COLUMN ts_stored TIMESTAMP(3) DEFAULT TIMESTAMP '2024-01-01 00:00:00.123456';
ALTER TABLE ${case_db}.t_v3_default_precision_added ADD COLUMN tz_zeros TIMESTAMP(6) WITH TIME ZONE DEFAULT TIMESTAMP '2024-01-01 00:00:00.1234560 UTC';
ALTER TABLE ${case_db}.t_v3_default_precision_added ADD COLUMN time_cut TIME(6) DEFAULT TIME '01:02:03.1234567';
ALTER TABLE ${case_db}.t_v3_default_precision_added ADD COLUMN time_last TIME(6) DEFAULT TIME '23:59:59.9999999';
SELECT ts_short, ts_zeros, ts_stored, tz_zeros, time_cut, time_last FROM ${case_db}.t_v3_default_precision_added;

-- query 9
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v BOOLEAN DEFAULT 'true') WITH (format_version = 3);

-- query 10
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused BOOLEAN DEFAULT 'true';

-- query 11
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v BOOLEAN DEFAULT 1) WITH (format_version = 3);

-- query 12
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused BOOLEAN DEFAULT 1;

-- query 13
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v TINYINT DEFAULT 99999999999) WITH (format_version = 3);

-- query 14
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused TINYINT DEFAULT 99999999999;

-- query 15
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v INTEGER DEFAULT 2147483648) WITH (format_version = 3);

-- query 16
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused INTEGER DEFAULT 2147483648;

-- query 17
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v INTEGER DEFAULT '7') WITH (format_version = 3);

-- query 18
-- @non_trino=Trino refuses this with ICEBERG_COMMIT_ERROR.
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused INTEGER DEFAULT '7';

-- query 19
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v INTEGER DEFAULT 'abc') WITH (format_version = 3);

-- query 20
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused INTEGER DEFAULT 'abc';

-- query 21
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v BIGINT DEFAULT 1.5) WITH (format_version = 3);

-- query 22
-- @non_trino=Trino refuses this with ICEBERG_COMMIT_ERROR.
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused BIGINT DEFAULT 1.5;

-- query 23
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v BIGINT DEFAULT BIGINT '7') WITH (format_version = 3);

-- query 24
-- @non_trino=Trino refuses this with ICEBERG_COMMIT_ERROR.
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused BIGINT DEFAULT BIGINT '7';

-- query 25
-- @non_trino=Trino refuses this with ICEBERG_CATALOG_ERROR.
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v REAL DEFAULT 1E39) WITH (format_version = 3);

-- query 26
-- @non_trino=Trino refuses this with ICEBERG_COMMIT_ERROR.
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused REAL DEFAULT 1E39;

-- query 27
-- @non_trino=Trino refuses this with GENERIC_INTERNAL_ERROR.
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v REAL DEFAULT 'NaN') WITH (format_version = 3);

-- query 28
-- @non_trino=Trino refuses this with ICEBERG_COMMIT_ERROR.
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused REAL DEFAULT 'NaN';

-- query 29
-- @non_trino=Trino refuses this with GENERIC_INTERNAL_ERROR.
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v REAL DEFAULT REAL 'NaN') WITH (format_version = 3);

-- query 30
-- @non_trino=Trino refuses this with ICEBERG_COMMIT_ERROR.
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused REAL DEFAULT REAL 'NaN';

-- query 31
-- @non_trino=Trino refuses this with ICEBERG_CATALOG_ERROR.
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v DOUBLE DEFAULT 'Infinity') WITH (format_version = 3);

-- query 32
-- @non_trino=Trino refuses this with ICEBERG_COMMIT_ERROR.
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused DOUBLE DEFAULT 'Infinity';

-- query 33
-- @non_trino=Trino refuses this with ICEBERG_CATALOG_ERROR.
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v DOUBLE DEFAULT DOUBLE '-Infinity') WITH (format_version = 3);

-- query 34
-- @non_trino=Trino refuses this with ICEBERG_COMMIT_ERROR.
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused DOUBLE DEFAULT DOUBLE '-Infinity';

-- query 35
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v DOUBLE DEFAULT 1E400) WITH (format_version = 3);

-- query 36
-- @non_trino=Trino refuses this with ICEBERG_COMMIT_ERROR.
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused DOUBLE DEFAULT 1E400;

-- query 37
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v DOUBLE DEFAULT 'abc') WITH (format_version = 3);

-- query 38
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused DOUBLE DEFAULT 'abc';

-- query 39
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v DECIMAL(3,1) DEFAULT 99.96) WITH (format_version = 3);

-- query 40
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused DECIMAL(3,1) DEFAULT 99.96;

-- query 41
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v DECIMAL(3,1) DEFAULT 1E5) WITH (format_version = 3);

-- query 42
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused DECIMAL(3,1) DEFAULT 1E5;

-- query 43
-- @non_trino=Trino refuses this with ICEBERG_CATALOG_ERROR.
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v DECIMAL(3,1) DEFAULT 1.55) WITH (format_version = 3);

-- query 44
-- @non_trino=Trino refuses this with ICEBERG_COMMIT_ERROR.
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused DECIMAL(3,1) DEFAULT 1.55;

-- query 45
-- @non_trino=Trino refuses this with ICEBERG_CATALOG_ERROR.
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v DECIMAL(3,1) DEFAULT 1) WITH (format_version = 3);

-- query 46
-- @non_trino=Trino refuses this with ICEBERG_COMMIT_ERROR.
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused DECIMAL(3,1) DEFAULT 1;

-- query 47
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v DATE DEFAULT '2024-01-01') WITH (format_version = 3);

-- query 48
-- @non_trino=Trino refuses this with ICEBERG_COMMIT_ERROR.
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused DATE DEFAULT '2024-01-01';

-- query 49
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v DATE DEFAULT 'abc') WITH (format_version = 3);

-- query 50
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused DATE DEFAULT 'abc';

-- query 51
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v DATE DEFAULT DATE '2024-13-01') WITH (format_version = 3);

-- query 52
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused DATE DEFAULT DATE '2024-13-01';

-- query 53
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v DATE DEFAULT TIMESTAMP '2024-01-01 00:00:00') WITH (format_version = 3);

-- query 54
-- @non_trino=Trino refuses this with ICEBERG_COMMIT_ERROR.
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused DATE DEFAULT TIMESTAMP '2024-01-01 00:00:00';

-- query 55
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v TIME(6) DEFAULT '01:02:03') WITH (format_version = 3);

-- query 56
-- @non_trino=Trino refuses this with ICEBERG_COMMIT_ERROR.
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused TIME(6) DEFAULT '01:02:03';

-- query 57
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v TIME(6) DEFAULT DATE '2024-01-01') WITH (format_version = 3);

-- query 58
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused TIME(6) DEFAULT DATE '2024-01-01';

-- query 59
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v TIMESTAMP(6) DEFAULT '2024-01-01 00:00:00') WITH (format_version = 3);

-- query 60
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused TIMESTAMP(6) DEFAULT '2024-01-01 00:00:00';

-- query 61
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v TIMESTAMP(6) DEFAULT DATE '2024-01-01') WITH (format_version = 3);

-- query 62
-- @non_trino=Trino refuses this with ICEBERG_COMMIT_ERROR.
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused TIMESTAMP(6) DEFAULT DATE '2024-01-01';

-- query 63
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v TIMESTAMP(6) DEFAULT TIMESTAMP '2024-01-01 00:00:00 UTC') WITH (format_version = 3);

-- query 64
-- @non_trino=Trino refuses this with ICEBERG_COMMIT_ERROR.
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused TIMESTAMP(6) DEFAULT TIMESTAMP '2024-01-01 00:00:00 UTC';

-- query 65
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v TIMESTAMP(6) DEFAULT TIMESTAMP '2024-01-01 00:00:00.1234567') WITH (format_version = 3);

-- query 66
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused TIMESTAMP(6) DEFAULT TIMESTAMP '2024-01-01 00:00:00.1234567';

-- query 67
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v TIMESTAMP(6) WITH TIME ZONE DEFAULT TIMESTAMP '2024-01-01 00:00:00') WITH (format_version = 3);

-- query 68
-- @non_trino=Trino refuses this with ICEBERG_COMMIT_ERROR.
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused TIMESTAMP(6) WITH TIME ZONE DEFAULT TIMESTAMP '2024-01-01 00:00:00';

-- query 69
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v TIMESTAMP(6) WITH TIME ZONE DEFAULT TIMESTAMP '2024-01-01 00:00:00.1234567 UTC') WITH (format_version = 3);

-- query 70
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused TIMESTAMP(6) WITH TIME ZONE DEFAULT TIMESTAMP '2024-01-01 00:00:00.1234567 UTC';

-- query 71
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v TIMESTAMP(9) DEFAULT TIMESTAMP '2024-01-01 00:00:00') WITH (format_version = 3);

-- query 72
-- @non_trino=Trino refuses this with ICEBERG_COMMIT_ERROR.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused TIMESTAMP(9) DEFAULT TIMESTAMP '2024-01-01 00:00:00';

-- query 73
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v TIMESTAMP(9) WITH TIME ZONE DEFAULT TIMESTAMP '2024-01-01 00:00:00 UTC') WITH (format_version = 3);

-- query 74
-- @non_trino=Trino refuses this with ICEBERG_COMMIT_ERROR.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused TIMESTAMP(9) WITH TIME ZONE DEFAULT TIMESTAMP '2024-01-01 00:00:00 UTC';

-- query 75
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v TIMESTAMP(12) WITH TIME ZONE DEFAULT TIMESTAMP '2024-01-01 00:00:00.1234567891 UTC') WITH (format_version = 3);

-- query 76
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused TIMESTAMP(12) WITH TIME ZONE DEFAULT TIMESTAMP '2024-01-01 00:00:00.1234567891 UTC';

-- query 77
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v UUID DEFAULT '406caec7-68b9-4778-81b2-a12ece70c8b1') WITH (format_version = 3);

-- query 78
-- @non_trino=Trino refuses this with ICEBERG_COMMIT_ERROR.
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused UUID DEFAULT '406caec7-68b9-4778-81b2-a12ece70c8b1';

-- query 79
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v VARBINARY DEFAULT 'abc') WITH (format_version = 3);

-- query 80
-- @non_trino=Trino refuses this with ICEBERG_COMMIT_ERROR.
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused VARBINARY DEFAULT 'abc';

-- query 81
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v VARBINARY DEFAULT 1) WITH (format_version = 3);

-- query 82
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused VARBINARY DEFAULT 1;

-- query 83
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v ARRAY(INTEGER) DEFAULT '[]') WITH (format_version = 3);

-- query 84
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused ARRAY(INTEGER) DEFAULT '[]';

-- query 85
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v MAP(VARCHAR, INTEGER) DEFAULT '{}') WITH (format_version = 3);

-- query 86
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused MAP(VARCHAR, INTEGER) DEFAULT '{}';

-- query 87
-- @skip_trino=Trino stores TINYINT and SMALLINT columns as INTEGER and accepts this. NovaRocks keeps the declared range.
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v TINYINT DEFAULT 200) WITH (format_version = 3);

-- query 88
-- @skip_trino=Trino stores TINYINT and SMALLINT columns as INTEGER and accepts this. NovaRocks keeps the declared range.
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused TINYINT DEFAULT 200;

-- query 89
-- @skip_trino=Trino stores TINYINT and SMALLINT columns as INTEGER and accepts this. NovaRocks keeps the declared range.
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
CREATE TABLE ${case_db}.t_v3_default_refused (id INT, v SMALLINT DEFAULT 40000) WITH (format_version = 3);

-- query 90
-- @skip_trino=Trino stores TINYINT and SMALLINT columns as INTEGER and accepts this. NovaRocks keeps the declared range.
-- @expect_trino_error=INVALID_DEFAULT_COLUMN_VALUE,USER_ERROR
ALTER TABLE ${case_db}.t_v3_default_refusals ADD COLUMN refused SMALLINT DEFAULT 40000;

-- query 91
SELECT * FROM ${case_db}.t_v3_default_refusals;

-- query 92
SELECT count(*) AS created FROM ice_rest.information_schema.tables
WHERE table_schema = '${case_db}' AND table_name = 't_v3_default_refused';
