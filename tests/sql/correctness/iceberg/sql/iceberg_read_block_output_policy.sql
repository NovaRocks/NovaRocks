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
-- @sequential=true
-- @order_sensitive=true

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.m06a08_default_blocks (v BIGINT) WITH (format_version = 3);

-- query 2
-- @skip_result_check=true
INSERT INTO ${case_db}.m06a08_default_blocks
SELECT generate_series FROM TABLE(sequence(1, 1024)) AS generate_series(generate_series);

-- query 3
-- @be_log_contains=NOVAROCKS_CONNECTOR_PARQUET_FIRST_BATCH max_read_rows=8192 max_read_bytes=16777216
SELECT count(v) AS rows, sum(v) AS total FROM ${case_db}.m06a08_default_blocks;

-- query 4
-- @skip_result_check=true
CREATE SCHEMA IF NOT EXISTS ice_rest_parquet_output.${case_db};
CREATE SCHEMA IF NOT EXISTS ice_rest_parquet_session.${case_db};

-- query 5
-- @skip_result_check=true
CREATE TABLE ice_rest_parquet_output.${case_db}.read_blocks (v BIGINT) WITH (format_version = 3);

-- query 6
-- @skip_result_check=true
INSERT INTO ice_rest_parquet_output.${case_db}.read_blocks
SELECT generate_series FROM TABLE(sequence(1, 1024)) AS generate_series(generate_series);

-- query 7
-- @be_log_contains=NOVAROCKS_CONNECTOR_PARQUET_FIRST_BATCH max_read_rows=512 max_read_bytes=33554432 reader_batch_rows=512 decoded_rows=512
SELECT count(v) AS rows, sum(v) AS total FROM ice_rest_parquet_output.${case_db}.read_blocks;

-- query 8
-- @be_log_contains=NOVAROCKS_CONNECTOR_PARQUET_FIRST_BATCH max_read_rows=128 max_read_bytes=0 reader_batch_rows=1 decoded_rows=1
SELECT count(v) AS rows, sum(v) AS total FROM ice_rest_parquet_session.${case_db}.read_blocks;

-- query 9
-- @skip_result_check=true
SET SESSION ice_rest_parquet_output.parquet_max_read_block_row_count = 256;

-- query 10
-- @be_log_contains=NOVAROCKS_CONNECTOR_PARQUET_FIRST_BATCH max_read_rows=256 max_read_bytes=33554432 reader_batch_rows=256 decoded_rows=256
SELECT count(v) AS rows, sum(v) AS total FROM ice_rest_parquet_output.${case_db}.read_blocks;

-- query 11
-- @be_log_contains=NOVAROCKS_CONNECTOR_PARQUET_FIRST_BATCH max_read_rows=128 max_read_bytes=0 reader_batch_rows=1 decoded_rows=1
SELECT count(v) AS rows, sum(v) AS total FROM ice_rest_parquet_session.${case_db}.read_blocks;

-- query 12
-- @be_log_contains=NOVAROCKS_CONNECTOR_PARQUET_FIRST_BATCH max_read_rows=512 max_read_bytes=1024 reader_batch_rows=128 decoded_rows=128
WITH SESSION ice_rest_parquet_output.parquet_max_read_block_row_count = 512, ice_rest_parquet_output.parquet_max_read_block_size = '1kB'
SELECT count(v) AS rows, sum(v) AS total FROM ice_rest_parquet_output.${case_db}.read_blocks;

-- query 13
-- @be_log_contains=NOVAROCKS_CONNECTOR_PARQUET_FIRST_BATCH max_read_rows=512 max_read_bytes=0 reader_batch_rows=1 decoded_rows=1
WITH SESSION ice_rest_parquet_output.parquet_max_read_block_row_count = 512, ice_rest_parquet_output.parquet_max_read_block_size = '0B'
SELECT count(v) AS rows, sum(v) AS total FROM ice_rest_parquet_output.${case_db}.read_blocks;

-- query 14
-- @skip_result_check=true
SET SESSION ice_rest_parquet_session.parquet_max_read_block_row_count = 256;
SET SESSION ice_rest_parquet_session.parquet_max_read_block_size = '1kB';

-- query 15
-- @be_log_contains=NOVAROCKS_CONNECTOR_PARQUET_FIRST_BATCH max_read_rows=256 max_read_bytes=1024 reader_batch_rows=128 decoded_rows=128
SELECT count(v) AS rows, sum(v) AS total FROM ice_rest_parquet_session.${case_db}.read_blocks;

-- query 16
-- @skip_result_check=true
RESET SESSION ice_rest_parquet_output.parquet_max_read_block_row_count;
RESET SESSION ice_rest_parquet_session.parquet_max_read_block_row_count;
RESET SESSION ice_rest_parquet_session.parquet_max_read_block_size;

-- query 17
-- @be_log_contains=NOVAROCKS_CONNECTOR_PARQUET_FIRST_BATCH max_read_rows=512 max_read_bytes=33554432 reader_batch_rows=512 decoded_rows=512
SELECT count(v) AS rows, sum(v) AS total FROM ice_rest_parquet_output.${case_db}.read_blocks;

-- query 18
-- @be_log_contains=NOVAROCKS_CONNECTOR_PARQUET_FIRST_BATCH max_read_rows=128 max_read_bytes=0 reader_batch_rows=1 decoded_rows=1
SELECT count(v) AS rows, sum(v) AS total FROM ice_rest_parquet_session.${case_db}.read_blocks;

-- query 19
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ice_rest_parquet_output.${case_db}.read_blocks;
DROP TABLE IF EXISTS ${case_db}.m06a08_default_blocks;
DROP SCHEMA IF EXISTS ice_rest_parquet_output.${case_db};
DROP SCHEMA IF EXISTS ice_rest_parquet_session.${case_db};
