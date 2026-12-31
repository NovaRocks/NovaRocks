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
-- Validate REST createTable / dropTable commit:
-- - basic primitive columns
-- - PARTITION BY one column
-- - CREATE TABLE IF NOT EXISTS idempotency
-- - DROP TABLE IF EXISTS idempotency
-- Rename preserves the schema and all existing rows.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.iceberg_rest_tbl_db_${uuid0};

-- query 2
-- @skip_result_check=true
CREATE TABLE ice_rest.iceberg_rest_tbl_db_${uuid0}.t_basic_${uuid0} (
  id BIGINT,
  name VARCHAR,
  amount DOUBLE,
  d DATE,
  ts TIMESTAMP
);

-- query 3
-- @skip_result_check=true
CREATE TABLE ice_rest.iceberg_rest_tbl_db_${uuid0}.t_part_${uuid0} (
  id BIGINT,
  region VARCHAR,
  amount DOUBLE
) WITH (partitioning = ARRAY['region']);

-- query 4
-- @skip_result_check=true
-- IF NOT EXISTS on an existing table must be a no-op.
CREATE TABLE IF NOT EXISTS ice_rest.iceberg_rest_tbl_db_${uuid0}.t_basic_${uuid0} (
  id BIGINT,
  name VARCHAR,
  amount DOUBLE,
  d DATE,
  ts TIMESTAMP
);

-- query 5
-- Bind the original columns before the rename.
SELECT id, name, amount, d, ts
  FROM ice_rest.iceberg_rest_tbl_db_${uuid0}.t_basic_${uuid0}
  LIMIT 0;

-- query 6
-- Schema assertion for the partitioned table.
SELECT id, region, amount
  FROM ice_rest.iceberg_rest_tbl_db_${uuid0}.t_part_${uuid0}
  LIMIT 0;

-- query 7
-- @skip_result_check=true
INSERT INTO ice_rest.iceberg_rest_tbl_db_${uuid0}.t_basic_${uuid0} (id, name) VALUES (7, 'before');

-- query 8
-- @skip_result_check=true
ALTER TABLE ice_rest.iceberg_rest_tbl_db_${uuid0}.t_basic_${uuid0} RENAME TO ice_rest.iceberg_rest_tbl_db_${uuid0}.moved_${uuid0};

-- query 9
-- @skip_result_check=true
ALTER TABLE IF EXISTS ice_rest.iceberg_rest_tbl_db_${uuid0}.t_basic_${uuid0} RENAME TO ice_rest.iceberg_rest_tbl_db_${uuid0}.skipped_${uuid0};

-- query 10
SELECT id, name FROM ice_rest.iceberg_rest_tbl_db_${uuid0}.moved_${uuid0};

-- query 11
-- @skip_result_check=true
DROP TABLE ice_rest.iceberg_rest_tbl_db_${uuid0}.moved_${uuid0};

-- query 12
-- @skip_result_check=true
DROP TABLE ice_rest.iceberg_rest_tbl_db_${uuid0}.t_part_${uuid0};

-- query 13
-- @skip_result_check=true
-- IF EXISTS on an already-dropped table must be a no-op.
DROP TABLE IF EXISTS ice_rest.iceberg_rest_tbl_db_${uuid0}.t_basic_${uuid0};

-- query 14
-- @skip_result_check=true
DROP SCHEMA ice_rest.iceberg_rest_tbl_db_${uuid0};
