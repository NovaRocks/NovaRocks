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
-- Validate Iceberg min/max optimization correctness against the non-optimized path.
-- query 1
-- @non_trino=Trino stores TINYINT and SMALLINT columns as INTEGER.
CREATE SCHEMA ice_rest.iceberg_mm_db_${uuid0};
CREATE TABLE ice_rest.iceberg_mm_db_${uuid0}.iceberg_mm_tbl_${uuid0} (
  c_tinyint TINYINT,
  c_smallint SMALLINT,
  c_int INT,
  c_bigint BIGINT,
  c_bool BOOLEAN,
  c_float REAL,
  c_double DOUBLE,
  c_date DATE
);
INSERT INTO ice_rest.iceberg_mm_db_${uuid0}.iceberg_mm_tbl_${uuid0} VALUES
  ROW(1, 10, 100, 1000, true, 1.1, 2.2, DATE '2025-06-29'),
  ROW(2, 20, 200, 2000, false, 2.2, 3.3, DATE '2025-06-30'),
  ROW(3, 30, 300, 3000, true, 3.3, 4.4, DATE '2025-07-01');
SELECT
  MIN(c_tinyint) AS min_tinyint,
  MAX(c_tinyint) AS max_tinyint,
  MIN(c_smallint) AS min_smallint,
  MAX(c_smallint) AS max_smallint,
  MIN(c_int) AS min_int,
  MAX(c_int) AS max_int,
  MIN(c_bigint) AS min_bigint,
  MAX(c_bigint) AS max_bigint,
  MIN(c_bool) AS min_bool,
  MAX(c_bool) AS max_bool,
  MIN(c_float) AS min_float,
  MAX(c_float) AS max_float,
  MIN(c_double) AS min_double,
  MAX(c_double) AS max_double,
  MIN(c_date) AS min_date,
  MAX(c_date) AS max_date
FROM ice_rest.iceberg_mm_db_${uuid0}.iceberg_mm_tbl_${uuid0};

-- query 2
-- @non_trino=Trino stores TINYINT and SMALLINT columns as INTEGER.
USE ice_rest.iceberg_mm_db_${uuid0};
SELECT
  MIN(c_tinyint) AS min_tinyint,
  MAX(c_tinyint) AS max_tinyint,
  MIN(c_smallint) AS min_smallint,
  MAX(c_smallint) AS max_smallint,
  MIN(c_int) AS min_int,
  MAX(c_int) AS max_int,
  MIN(c_bigint) AS min_bigint,
  MAX(c_bigint) AS max_bigint,
  MIN(c_bool) AS min_bool,
  MAX(c_bool) AS max_bool,
  MIN(c_float) AS min_float,
  MAX(c_float) AS max_float,
  MIN(c_double) AS min_double,
  MAX(c_double) AS max_double,
  MIN(c_date) AS min_date,
  MAX(c_date) AS max_date
FROM iceberg_mm_tbl_${uuid0};
DROP TABLE ice_rest.iceberg_mm_db_${uuid0}.iceberg_mm_tbl_${uuid0} ;
DROP SCHEMA ice_rest.iceberg_mm_db_${uuid0};
