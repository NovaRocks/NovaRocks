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
-- Validate REST append commits from VALUES and SELECT.
-- Check the initial ordered rows and the count after each append.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.iceberg_rest_io_db_${uuid0};

-- query 2
-- @skip_result_check=true
CREATE TABLE ice_rest.iceberg_rest_io_db_${uuid0}.t_io_${uuid0} (
  id BIGINT,
  region VARCHAR,
  amount DOUBLE
) WITH (partitioning = ARRAY['region']);

-- query 3
-- @skip_result_check=true
INSERT INTO ice_rest.iceberg_rest_io_db_${uuid0}.t_io_${uuid0}
VALUES ROW(1, 'us', 10.5), ROW(2, 'us', 20.0), ROW(3, 'eu', 30.25);

-- query 4
-- After 3 rows inserted: count = 3.
SELECT COUNT(*) AS n FROM ice_rest.iceberg_rest_io_db_${uuid0}.t_io_${uuid0};

-- query 5
-- Rows ordered by id.
SELECT id, region, amount
  FROM ice_rest.iceberg_rest_io_db_${uuid0}.t_io_${uuid0}
  ORDER BY id;

-- query 6
-- @skip_result_check=true
INSERT INTO ice_rest.iceberg_rest_io_db_${uuid0}.t_io_${uuid0}
SELECT id + 100 AS id, region, amount * 2 AS amount
  FROM ice_rest.iceberg_rest_io_db_${uuid0}.t_io_${uuid0}
  WHERE id <= 2;

-- query 7
-- After INSERT...SELECT (2 more rows): count = 5.
SELECT COUNT(*) AS n FROM ice_rest.iceberg_rest_io_db_${uuid0}.t_io_${uuid0};

-- query 8
-- @skip_result_check=true
CREATE TABLE ice_rest.iceberg_rest_io_db_${uuid0}.moments_${uuid0} (narrow_pair REAL, wide_pair DOUBLE);

-- query 9
-- @skip_result_check=true
INSERT INTO ice_rest.iceberg_rest_io_db_${uuid0}.moments_${uuid0} SELECT covar_samp(DISTINCT y,x) OVER () AS narrow_pair,
       covar_samp(DISTINCT CAST(y AS DOUBLE),CAST(x AS DOUBLE)) OVER () AS wide_pair
FROM (VALUES (16777216,0),(16777217,0)) t(y,x);

-- query 10
SELECT narrow_pair,wide_pair FROM ice_rest.iceberg_rest_io_db_${uuid0}.moments_${uuid0};

-- query 11
-- @skip_result_check=true
DROP TABLE ice_rest.iceberg_rest_io_db_${uuid0}.moments_${uuid0};

-- query 12
-- @skip_result_check=true
CREATE TABLE ice_rest.iceberg_rest_io_db_${uuid0}.numeric_${uuid0} (mean_id DECIMAL(10,2), real_mean REAL, total_id DECIMAL(38,2));

-- query 13
-- @skip_result_check=true
INSERT INTO ice_rest.iceberg_rest_io_db_${uuid0}.numeric_${uuid0}
  SELECT avg(DISTINCT CAST(id AS DECIMAL(10,2))) OVER () AS mean_id,
         avg(DISTINCT CAST(id AS REAL)) OVER () AS real_mean,
         sum(DISTINCT CAST(id AS DECIMAL(10,2))) OVER () AS total_id
  FROM ice_rest.iceberg_rest_io_db_${uuid0}.t_io_${uuid0} WHERE id <= 2;

-- query 14
SELECT * FROM ice_rest.iceberg_rest_io_db_${uuid0}.numeric_${uuid0};

-- query 15
-- @skip_result_check=true
DROP TABLE ice_rest.iceberg_rest_io_db_${uuid0}.numeric_${uuid0};

-- query 16
-- @skip_result_check=true
CREATE TABLE ice_rest.iceberg_rest_io_db_${uuid0}.checks_${uuid0} (i INTEGER, all_ok BOOLEAN, also_all BOOLEAN, best INTEGER);

-- query 17
-- @skip_result_check=true
INSERT INTO ice_rest.iceberg_rest_io_db_${uuid0}.checks_${uuid0} SELECT i, every(DISTINCT ok) OVER w AS all_ok, bool_and(DISTINCT ok) OVER w AS also_all,
       max_by(DISTINCT device, score) OVER w AS best
FROM (VALUES (1,TRUE,7,9),(2,FALSE,NULL,10)) t(i,ok,device,score)
WINDOW w AS (ORDER BY i ROWS UNBOUNDED PRECEDING);

-- query 18
SELECT i, all_ok, also_all, best FROM ice_rest.iceberg_rest_io_db_${uuid0}.checks_${uuid0} ORDER BY i;

-- query 19
-- @skip_result_check=true
DROP TABLE ice_rest.iceberg_rest_io_db_${uuid0}.checks_${uuid0};

-- query 20
-- @skip_result_check=true
DROP TABLE ice_rest.iceberg_rest_io_db_${uuid0}.t_io_${uuid0};

-- query 21
-- @skip_result_check=true
DROP SCHEMA ice_rest.iceberg_rest_io_db_${uuid0};
